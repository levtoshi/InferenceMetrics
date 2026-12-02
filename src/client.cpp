// client.cpp - клієнт MetricsServer (варіант 7, InferenceMetrics).
//
// Режими:
//   client --port 50707 --id A                    інтерактивно (команди з клавіатури)
//   client --port 50707 --id A --script FILE      команди з файлу сценарію
//   client --port 50707 --bench N [--count 50]    тест T7: N з'єднань L1..LN, по 50 PROBE
//
// Постійне з'єднання TCP. Окремий потік читання приймає RES і EVT
// незалежно від введення користувача; основний потік надсилає не більше
// одного незавершеного REQ і чекає RES з тим самим request_id (тайм-аут 10 с).
#include "common.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace im;
using Clock = std::chrono::steady_clock;   // монотонний годинник для RTT

namespace {

std::mutex g_out_mu;
void out(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_out_mu);
    std::printf("[%s] %s\n", clock_str().c_str(), s.c_str());
    std::fflush(stdout);
}

int connect_server(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd == -1) { perror("socket"); return -1; }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == -1) {
        std::fprintf(stderr, "connect 127.0.0.1:%d failed: %s\n", port, strerror(errno));
        close(fd);
        return -1;
    }
    int nodelay = 1;   // короткі запити надсилаються без затримки Nagle
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
    return fd;
}

std::string trim(const std::string& s) {
    std::size_t b = s.find_first_not_of(" \t\r\n");
    if (b == std::string::npos) return "";
    std::size_t e = s.find_last_not_of(" \t\r\n");
    return s.substr(b, e - b + 1);
}

// =============================================================== інтерактивний / script

class Session {
public:
    Session(int fd, std::string id, int timeout_ms) : fd_(fd), id_(std::move(id)), timeout_ms_(timeout_ms) {}

    void start_reader() { reader_ = std::thread(&Session::reader_loop, this); }

    // Надіслати REQ і дочекатися RES з тим самим id. Порожній рядок - тайм-аут або розрив.
    std::string request(const std::string& op, const std::string& args) {
        long long rid = next_rid_++;
        std::string line = "REQ;" + std::to_string(rid) + ";" + id_ + ";" + op + (args.empty() ? "" : ";" + args);
        out(id_ + " >> " + line);
        auto t0 = Clock::now();
        if (!send_all(fd_, (line + "\n").data(), line.size() + 1)) {
            out(id_ + " send failed: " + strerror(errno));
            return "";
        }
        std::unique_lock<std::mutex> lk(mu_);
        bool got = cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms_),
                                [&] { return res_.count(rid) || closed_; });
        if (!got) {
            out(id_ + " no RES for #" + std::to_string(rid) + " within " + std::to_string(timeout_ms_) +
                " ms - result unknown");
            return "";
        }
        if (!res_.count(rid)) return "";
        std::string r = res_[rid];
        res_.erase(rid);
        double rtt = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
        char buf[64];
        std::snprintf(buf, sizeof(buf), "   (RTT %.3f ms)", rtt);
        lk.unlock();
        out(id_ + buf);
        return r;
    }

    // Надіслати довільний рядок без перевірок (тест T4), чекати будь-яку наступну RES.
    void raw(const std::string& text) {
        long long before;
        {
            std::lock_guard<std::mutex> lk(mu_);
            before = res_total_;
        }
        out(id_ + " >> " + text + "   (raw)");
        if (!send_all(fd_, (text + "\n").data(), text.size() + 1)) { out(id_ + " send failed"); return; }
        std::unique_lock<std::mutex> lk(mu_);
        if (!cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms_), [&] { return res_total_ > before || closed_; }))
            out(id_ + " no RES within timeout");
        res_.clear();
    }

    // Чекати, доки кількість подій типу type досягне n (або тайм-аут).
    void wait_evt(const std::string& type, int n, int timeout_ms) {
        out(id_ + " waiting for " + std::to_string(n) + " x EVT;" + type + " (max " + std::to_string(timeout_ms) + " ms)");
        std::unique_lock<std::mutex> lk(mu_);
        bool ok = cv_.wait_for(lk, std::chrono::milliseconds(timeout_ms),
                               [&] { return evt_count_[type] >= n || closed_; });
        int got = evt_count_[type];
        lk.unlock();
        out(id_ + (ok && got >= n ? " WAIT_EVT done: " : " WAIT_EVT timeout: ") + "received " +
            std::to_string(got) + " EVT;" + type);
    }

    bool closed() {
        std::lock_guard<std::mutex> lk(mu_);
        return closed_;
    }

    void finish() {
        ::shutdown(fd_, SHUT_RDWR);
        if (reader_.joinable()) reader_.join();
        close(fd_);
    }

private:
    void reader_loop() {
        LineReader rd(fd_, MAX_RES_LEN);
        std::string line;
        for (;;) {
            LineReader::Result r = rd.next(line);
            if (r == LineReader::LINE) {
                std::vector<std::string> f = split(line, ';');
                if (f[0] == "RES" && f.size() >= 3) {
                    out(id_ + " << " + line);
                    long long rid = 0;
                    parse_int(f[1], rid);
                    std::lock_guard<std::mutex> lk(mu_);
                    res_[rid] = line;
                    res_total_++;
                    cv_.notify_all();
                } else if (f[0] == "EVT" && f.size() >= 2) {
                    out(id_ + " << " + line + "   <-- event");
                    std::lock_guard<std::mutex> lk(mu_);
                    evt_count_[f[1]]++;
                    cv_.notify_all();
                } else {
                    out(id_ + " << unexpected: " + line);
                }
                continue;
            }
            std::lock_guard<std::mutex> lk(mu_);
            if (!quitting_) out(id_ + " connection closed by server");
            closed_ = true;
            cv_.notify_all();
            break;
        }
    }

public:
    void set_quitting() {
        std::lock_guard<std::mutex> lk(mu_);
        quitting_ = true;
    }

private:
    int fd_;
    std::string id_;
    int timeout_ms_;
    long long next_rid_ = 1;
    std::thread reader_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::map<long long, std::string> res_;
    long long res_total_ = 0;
    std::map<std::string, int> evt_count_;
    bool closed_ = false;
    bool quitting_ = false;
};

void print_help() {
    out("commands: PROBE <token> | OBS <id> <M1|M2> <ms> <tokens> <OK|ERR> | STATS <M1|M2> |"
        " SUB_ALERT <M1|M2|ALL> | SRVSTAT | QUIT");
    out("local:    RAW <line> (send as is) | WAIT_EVT <type> <count> <timeout_ms> | ECHO <text> |"
        " PAUSE <text> (script only) | HELP");
    out("any other word is sent as an operation name (server answers ERR;UNKNOWN_OP)");
}

int run_session(int port, const std::string& id, const std::string& script, int timeout_ms) {
    int fd = connect_server(port);
    if (fd < 0) return 1;
    out("client " + id + " PID=" + std::to_string(getpid()) + " connected to 127.0.0.1:" + std::to_string(port));
    Session s(fd, id, timeout_ms);
    s.start_reader();

    std::string r = s.request("HELLO", "");
    if (r.find(";OK;") == std::string::npos) {
        out(id + " HELLO rejected - exiting");
        s.set_quitting();
        if (!s.closed()) s.request("QUIT", "");
        s.finish();
        return 1;
    }

    std::ifstream file;
    std::istream* in = &std::cin;
    if (!script.empty()) {
        file.open(script);
        if (!file) { out("cannot open script " + script); s.finish(); return 1; }
        in = &file;
        out(id + " running script " + script);
    } else {
        print_help();
    }

    bool quit = false;
    std::string line;
    while (!quit && !s.closed() && std::getline(*in, line)) {
        line = trim(line);
        if (line.empty() || line[0] == '#') continue;
        std::istringstream ss(line);
        std::string op;
        ss >> op;
        std::string upper = op;
        std::transform(upper.begin(), upper.end(), upper.begin(), [](unsigned char c) { return std::toupper(c); });
        std::string rest = trim(line.substr(op.size()));

        if (upper == "HELP") { print_help(); continue; }
        if (upper == "ECHO") { out("== " + rest); continue; }
        if (upper == "RAW") { s.raw(rest); continue; }
        if (upper == "PAUSE") {          // лише в режимі --script: чекати Enter з клавіатури
            out("== PAUSE: " + rest + "  [press Enter to continue]");
            std::string dummy;
            if (!script.empty()) std::getline(std::cin, dummy);
            continue;
        }
        if (upper == "WAIT_EVT") {
            std::string type;
            int n = 1, t = 10000;
            std::istringstream as(rest);
            as >> type >> n >> t;
            s.wait_evt(type, n, t);
            continue;
        }
        std::vector<std::string> args;
        std::string w;
        while (ss >> w) args.push_back(w);
        if (upper == "QUIT") { s.set_quitting(); quit = true; }
        s.request(upper, join(args, ';'));
    }
    if (!quit && !s.closed()) {     // кінець сценарію або Ctrl+D - коректний QUIT
        s.set_quitting();
        s.request("QUIT", "");
    }
    bool lost = s.closed() && !quit;
    s.finish();
    out(id + " finished");
    return lost ? 2 : 0;
}

// =============================================================== режим T7

struct BenchConn {
    int fd = -1;
    std::string id;
    long long rid = 1;
    std::unique_ptr<LineReader> rd;
};

// Синхронний запит у тестовому режимі: надіслати і прочитати RES з тим самим id.
bool bench_req(BenchConn& c, const std::string& op, const std::string& args, std::string& res) {
    std::string rid = std::to_string(c.rid++);
    std::string line = "REQ;" + rid + ";" + c.id + ";" + op + (args.empty() ? "" : ";" + args) + "\n";
    if (!send_all(c.fd, line.data(), line.size())) return false;
    std::string prefix = "RES;" + rid + ";";
    for (;;) {
        LineReader::Result r = c.rd->next(res);
        if (r != LineReader::LINE) return false;      // TIMEOUT (SO_RCVTIMEO 10 с), EOF, помилка
        if (res.rfind(prefix, 0) == 0) return true;
        // EVT або чужа відповідь - пропускаємо
    }
}

bool parse_srvstat(const std::string& res, double& cpu, long& rss) {
    bool c = false, r = false;
    for (const std::string& f : split(res, ';')) {
        if (f.rfind("cpu_ms=", 0) == 0) { cpu = std::atof(f.c_str() + 7); c = true; }
        if (f.rfind("rss_kb=", 0) == 0) { rss = std::atol(f.c_str() + 7); r = true; }
    }
    return c && r;
}

int run_bench(int port, int n, int count, const std::string& out_path) {
    out("T7 bench: N=" + std::to_string(n) + ", " + std::to_string(count) + " PROBE per client, PID=" +
        std::to_string(getpid()));
    std::vector<BenchConn> conns(n);
    for (int i = 0; i < n; ++i) {
        BenchConn& c = conns[i];
        c.id = "L" + std::to_string(i + 1);
        c.fd = connect_server(port);
        if (c.fd < 0) return 1;
        timeval tv{PROBE_TIMEOUT_MS / 1000, 0};
        setsockopt(c.fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        c.rd.reset(new LineReader(c.fd, MAX_RES_LEN));
        std::string res;
        bool ok = false;
        for (int attempt = 0; attempt < 20 && !ok; ++attempt) {   // id може ще звільнятися після попереднього запуску
            if (!bench_req(c, "HELLO", "", res)) break;
            ok = res.find(";OK;") != std::string::npos;
            if (!ok) std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        if (!ok) { out(c.id + " HELLO failed: " + res); return 1; }
    }
    out("all " + std::to_string(n) + " connections open (HELLO done)");

    std::string res;
    double cpu0 = 0, cpu1 = 0;
    long rss0 = 0, rss1 = 0;
    if (!bench_req(conns[0], "SRVSTAT", "", res) || !parse_srvstat(res, cpu0, rss0)) {
        out("SRVSTAT failed: " + res);
        return 1;
    }

    std::vector<long> succ(n, 0), errs(n, 0);
    std::vector<double> rtt_sum(n, 0.0);
    std::vector<Clock::time_point> fin(n);
    std::promise<void> go;
    std::shared_future<void> go_f = go.get_future().share();
    std::vector<std::thread> th;
    for (int i = 0; i < n; ++i) {
        th.emplace_back([&, i] {
            BenchConn& c = conns[i];
            go_f.wait();
            std::string r;
            for (int k = 1; k <= count; ++k) {
                std::string token = c.id + "-" + std::to_string(k);
                auto t1 = Clock::now();
                bool ok = bench_req(c, "PROBE", token, r);
                auto t2 = Clock::now();
                if (ok && r == "RES;" + std::to_string(c.rid - 1) + ";OK;ACK;" + token) {
                    succ[i]++;
                    rtt_sum[i] += std::chrono::duration<double, std::milli>(t2 - t1).count();
                } else {
                    errs[i]++;
                }
            }
            fin[i] = Clock::now();
        });
    }
    auto t0 = Clock::now();   // відлік після підключення всіх клієнтів
    go.set_value();
    for (auto& t : th) t.join();
    auto t_end = *std::max_element(fin.begin(), fin.end());
    double T = std::chrono::duration<double>(t_end - t0).count();

    // CPU і RAM сервера - після серії, до відключення клієнтів.
    if (!bench_req(conns[0], "SRVSTAT", "", res) || !parse_srvstat(res, cpu1, rss1)) {
        out("SRVSTAT failed after series: " + res);
    }
    for (auto& c : conns) {
        bench_req(c, "QUIT", "", res);
        close(c.fd);
    }

    long S = 0, E = 0;
    double sum = 0;
    for (int i = 0; i < n; ++i) { S += succ[i]; E += errs[i]; sum += rtt_sum[i]; }
    double rtt = S ? sum / S : 0.0;
    double thr = T > 0 ? S / T : 0.0;
    double dcpu = cpu1 - cpu0;
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "RESULT N=%d  S/E=%ld/%ld  T=%.4f s  RTT avg=%.3f ms  S/T=%.1f req/s  "
                  "server CPU=%.3f ms (%.1f%%)  server RAM=%ld KB",
                  n, S, E, T, rtt, thr, dcpu, T > 0 ? 100.0 * dcpu / (T * 1000.0) : 0.0, rss1);
    out(buf);

    bool header = false;
    {
        std::ifstream chk(out_path);
        header = !chk.good() || chk.peek() == std::ifstream::traits_type::eof();
    }
    std::ofstream csv(out_path, std::ios::app);
    if (header) csv << "time,N,S,E,T_s,RTT_avg_ms,S_per_T,server_cpu_ms,server_ram_kb\n";
    std::snprintf(buf, sizeof(buf), "%s,%d,%ld,%ld,%.4f,%.3f,%.1f,%.3f,%ld\n",
                  now_str().c_str(), n, S, E, T, rtt, thr, dcpu, rss1);
    csv << buf;
    out("appended to " + out_path);
    return E == 0 ? 0 : 3;
}

void usage() {
    std::fprintf(stderr,
                 "usage: client [--port N] --id A|B|C|L1..L10 [--script FILE] [--timeout MS]\n"
                 "       client [--port N] --bench N(1..10) [--count 50] [--out t7_results.csv]\n");
}

}  // namespace

int main(int argc, char** argv) {
    int port = DEFAULT_PORT, bench = 0, count = 50, timeout_ms = PROBE_TIMEOUT_MS;
    std::string id, script, out_path = "t7_results.csv";
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        long long v = 0;
        bool has = i + 1 < argc;
        if (a == "--port" && has && parse_int(argv[i + 1], v) && v > 0 && v < 65536) { port = static_cast<int>(v); ++i; }
        else if (a == "--id" && has) id = argv[++i];
        else if (a == "--script" && has) script = argv[++i];
        else if (a == "--timeout" && has && parse_int(argv[i + 1], v) && v > 0) { timeout_ms = static_cast<int>(v); ++i; }
        else if (a == "--bench" && has && parse_int(argv[i + 1], v) && v >= 1 && v <= 10) { bench = static_cast<int>(v); ++i; }
        else if (a == "--count" && has && parse_int(argv[i + 1], v) && v >= 1) { count = static_cast<int>(v); ++i; }
        else if (a == "--out" && has) out_path = argv[++i];
        else { usage(); return 2; }
    }
    if (bench > 0) return run_bench(port, bench, count, out_path);
    if (id.empty()) { usage(); return 2; }
    return run_session(port, id, script, timeout_ms);
}
