// server.cpp - MetricsServer (варіант 7, InferenceMetrics).
//
// IPC 1: TCP loopback 127.0.0.1:<port> - клієнти A, B, C (L1..L10 для T7).
//        Модель "потік на з'єднання": головний потік виконує accept,
//        кожен клієнт обслуговується окремим потоком.
// IPC 2: два анонімні канали (pipe2) до Aggregator, запущеного через fork+exec:
//        command (сервер -> Aggregator, stdin помічника),
//        reply   (Aggregator -> сервер, stdout помічника).
//        Канал reply читає один окремий потік; відповіді зіставляються
//        з запитами за порядковим номером seq, події SLOW розсилаються підписникам.
#include "common.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <climits>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <set>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace im;

namespace {

Journal g_journal;
std::atomic<bool> g_stop{false};
bool g_quiet = false;
int g_listen_fd = -1;

void console(const std::string& msg) {
    static std::mutex m;
    std::lock_guard<std::mutex> lk(m);
    std::printf("[%s] %s\n", clock_str().c_str(), msg.c_str());
    std::fflush(stdout);
}

// ---------------------------------------------------------------- з'єднання

struct Conn {
    int fd = -1;
    int num = 0;
    std::string peer;
    std::mutex wmu;               // один писач у сокет у кожен момент часу
    bool open = true;             // під wmu
    std::string id;               // під g_state_mu (встановлюється один раз у HELLO)
    std::set<std::string> subs;   // під g_state_mu

    // Надіслати повний рядок. SO_SNDTIMEO обмежує запис: якщо клієнт
    // не читає канал, з'єднання розривається (політика для повільного одержувача).
    bool send_line(const std::string& line) {
        std::lock_guard<std::mutex> lk(wmu);
        if (!open) return false;
        if (send_all(fd, line.data(), line.size())) return true;
        ::shutdown(fd, SHUT_RDWR);
        return false;
    }
};

std::mutex g_state_mu;                                   // спільний стан сервера
std::map<std::string, std::shared_ptr<Conn>> g_by_id;    // client_id -> з'єднання
std::set<std::shared_ptr<Conn>> g_conns;                 // усі відкриті з'єднання
std::condition_variable g_conns_cv;

// ------------------------------------------------------ подія SLOW від помічника

void broadcast_slow(const std::string& id, const std::string& model, const std::string& ms) {
    const std::string evt = "EVT;SLOW;" + id + ";" + model + ";" + ms + "\n";
    std::vector<std::pair<std::shared_ptr<Conn>, std::string>> targets;
    {
        // Під mutex лише вибираємо адресатів; надсилання - вже без нього.
        std::lock_guard<std::mutex> lk(g_state_mu);
        for (const auto& c : g_conns)
            if (!c->id.empty() && (c->subs.count("ALL") || c->subs.count(model)))
                targets.emplace_back(c, c->id);
    }
    console("SLOW alert " + id + " " + model + " " + ms + "ms -> " +
            std::to_string(targets.size()) + " subscriber(s)");
    if (targets.empty()) g_journal.log("-", "EVT", "SLOW", id, "no subscribers");
    for (auto& t : targets) {
        bool ok = t.first->send_line(evt);
        g_journal.log(t.second, "EVT", "SLOW", id, ok ? "SENT" : "SEND_FAILED (client disconnected)");
        if (!ok) console("cannot deliver SLOW to " + t.second + " - connection closed");
    }
}

// ------------------------------------------------------------- Aggregator (IPC 2)

class Helper {
public:
    // NOT_SENT - помічник уже недоступний, команду не передано (стан не змінено);
    // DOWN - помічник завершився, коли запит уже був переданий (результат невідомий).
    enum Status { OK, NOT_SENT, DOWN, TIMEOUT };

    bool start(const std::string& exe, const std::string& journal_path);
    // Надіслати команду і дочекатися ACK/ERR з тим самим seq (не довше timeout_ms).
    Status call(const std::string& cmd, const std::string& args,
                std::vector<std::string>& reply, int timeout_ms);
    void stop();
    pid_t pid() const { return pid_; }

private:
    struct Pending {
        bool done = false;
        bool down = false;
        std::vector<std::string> reply;
    };
    void reader_loop();

    pid_t pid_ = -1;
    int wfd_ = -1;                 // command[1]
    int rfd_ = -1;                 // reply[0]
    std::unique_ptr<LineReader> rd_;
    std::mutex wmu_;               // серіалізує записи в канал command
    std::mutex pmu_;               // захищає pending_, next_seq_, up_
    std::condition_variable pcv_;
    std::map<unsigned long long, std::shared_ptr<Pending>> pending_;
    unsigned long long next_seq_ = 1;
    bool up_ = false;
    std::atomic<bool> reader_done_{false};
    std::thread reader_;
};

Helper g_helper;

std::string describe_status(int status) {
    if (WIFEXITED(status)) return "exited with code " + std::to_string(WEXITSTATUS(status));
    if (WIFSIGNALED(status)) {
        int s = WTERMSIG(status);
        return "terminated by signal " + std::to_string(s) + " (" + strsignal(s) + ")";
    }
    return "status " + std::to_string(status);
}

bool Helper::start(const std::string& exe, const std::string& journal_path) {
    int cmd[2], rep[2];
    // O_CLOEXEC: зайві кінці не потраплять у помічника після exec.
    if (pipe2(cmd, O_CLOEXEC) == -1) { perror("pipe2(command)"); return false; }
    if (pipe2(rep, O_CLOEXEC) == -1) {
        perror("pipe2(reply)");
        close(cmd[0]); close(cmd[1]);
        return false;
    }
    pid_t p = fork();
    if (p == -1) {
        perror("fork");
        close(cmd[0]); close(cmd[1]); close(rep[0]); close(rep[1]);
        return false;
    }
    if (p == 0) {
        // Дочірній процес: розблокувати сигнали (маска успадковується через exec),
        // перенаправити command[0] -> stdin, reply[1] -> stdout. stderr - консоль.
        sigset_t none;
        sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, nullptr);
        if (dup2(cmd[0], STDIN_FILENO) == -1 || dup2(rep[1], STDOUT_FILENO) == -1) _exit(126);
        close(cmd[0]); close(cmd[1]); close(rep[0]); close(rep[1]);
        execl(exe.c_str(), "aggregator", "--journal", journal_path.c_str(), static_cast<char*>(nullptr));
        _exit(127);   // exec повертається лише при помилці
    }
    // Батько: лишаємо command[1] для запису і reply[0] для читання.
    close(cmd[0]);
    close(rep[1]);
    wfd_ = cmd[1];
    rfd_ = rep[0];
    pid_ = p;
    rd_.reset(new LineReader(rfd_, MAX_RES_LEN));

    // Рукостискання: Aggregator має надіслати READY;<pid> протягом 5 с.
    pollfd pfd{rfd_, POLLIN, 0};
    int pr;
    do { pr = poll(&pfd, 1, 5000); } while (pr == -1 && errno == EINTR);
    std::string line;
    if (pr <= 0 || rd_->next(line) != LineReader::LINE || line.rfind("READY;", 0) != 0) {
        console("Aggregator did not start (no READY within 5 s)");
        close(wfd_); wfd_ = -1;
        int st = 0;
        if (pr <= 0) kill(pid_, SIGKILL);
        waitpid(pid_, &st, 0);
        console("Aggregator " + describe_status(st));
        close(rfd_); rfd_ = -1;
        return false;
    }
    up_ = true;
    reader_ = std::thread(&Helper::reader_loop, this);
    return true;
}

void Helper::reader_loop() {
    std::string line;
    std::string reason = "EOF";
    for (;;) {
        LineReader::Result r = rd_->next(line);
        if (r == LineReader::LINE) {
            std::vector<std::string> f = split(line, ';');
            if (f[0] == "SLOW" && f.size() == 4) {          // незалежна подія
                broadcast_slow(f[1], f[2], f[3]);
                continue;
            }
            long long seq = 0;
            if ((f[0] == "ACK" || f[0] == "ERR") && f.size() >= 3 && parse_int(f[1], seq)) {
                std::lock_guard<std::mutex> lk(pmu_);
                auto it = pending_.find(static_cast<unsigned long long>(seq));
                if (it != pending_.end()) {
                    it->second->reply = f;
                    it->second->done = true;
                    pending_.erase(it);
                    pcv_.notify_all();
                } else {
                    g_journal.log("-", "seq=" + f[1], "HELPER_REPLY", "-", "late reply ignored (timeout)");
                }
                continue;
            }
            console("unexpected line from Aggregator: " + line);
            continue;
        }
        if (r == LineReader::TOO_LONG) { console("too long line from Aggregator - dropped"); continue; }
        reason = (r == LineReader::CLOSED) ? "EOF" : std::string("read error: ") + strerror(rd_->last_errno());
        break;
    }
    {
        // Помічник недоступний: усі незавершені запити отримують HELPER_ERROR.
        std::lock_guard<std::mutex> lk(pmu_);
        up_ = false;
        for (auto& kv : pending_) { kv.second->down = true; kv.second->done = true; }
        pending_.clear();
        pcv_.notify_all();
    }
    int status = 0;
    pid_t w;
    do { w = waitpid(pid_, &status, 0); } while (w == -1 && errno == EINTR);
    std::string desc = (w == pid_) ? describe_status(status) : "waitpid failed";
    if (g_stop)
        console("Aggregator PID=" + std::to_string(pid_) + " " + desc);
    else
        console("Aggregator PID=" + std::to_string(pid_) + " " + desc + " (" + reason +
                " on reply pipe). Helper-dependent operations now return HELPER_ERROR");
    g_journal.log("-", "-", "HELPER_EXIT", "pid=" + std::to_string(pid_), desc + " / " + reason);
    reader_done_ = true;
}

Helper::Status Helper::call(const std::string& cmd, const std::string& args,
                            std::vector<std::string>& reply, int timeout_ms) {
    auto p = std::make_shared<Pending>();
    unsigned long long seq;
    {
        std::lock_guard<std::mutex> lk(pmu_);
        if (!up_) return NOT_SENT;
        seq = next_seq_++;
        pending_[seq] = p;
    }
    std::string line = cmd + ";" + std::to_string(seq) + (args.empty() ? "" : ";" + args) + "\n";
    bool written;
    {
        std::lock_guard<std::mutex> lk(wmu_);
        written = (wfd_ >= 0) && write_all(wfd_, line.data(), line.size());
    }
    std::unique_lock<std::mutex> lk(pmu_);
    if (!written) { pending_.erase(seq); return NOT_SENT; }   // EPIPE: помічник завершився
    bool finished = pcv_.wait_for(lk, std::chrono::milliseconds(timeout_ms), [&] { return p->done; });
    if (!finished) { pending_.erase(seq); return TIMEOUT; }
    if (p->down) return DOWN;
    reply = p->reply;
    return OK;
}

void Helper::stop() {
    {
        // Закриття кінця запису -> Aggregator бачить EOF і завершується сам.
        std::lock_guard<std::mutex> lk(wmu_);
        if (wfd_ >= 0) { close(wfd_); wfd_ = -1; }
    }
    if (reader_.joinable()) {
        for (int i = 0; i < 30 && !reader_done_; ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (!reader_done_) {
            console("Aggregator does not exit after EOF - sending SIGKILL");
            kill(pid_, SIGKILL);
        }
        reader_.join();
    }
    if (rfd_ >= 0) { close(rfd_); rfd_ = -1; }
}

// ------------------------------------------------------------ вимірювання сервера

double cpu_ms() {
    timespec ts{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);   // user + kernel усього процесу
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

long rss_kb() {
    std::ifstream f("/proc/self/status");
    std::string key;
    while (f >> key) {
        if (key == "VmRSS:") { long v = 0; f >> v; return v; }
        std::string rest;
        std::getline(f, rest);
    }
    return -1;
}

// ------------------------------------------------------------- обробка запитів

bool valid_client_id(const std::string& id) {
    if (id == "A" || id == "B" || id == "C") return true;
    for (int i = 1; i <= 10; ++i)
        if (id == "L" + std::to_string(i)) return true;
    return false;
}

bool valid_model(const std::string& m) { return m == "M1" || m == "M2"; }

struct Session {
    std::shared_ptr<Conn> c;
    long long last_rid = 0;
    bool bound = false;
    std::string id;
    bool quit = false;
};

std::string helper_error_text(Helper::Status st) {
    if (st == Helper::NOT_SENT) return "helper down - not sent";
    if (st == Helper::TIMEOUT) return "no reply within 5 s - result unknown";
    return "helper exited before reply - result unknown";
}

// Повертає false, якщо з'єднання треба закрити (QUIT).
bool handle_line(Session& s, const std::string& line) {
    std::vector<std::string> f = split(line, ';');
    long long rid = 0;
    if (f.size() < 4 || f[0] != "REQ" || !parse_int(f[1], rid) || rid <= 0) {
        s.c->send_line("RES;0;ERR;BAD_REQUEST\n");
        g_journal.log(s.id, "0", "?", "-", "ERR BAD_REQUEST (malformed frame)");
        if (!g_quiet) console((s.id.empty() ? "?" : s.id) + " malformed frame \"" + line + "\" -> ERR;BAD_REQUEST");
        return true;
    }
    const std::string rid_s = std::to_string(rid);
    const std::string cid = f[2];
    const std::string op = f[3];
    std::vector<std::string> a(f.begin() + 4, f.end());
    const std::string who = s.bound ? s.id : cid;

    auto finish = [&](const std::string& result, const std::string& object,
                      const std::string& note = "") {
        s.c->send_line("RES;" + rid_s + ";" + result + "\n");
        g_journal.log(who, rid_s, op, object, result + (note.empty() ? "" : " (" + note + ")"));
        if (!g_quiet)
            console(who + " #" + rid_s + " " + op + (a.empty() ? "" : " " + join(a, ' ')) +
                    " -> " + result + (note.empty() ? "" : " (" + note + ")"));
    };

    if (rid <= s.last_rid) { finish("ERR;BAD_REQUEST", "-", "request_id not increasing"); return true; }
    s.last_rid = rid;

    if (op == "HELLO") {
        if (s.bound) { finish("ERR;BAD_STATE", cid, "already bound"); return true; }
        if (!a.empty() || !valid_client_id(cid)) { finish("ERR;BAD_REQUEST", cid, "client_id must be A|B|C|L1..L10"); return true; }
        {
            std::lock_guard<std::mutex> lk(g_state_mu);
            if (g_by_id.count(cid)) {
                // Повторний одночасний client_id відхиляється.
                s.c->send_line("RES;" + rid_s + ";ERR;DUPLICATE\n");
            } else {
                g_by_id[cid] = s.c;
                s.c->id = cid;
                s.bound = true;
                s.id = cid;
            }
        }
        if (!s.bound) {
            g_journal.log(cid, rid_s, op, cid, "ERR;DUPLICATE (client_id in use)");
            if (!g_quiet) console(cid + " #" + rid_s + " HELLO -> ERR;DUPLICATE (client_id in use)");
            return true;
        }
        finish("OK;WELCOME;" + cid + ";server_pid=" + std::to_string(getpid()) +
               ";helper_pid=" + std::to_string(g_helper.pid()), cid);
        return true;
    }
    if (op == "QUIT") {
        if (s.bound) {
            // Звільнити client_id до відповіді, щоб його можна було одразу використати знову.
            std::lock_guard<std::mutex> lk(g_state_mu);
            auto it = g_by_id.find(s.id);
            if (it != g_by_id.end() && it->second == s.c) g_by_id.erase(it);
        }
        finish("OK;BYE", "-");
        s.quit = true;
        return false;
    }
    if (!s.bound) { finish("ERR;BAD_STATE", "-", "HELLO required first"); return true; }
    if (cid != s.id) { finish("ERR;BAD_REQUEST", "-", "client_id does not match HELLO"); return true; }

    if (op == "PROBE") {
        if (a.size() != 1 || !is_token(a[0], 64)) { finish("ERR;BAD_REQUEST", "-"); return true; }
        std::vector<std::string> rep;
        Helper::Status st = g_helper.call("PROBE", a[0], rep, HELPER_TIMEOUT_MS);
        if (st != Helper::OK) { finish("ERR;HELPER_ERROR", a[0], helper_error_text(st)); return true; }
        if (rep[0] != "ACK" || rep.size() < 4 || rep[3] != a[0]) {
            finish("ERR;HELPER_ERROR", a[0], "unexpected helper reply");
            return true;
        }
        finish("OK;ACK;" + a[0], a[0]);
        return true;
    }
    if (op == "OBS") {
        long long ms = 0, tok = 0;
        bool ok = a.size() == 5 && is_token(a[0], 32) && valid_model(a[1]) &&
                  parse_int(a[2], ms) && ms >= 1 && ms <= 100000 &&
                  parse_int(a[3], tok) && tok >= 0 && tok <= 100000 &&
                  (a[4] == "OK" || a[4] == "ERR");
        std::string obj = a.empty() ? "-" : a[0];
        if (!ok) { finish("ERR;BAD_REQUEST", obj, "OBS id model(M1/M2) ms(1..100000) tokens(0..100000) OK/ERR"); return true; }
        std::vector<std::string> rep;
        Helper::Status st = g_helper.call("OBS", join(a, ';'), rep, HELPER_TIMEOUT_MS);
        if (st != Helper::OK) {
            finish("ERR;HELPER_ERROR", obj, helper_error_text(st));
            return true;
        }
        if (rep[0] == "ACK") finish("OK;ACCEPTED;" + a[0], obj, rep.size() > 4 ? rep[4] : "");
        else finish("ERR;" + rep[2], obj);   // DUPLICATE / BUSY / BAD_REQUEST
        return true;
    }
    if (op == "STATS") {
        if (a.size() != 1 || !valid_model(a[0])) { finish("ERR;BAD_REQUEST", "-", "STATS M1|M2"); return true; }
        std::vector<std::string> rep;
        Helper::Status st = g_helper.call("STATS", a[0], rep, HELPER_TIMEOUT_MS);
        if (st != Helper::OK) { finish("ERR;HELPER_ERROR", a[0], helper_error_text(st)); return true; }
        if (rep[0] != "ACK" || rep.size() < 4) { finish("ERR;HELPER_ERROR", a[0], "unexpected helper reply"); return true; }
        finish("OK;" + join(rep, ';', 3), a[0]);
        return true;
    }
    if (op == "SUB_ALERT") {
        if (a.size() != 1 || !(valid_model(a[0]) || a[0] == "ALL")) {
            finish("ERR;BAD_REQUEST", "-", "SUB_ALERT M1|M2|ALL");
            return true;
        }
        {
            std::lock_guard<std::mutex> lk(g_state_mu);
            s.c->subs.insert(a[0]);   // set: повторна підписка не дублює доставку
        }
        finish("OK;SUBSCRIBED;" + a[0], a[0]);
        return true;
    }
    if (op == "SRVSTAT") {
        if (!a.empty()) { finish("ERR;BAD_REQUEST", "-"); return true; }
        std::size_t n;
        {
            std::lock_guard<std::mutex> lk(g_state_mu);
            n = g_conns.size();
        }
        char buf[128];
        std::snprintf(buf, sizeof(buf), "OK;cpu_ms=%.3f;rss_kb=%ld;connections=%zu", cpu_ms(), rss_kb(), n);
        finish(buf, "-");
        return true;
    }
    finish("ERR;UNKNOWN_OP", "-");
    return true;
}

void serve(std::shared_ptr<Conn> c) {
    const std::string tag = "conn#" + std::to_string(c->num);
    console("new connection " + tag + " from " + c->peer);
    g_journal.log("-", "-", "CONNECT", tag, c->peer);

    Session s;
    s.c = c;
    LineReader rd(c->fd, MAX_REQ_LEN);
    std::string line, reason;
    for (;;) {
        LineReader::Result r = rd.next(line);
        if (r == LineReader::LINE) {
            if (!handle_line(s, line)) { reason = "QUIT"; break; }
            continue;
        }
        if (r == LineReader::CLOSED) { reason = s.quit ? "QUIT" : "EOF without QUIT"; break; }
        if (r == LineReader::TOO_LONG) {
            c->send_line("RES;0;ERR;BAD_REQUEST\n");
            reason = "frame longer than 512 bytes - protocol error";
            break;
        }
        reason = std::string("recv error: ") + strerror(rd.last_errno());
        break;
    }
    {
        std::lock_guard<std::mutex> lk(g_state_mu);
        if (s.bound) {
            auto it = g_by_id.find(s.id);
            if (it != g_by_id.end() && it->second == c) g_by_id.erase(it);   // звільнити client_id
        }
        g_conns.erase(c);   // підписки зникають разом із з'єднанням
    }
    {
        std::lock_guard<std::mutex> lk(c->wmu);
        c->open = false;
        ::shutdown(c->fd, SHUT_RDWR);
        ::close(c->fd);
    }
    g_journal.log(s.id, "-", "DISCONNECT", tag, reason);
    console((s.id.empty() ? std::string("?") : s.id) + " " + tag + " closed: " + reason);
    std::lock_guard<std::mutex> lk(g_state_mu);
    g_conns_cv.notify_all();
}

std::string exe_dir() {
    char buf[PATH_MAX];
    ssize_t n = readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n <= 0) return ".";
    buf[n] = '\0';
    std::string p(buf);
    std::size_t pos = p.rfind('/');
    return pos == std::string::npos ? "." : p.substr(0, pos);
}

void usage() {
    std::fprintf(stderr, "usage: server [--port N] [--journal FILE] [--helper PATH] [--quiet]\n");
}

}  // namespace

int main(int argc, char** argv) {
    int port = DEFAULT_PORT;
    std::string journal_path = "journal.csv";
    std::string helper_path = exe_dir() + "/aggregator";
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        long long v = 0;
        if (a == "--port" && i + 1 < argc && parse_int(argv[i + 1], v) && v > 0 && v < 65536) { port = static_cast<int>(v); ++i; }
        else if (a == "--journal" && i + 1 < argc) journal_path = argv[++i];
        else if (a == "--helper" && i + 1 < argc) helper_path = argv[++i];
        else if (a == "--quiet") g_quiet = true;
        else { usage(); return 2; }
    }

    std::signal(SIGPIPE, SIG_IGN);   // EPIPE обробляється як помилка запису
    // SIGINT/SIGTERM блокуються в усіх потоках і приймаються окремим потоком через sigwait.
    sigset_t sigs;
    sigemptyset(&sigs);
    sigaddset(&sigs, SIGINT);
    sigaddset(&sigs, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &sigs, nullptr);

    if (!g_journal.open(journal_path, "server")) {
        std::fprintf(stderr, "cannot open journal %s: %s\n", journal_path.c_str(), strerror(errno));
        return 1;
    }

    g_listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (g_listen_fd == -1) { perror("socket"); return 1; }
    int one = 1;
    setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) { std::fprintf(stderr, "inet_pton failed\n"); return 1; }
    if (bind(g_listen_fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == -1) {
        std::fprintf(stderr, "bind 127.0.0.1:%d failed: %s\n", port, strerror(errno));
        return 1;
    }
    if (listen(g_listen_fd, 16) == -1) { perror("listen"); return 1; }

    if (!g_helper.start(helper_path, journal_path)) {
        std::fprintf(stderr, "cannot start Aggregator (%s)\n", helper_path.c_str());
        close(g_listen_fd);
        return 1;
    }
    console("MetricsServer PID=" + std::to_string(getpid()) + " listening on 127.0.0.1:" +
            std::to_string(port) + ", Aggregator PID=" + std::to_string(g_helper.pid()) +
            " (2 anonymous pipes). Ctrl+C to stop.");
    g_journal.log("-", "-", "START", "port=" + std::to_string(port), "helper_pid=" + std::to_string(g_helper.pid()));

    std::thread([sigs]() {
        int sig = 0;
        sigwait(&sigs, &sig);
        g_stop = true;
        console(std::string("signal ") + strsignal(sig) + " - shutting down");
        ::shutdown(g_listen_fd, SHUT_RDWR);   // розбудити accept()
    }).detach();

    int conn_counter = 0;
    while (!g_stop) {
        sockaddr_in peer{};
        socklen_t plen = sizeof(peer);
        int cfd = accept4(g_listen_fd, reinterpret_cast<sockaddr*>(&peer), &plen, SOCK_CLOEXEC);
        if (cfd == -1) {
            if (g_stop) break;
            if (errno == EINTR || errno == ECONNABORTED) continue;
            if (errno == EMFILE || errno == ENFILE) {
                console(std::string("accept: ") + strerror(errno));
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }
            console(std::string("accept failed: ") + strerror(errno));
            break;
        }
        timeval tv{3, 0};   // запис клієнту не довше 3 с, інакше - від'єднання
        setsockopt(cfd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        // Без алгоритму Nagle: короткі рядки (EVT, потім RES) ідуть одразу,
        // без очікування ACK, яке разом із затриманим ACK давало ~40 мс затримки.
        int nodelay = 1;
        setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
        char ip[INET_ADDRSTRLEN] = "?";
        inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));

        auto c = std::make_shared<Conn>();
        c->fd = cfd;
        c->num = ++conn_counter;
        c->peer = std::string(ip) + ":" + std::to_string(ntohs(peer.sin_port));
        {
            std::lock_guard<std::mutex> lk(g_state_mu);
            if (g_conns.size() >= static_cast<std::size_t>(MAX_CONNECTIONS)) {
                const char* msg = "EVT;BUSY;too_many_connections\n";
                send_all(cfd, msg, std::strlen(msg));
                close(cfd);
                g_journal.log("-", "-", "CONNECT", c->peer, "rejected BUSY");
                continue;
            }
            g_conns.insert(c);
        }
        std::thread(serve, c).detach();
    }
    close(g_listen_fd);

    // Завершення: розірвати клієнтські з'єднання, дочекатися потоків, закрити канал до помічника.
    {
        std::unique_lock<std::mutex> lk(g_state_mu);
        for (const auto& c : g_conns) ::shutdown(c->fd, SHUT_RDWR);
        g_conns_cv.wait_for(lk, std::chrono::seconds(5), [] { return g_conns.empty(); });
    }
    g_helper.stop();
    g_journal.log("-", "-", "STOP", "-", "OK");
    console("server stopped");
    return 0;
}
