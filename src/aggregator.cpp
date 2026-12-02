// aggregator.cpp - допоміжний процес Aggregator (варіант 7, InferenceMetrics).
//
// Запускається сервером через fork()+exec. Команди читає зі stdin
// (анонімний канал command), відповіді пише в stdout (канал reply),
// діагностику - у stderr (консоль сервера). Єдиний власник агрегатів:
// усі OBS обробляються послідовно в одному потоці, тому стан узгоджений.
//
// Внутрішній протокол (рядки з LF, поля через ';'):
//   сервер -> Aggregator:  PROBE;<seq>;<token>
//                          OBS;<seq>;<id>;<model>;<ms>;<tokens>;<OK|ERR>
//                          STATS;<seq>;<model>
//   Aggregator -> сервер:  READY;<pid>                  (один раз після старту)
//                          ACK;<seq>;PROBE;<token>
//                          ACK;<seq>;OBS;<id>;<SLOW|NORMAL>
//                          ACK;<seq>;STATS;<model>;total=..;ok=..;err=..;mean_ms=..;tokens=..
//                          ERR;<seq>;<DUPLICATE|BUSY|BAD_REQUEST>
//                          SLOW;<id>;<model>;<ms>       (подія, не відповідь)
#include "common.hpp"

#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <unistd.h>

using namespace im;

namespace {

struct ModelStat {
    long long total = 0, ok = 0, err = 0;
    long long sum_ms_ok = 0, tokens_ok = 0;
};

std::map<std::string, ModelStat> g_stats = {{"M1", {}}, {"M2", {}}};
std::set<std::string> g_ids;           // прийняті id вимірювань (перевірка DUPLICATE)
std::string g_out_path = "inference_metrics.csv";
Journal g_journal;

void reply(const std::string& line) {
    std::string s = line + "\n";
    if (!write_all(STDOUT_FILENO, s.data(), s.size())) {
        std::fprintf(stderr, "[aggregator] write to server failed (%s), exiting\n", std::strerror(errno));
        _exit(1);
    }
}

std::string mean_str(const ModelStat& s) {
    return s.ok == 0 ? std::string("NA") : std::to_string(s.sum_ms_ok / s.ok);  // ціла частина
}

std::string stats_fields(const std::string& model) {
    const ModelStat& s = g_stats[model];
    return model + ";total=" + std::to_string(s.total) + ";ok=" + std::to_string(s.ok) +
           ";err=" + std::to_string(s.err) + ";mean_ms=" + mean_str(s) +
           ";tokens=" + std::to_string(s.tokens_ok);
}

// Файл результатів: два підсумки (M1, M2). Пишемо у тимчасовий файл
// і атомарно підміняємо через rename, щоб файл ніколи не був напівзаписаним.
void write_results() {
    std::string tmp = g_out_path + ".tmp";
    FILE* f = std::fopen(tmp.c_str(), "w");
    if (!f) {
        std::fprintf(stderr, "[aggregator] cannot write %s: %s\n", tmp.c_str(), std::strerror(errno));
        return;
    }
    std::fprintf(f, "model,total,ok,err,mean_ms,tokens\n");
    for (const auto& kv : g_stats) {
        const ModelStat& s = kv.second;
        std::fprintf(f, "%s,%lld,%lld,%lld,%s,%lld\n", kv.first.c_str(), s.total, s.ok, s.err,
                     mean_str(s).c_str(), s.tokens_ok);
    }
    std::fclose(f);
    if (std::rename(tmp.c_str(), g_out_path.c_str()) != 0)
        std::fprintf(stderr, "[aggregator] rename failed: %s\n", std::strerror(errno));
}

bool valid_obs(const std::vector<std::string>& f) {
    long long ms = 0, tok = 0;
    return is_token(f[2], 32) && (f[3] == "M1" || f[3] == "M2") &&
           parse_int(f[4], ms) && ms >= 1 && ms <= 100000 &&
           parse_int(f[5], tok) && tok >= 0 && tok <= 100000 &&
           (f[6] == "OK" || f[6] == "ERR");
}

void handle(const std::string& line) {
    std::vector<std::string> f = split(line, ';');
    const std::string& cmd = f[0];
    std::string seq = f.size() > 1 ? f[1] : "0";

    if (cmd == "PROBE" && f.size() == 3) {
        reply("ACK;" + seq + ";PROBE;" + f[2]);
        g_journal.log("-", "seq=" + seq, "PROBE", f[2], "ACK");
        return;
    }
    if (cmd == "OBS" && f.size() == 7) {
        if (!valid_obs(f)) {
            reply("ERR;" + seq + ";BAD_REQUEST");
            g_journal.log("-", "seq=" + seq, "OBS", f[2], "ERR BAD_REQUEST");
            return;
        }
        const std::string& id = f[2];
        if (g_ids.count(id)) {
            reply("ERR;" + seq + ";DUPLICATE");
            g_journal.log("-", "seq=" + seq, "OBS", id, "ERR DUPLICATE");
            return;
        }
        if (g_ids.size() >= MAX_OBSERVATIONS) {
            reply("ERR;" + seq + ";BUSY");
            g_journal.log("-", "seq=" + seq, "OBS", id, "ERR BUSY (limit)");
            return;
        }
        long long ms = 0, tok = 0;
        parse_int(f[4], ms);
        parse_int(f[5], tok);
        g_ids.insert(id);
        ModelStat& s = g_stats[f[3]];
        s.total++;
        bool ok = (f[6] == "OK");
        if (ok) { s.ok++; s.sum_ms_ok += ms; s.tokens_ok += tok; }
        else s.err++;

        bool slow = ok && ms >= 300;   // поріг: успішна відповідь ms >= 300
        write_results();               // файл оновлено до ACK
        g_journal.log("-", "seq=" + seq, "OBS", id,
                      "ACCEPTED " + f[3] + " " + f[4] + "ms " + f[6]);
        if (slow) {
            reply("SLOW;" + id + ";" + f[3] + ";" + f[4]);   // подія для сервера
            g_journal.log("-", "SLOW", "ALERT", id, f[3] + " " + f[4] + "ms");
        }
        reply("ACK;" + seq + ";OBS;" + id + ";" + (slow ? "SLOW" : "NORMAL"));
        return;
    }
    if (cmd == "STATS" && f.size() == 3 && (f[2] == "M1" || f[2] == "M2")) {
        reply("ACK;" + seq + ";STATS;" + stats_fields(f[2]));
        g_journal.log("-", "seq=" + seq, "STATS", f[2], "ACK");
        return;
    }
    reply("ERR;" + seq + ";BAD_REQUEST");
    g_journal.log("-", "seq=" + seq, cmd, "-", "ERR BAD_REQUEST");
}

}  // namespace

int main(int argc, char** argv) {
    std::string journal_path = "journal.csv";
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--journal" && i + 1 < argc) journal_path = argv[++i];
        else if (a == "--out" && i + 1 < argc) g_out_path = argv[++i];
        else {
            std::fprintf(stderr, "usage: aggregator [--journal FILE] [--out FILE]\n"
                                 "(normally started by server; reads stdin, writes stdout)\n");
            return 2;
        }
    }
    // Ctrl+C у терміналі сервера надходить усій групі процесів. Aggregator його
    // ігнорує і завершується штатно, коли сервер закриє канал команд (EOF).
    std::signal(SIGINT, SIG_IGN);
    std::signal(SIGPIPE, SIG_IGN);   // запис у закритий канал -> EPIPE замість сигналу

    if (!g_journal.open(journal_path, "aggregator"))
        std::fprintf(stderr, "[aggregator] cannot open journal %s: %s\n", journal_path.c_str(), std::strerror(errno));

    std::fprintf(stderr, "[aggregator] PID=%d started, ppid=%d\n", getpid(), getppid());
    g_journal.log("-", "-", "START", "-", "ppid=" + std::to_string(getppid()));
    write_results();
    reply("READY;" + std::to_string(getpid()));

    LineReader rd(STDIN_FILENO, MAX_RES_LEN);
    std::string line;
    for (;;) {
        LineReader::Result r = rd.next(line);
        if (r == LineReader::LINE) { handle(line); continue; }
        if (r == LineReader::CLOSED) {
            std::fprintf(stderr, "[aggregator] EOF on command pipe, exiting\n");
            g_journal.log("-", "-", "EXIT", "-", "EOF from server");
            break;
        }
        std::fprintf(stderr, "[aggregator] command pipe error (%d), exiting\n", static_cast<int>(r));
        g_journal.log("-", "-", "EXIT", "-", "pipe error");
        break;
    }
    write_results();
    return 0;
}
