// common.cpp - реалізація спільних засобів.
#include "common.hpp"

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <ctime>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

namespace im {

std::vector<std::string> split(const std::string& s, char delim) {
    std::vector<std::string> out;
    std::string cur;
    for (char c : s) {
        if (c == delim) { out.push_back(cur); cur.clear(); }
        else cur.push_back(c);
    }
    out.push_back(cur);
    return out;
}

std::string join(const std::vector<std::string>& v, char delim, std::size_t from) {
    std::string out;
    for (std::size_t i = from; i < v.size(); ++i) {
        if (i > from) out.push_back(delim);
        out += v[i];
    }
    return out;
}

bool parse_int(const std::string& s, long long& out) {
    if (s.empty() || s.size() > 18) return false;
    std::size_t i = 0;
    bool neg = false;
    if (s[0] == '-') { neg = true; i = 1; if (s.size() == 1) return false; }
    long long v = 0;
    for (; i < s.size(); ++i) {
        if (s[i] < '0' || s[i] > '9') return false;
        v = v * 10 + (s[i] - '0');
    }
    out = neg ? -v : v;
    return true;
}

bool is_token(const std::string& s, std::size_t maxlen) {
    if (s.empty() || s.size() > maxlen) return false;
    for (char c : s) {
        bool ok = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                  (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.';
        if (!ok) return false;
    }
    return true;
}

static std::string fmt_time(bool with_date) {
    using namespace std::chrono;
    auto now = system_clock::now();
    std::time_t t = system_clock::to_time_t(now);
    int ms = static_cast<int>(duration_cast<milliseconds>(now.time_since_epoch()).count() % 1000);
    std::tm tm{};
    localtime_r(&t, &tm);
    char buf[64];
    std::strftime(buf, sizeof(buf), with_date ? "%Y-%m-%d %H:%M:%S" : "%H:%M:%S", &tm);
    char out[80];
    std::snprintf(out, sizeof(out), "%s.%03d", buf, ms);
    return out;
}

std::string now_str() { return fmt_time(true); }
std::string clock_str() { return fmt_time(false); }

bool send_all(int fd, const char* buf, std::size_t len) {
    while (len > 0) {
        ssize_t n = ::send(fd, buf, len, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;   // EPIPE, ECONNRESET, EAGAIN (SO_SNDTIMEO) ...
        buf += n;
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

bool write_all(int fd, const char* buf, std::size_t len) {
    while (len > 0) {
        ssize_t n = ::write(fd, buf, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;   // EPIPE - читач закрив канал
        buf += n;
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

LineReader::Result LineReader::next(std::string& line) {
    for (;;) {
        std::size_t pos = buf_.find('\n');
        if (pos != std::string::npos) {
            if (pos + 1 > max_len_) { buf_.clear(); return TOO_LONG; }
            line = buf_.substr(0, pos);
            buf_.erase(0, pos + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();  // CRLF -> LF
            return LINE;
        }
        if (buf_.size() >= max_len_) { buf_.clear(); return TOO_LONG; }
        char tmp[4096];
        ssize_t n = ::read(fd_, tmp, sizeof(tmp));
        if (n > 0) { buf_.append(tmp, static_cast<std::size_t>(n)); continue; }
        if (n == 0) return CLOSED;                         // EOF: писач закрив кінець
        if (errno == EINTR) continue;
        err_ = errno;
        if (errno == EAGAIN || errno == EWOULDBLOCK) return TIMEOUT;  // SO_RCVTIMEO
        return ERROR;
    }
}

std::string csv_safe(const std::string& s) {
    std::string out = s;
    for (char& c : out)
        if (c == ',' || c == '\n' || c == '\r') c = ' ';
    return out;
}

bool Journal::open(const std::string& path, const std::string& role) {
    role_ = role;
    fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (fd_ < 0) return false;
    struct stat st{};
    if (fstat(fd_, &st) == 0 && st.st_size == 0) {
        const char* hdr = "time,pid,role,client_id,request_id_or_event,operation,object,result\n";
        write_all(fd_, hdr, std::char_traits<char>::length(hdr));
    }
    return true;
}

void Journal::log(const std::string& client_id, const std::string& ref,
                  const std::string& op, const std::string& object,
                  const std::string& result) {
    if (fd_ < 0) return;
    std::string line = now_str() + "," + std::to_string(getpid()) + "," + role_ + "," +
                       csv_safe(client_id.empty() ? "-" : client_id) + "," +
                       csv_safe(ref.empty() ? "-" : ref) + "," +
                       csv_safe(op) + "," +
                       csv_safe(object.empty() ? "-" : object) + "," +
                       csv_safe(result) + "\n";
    std::lock_guard<std::mutex> lk(mu_);
    write_all(fd_, line.data(), line.size());   // один write - один рядок
}

Journal::~Journal() {
    if (fd_ >= 0) ::close(fd_);
}

}  // namespace im
