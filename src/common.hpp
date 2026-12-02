// common.hpp - спільні засоби для server, client, aggregator.
// Протокол: ASCII-рядки, поля через ';', кінець рядка LF (див. README.md).
#pragma once

#include <cstddef>
#include <mutex>
#include <string>
#include <vector>

namespace im {

constexpr std::size_t MAX_REQ_LEN = 512;   // запит клієнта, включно з LF
constexpr std::size_t MAX_RES_LEN = 4096;  // відповідь / подія, включно з LF
constexpr int DEFAULT_PORT = 50707;
constexpr int PROBE_TIMEOUT_MS = 10000;    // клієнт: строк очікування RES на свій запит
constexpr int HELPER_TIMEOUT_MS = 5000;    // сервер: строк очікування ACK від Aggregator (< 10 с)
constexpr int MAX_CONNECTIONS = 32;        // одночасні клієнтські з'єднання
constexpr std::size_t MAX_OBSERVATIONS = 1000;  // межа збережених OBS в Aggregator

std::vector<std::string> split(const std::string& s, char delim);
std::string join(const std::vector<std::string>& v, char delim, std::size_t from = 0);

// Строгий розбір десяткового цілого (допускається '-' на початку).
bool parse_int(const std::string& s, long long& out);

// Непорожній рядок із символів [A-Za-z0-9_.-] довжиною до maxlen.
bool is_token(const std::string& s, std::size_t maxlen);

// Локальний час "YYYY-MM-DD HH:MM:SS.mmm".
std::string now_str();
// Лише час "HH:MM:SS.mmm" для консолі.
std::string clock_str();

// Повна передача: повторює send/write, доки не передано всі байти.
bool send_all(int fd, const char* buf, std::size_t len);   // сокет, MSG_NOSIGNAL
bool write_all(int fd, const char* buf, std::size_t len);  // pipe / файл

// Виділення рядків (до LF) з потоку байтів. Накопичує фрагменти,
// залишок зберігає для наступного виклику, обмежує довжину кадру.
class LineReader {
public:
    enum Result { LINE, CLOSED, ERROR, TOO_LONG, TIMEOUT };
    LineReader(int fd, std::size_t max_len) : fd_(fd), max_len_(max_len) {}
    Result next(std::string& line);
    int last_errno() const { return err_; }
private:
    int fd_;
    std::size_t max_len_;
    std::string buf_;
    int err_ = 0;
};

// Журнал операцій: CSV, одна строка = один виклик write() з O_APPEND,
// тому server і aggregator можуть писати в один файл.
class Journal {
public:
    bool open(const std::string& path, const std::string& role);
    void log(const std::string& client_id, const std::string& ref,
             const std::string& op, const std::string& object,
             const std::string& result);
    ~Journal();
private:
    int fd_ = -1;
    std::string role_;
    std::mutex mu_;
};

// Значення для журналу без ',' і переведень рядка.
std::string csv_safe(const std::string& s);

}  // namespace im
