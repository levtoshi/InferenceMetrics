# InferenceMetrics - ЛР №7 з ОС, варіант 7

Локальна багатопроцесна служба телеметрії AI-застосунків. Клієнти надсилають синтетичні вимірювання (модель, час відповіді, токени, статус), окремий процес Aggregator рахує статистику й виявляє повільні успішні запити, підписані клієнти одразу отримують попередження.

Команда: Парцей Ерік, Ливицький Дмитро, Островка Петро.
ОС: Linux (Ubuntu), C++17, GCC, нативні POSIX API.

## Процеси

```
 client A ─┐
 client B ─┼── TCP 127.0.0.1:50707 ──> server (MetricsServer) ──── pipe "command" ───> aggregator
 client C ─┘   (IPC 1, потік на клієнта)       │                <─── pipe "reply" ─────   (IPC 2)
                                               └─ journal.csv                         └─ inference_metrics.csv
```

| Процес | Виконуваний файл | Роль |
|---|---|---|
| MetricsServer | `build/server` | приймає TCP-з'єднання, перевіряє запити, маршрутизує їх до Aggregator, розсилає події SLOW |
| Клієнти A, B, C | `build/client` | один виконуваний файл, різні `--id`; постійне з'єднання, окремий потік читання |
| Aggregator | `build/aggregator` | запускається сервером (fork + exec), єдиний власник агрегатів, пише `inference_metrics.csv` |

Під час роботи існує щонайменше 5 PID: server, aggregator, 3 клієнти.

## Чому саме ці два механізми IPC

- **TCP loopback (IPC 1).** Клієнти - незалежні процеси, не родичі сервера. Потрібні двобічні постійні з'єднання і кілька одночасних клієнтів. Адреса лише 127.0.0.1, назовні служба не відкривається.
- **Два анонімні канали (IPC 2).** Aggregator - дочірній процес сервера, зв'язок один-до-одного. Канал однобічний, тому їх два: `command` (сервер -> stdin помічника) і `reply` (stdout помічника -> сервер). Коли процес завершується, ядро закриває його кінці каналу, і сервер одразу бачить EOF. Імена у файловій системі не потрібні.

## Збирання і запуск

```bash
sudo apt install -y build-essential git bsdextrautils
git clone https://github.com/levtoshi/InferenceMetrics.git
cd InferenceMetrics
make                       # Release, -O2; результат у build/
```

```bash
build/server --port 50707                    # сам запускає build/aggregator
build/client --port 50707 --id A             # інтерактивно, HELP - список команд
build/client --port 50707 --id C --script scenarios/t2_C.txt
build/client --port 50707 --bench 5          # тест T7: L1..L5, по 50 PROBE
```

Параметри сервера: `--port N` (типово 50707), `--journal FILE` (типово `journal.csv` у поточній папці), `--helper PATH` (типово `aggregator` поруч із `server`), `--quiet` (не друкувати кожен запит у консоль). Сервер зупиняють клавішами Ctrl+C: він розриває з'єднання, закриває канал команд, чекає завершення Aggregator і забирає його статус через `waitpid`.

Файли `journal.csv`, `inference_metrics.csv`, `t7_results.csv` створюються в поточній папці.

## Контракт клієнт - сервер (TCP)

ASCII-рядки, поля розділені `;`, кожен рядок закінчується LF (CR перед LF ігнорується). Поля не містять `;`, CR, LF.

```
REQ;<request_id>;<client_id>;<OP>;<arg1>;...
RES;<request_id>;OK;<data1>;...
RES;<request_id>;ERR;<error_code>
EVT;<event_type>;<data1>;...
```

Правила:
- `request_id` - додатне ціле, кожен наступний більший за попередній у межах з'єднання (так він унікальний). RES повторює ID, EVT не є відповіддю.
- Перший запит - `HELLO`, він прив'язує `client_id` (A, B, C, L1...L10) до з'єднання. Поки той самий ID зайнятий іншим з'єднанням, повтор отримує `DUPLICATE`. Після QUIT або розриву ID звільняється.
- У клієнта лише один незавершений REQ на з'єднання. EVT можуть надійти між будь-якими відповідями, тому клієнт читає сокет окремим потоком.
- Довжина запиту до 512 байтів, відповіді/події до 4096 байтів (включно з LF). Задовгий запит: сервер відповідає `RES;0;ERR;BAD_REQUEST` і закриває з'єднання.
- Кадр, який не розбирається (немає `REQ`, менше 4 полів, некоректний ID): `RES;0;ERR;BAD_REQUEST`, з'єднання лишається.
- TCP - потік байтів: обидві сторони накопичують вхідні байти до LF і передають дані повністю (`send_all`), враховуючи часткові `send`/`recv`.

| Операція | Аргументи | Успішна відповідь |
|---|---|---|
| `HELLO` | - | `OK;WELCOME;<client_id>;server_pid=<pid>;helper_pid=<pid>` |
| `PROBE` | `token` ([A-Za-z0-9_.-], до 64) | `OK;ACK;<token>` - пройшов сервер -> Aggregator -> сервер |
| `OBS` | `id model ms tokens status` | `OK;ACCEPTED;<id>` |
| `STATS` | `model` | `OK;<model>;total=..;ok=..;err=..;mean_ms=..;tokens=..` |
| `SUB_ALERT` | `M1` / `M2` / `ALL` | `OK;SUBSCRIBED;<target>` |
| `SRVSTAT` | - | `OK;cpu_ms=..;rss_kb=..;connections=..` - для T7 |
| `QUIT` | - | `OK;BYE`, після чого сервер закриває з'єднання |

`OBS`: `id` унікальний ([A-Za-z0-9_.-], до 32 символів), `model` - M1 або M2, `ms` 1...100000, `tokens` 0...100000, `status` - OK або ERR.
`STATS`: `mean_ms` - ціла частина середнього часу успішних запитів, `tokens` - сума токенів успішних. Якщо OK-запитів немає, `mean_ms=NA`.
`SUB_ALERT`: діє до розриву з'єднання, повторна підписка не дублює доставку.

Подія: `EVT;SLOW;<id>;<model>;<ms>` - для успішного вимірювання з `ms >= 300` усім підписаним на цю модель або на ALL.

Коди помилок:

| Код | Коли |
|---|---|
| `BAD_REQUEST` | неправильний формат, кількість чи значення аргументів, ID запиту не зростає, client_id не збігається з HELLO |
| `UNKNOWN_OP` | невідома операція |
| `BAD_STATE` | запит до HELLO або повторний HELLO |
| `DUPLICATE` | id вимірювання вже прийнято, або client_id уже зайнятий |
| `HELPER_ERROR` | Aggregator завершився або не відповів за 5 с |
| `BUSY` | досягнуто межу 1000 збережених вимірювань (`EVT;BUSY;too_many_connections` - понад 32 з'єднання) |

`NOT_FOUND` і `CONFLICT` з методички цей варіант не використовує.

## Внутрішній протокол сервер - Aggregator (два pipe)

Ті самі рядки з LF. `seq` - порядковий номер, за ним сервер зіставляє відповідь із запитом.

```
сервер -> Aggregator:  PROBE;<seq>;<token>
                       OBS;<seq>;<id>;<model>;<ms>;<tokens>;<OK|ERR>
                       STATS;<seq>;<model>
Aggregator -> сервер:  READY;<pid>                       один раз після старту (рукостискання)
                       ACK;<seq>;PROBE;<token>
                       ACK;<seq>;OBS;<id>;<SLOW|NORMAL>
                       ACK;<seq>;STATS;<model>;total=..;ok=..;err=..;mean_ms=..;tokens=..
                       ERR;<seq>;<DUPLICATE|BUSY|BAD_REQUEST>
                       SLOW;<id>;<model>;<ms>             подія, не відповідь (надходить перед ACK)
```

Aggregator пише протокол у stdout, а діагностику в stderr (консоль сервера). Після кожного прийнятого OBS він атомарно оновлює `inference_metrics.csv` (запис у `.tmp` і `rename`) ще до ACK.

## Синхронізація

- Агрегати зберігаються лише в процесі Aggregator, і він обробляє команди послідовно в одному потоці. Тому конкурентні OBS від різних клієнтів не можуть зіпсувати підсумки (синхронізація через порядок повідомлень у каналі).
- Сервер: `g_state_mu` захищає таблицю client_id і підписки. Під ним лише вибирають адресатів, а надсилають уже без нього (mutex не тримається під час I/O).
- Кожен сокет має власний mutex запису. Відповідь клієнту і подія SLOW з іншого потоку не перемішуються в одному з'єднанні.
- Канал `command`: записи серіалізує mutex. Канал `reply` читає один потік. Запити, що чекають відповіді, зберігаються в таблиці `seq -> очікування` з condition variable.

## Обробка помилок

- Перевіряються всі повернення API. `send`/`write` повторюються до повної передачі, `EINTR` повторюється, `SIGPIPE` ігнорується, `EPIPE` обробляється як помилка.
- Клієнт закрився без QUIT: `recv` повертає 0, сервер пише в журнал `EOF without QUIT`, звільняє client_id і підписки, інші сеанси працюють далі.
- Aggregator завершився: потік читання отримує EOF на каналі `reply` і через `waitpid` забирає код або сигнал. Незавершені запити отримують `HELPER_ERROR`, наступні залежні (PROBE, OBS, STATS) теж, причому одразу. Безпечні операції (HELLO, SUB_ALERT, SRVSTAT, QUIT) працюють. Автоматичного перезапуску немає.
- Aggregator не відповідає 5 с: `HELPER_ERROR` з позначкою `result unknown` у журналі. Непідтверджений OBS не видається за успішний.
- Повільний одержувач: запис у сокет обмежено 3 с (`SO_SNDTIMEO`). Якщо клієнт не читає, з'єднання розривається, а в журналі з'являється запис.
- Клієнт: на кожен запит тайм-аут 10 с. Якщо відповіді немає, виводиться `result unknown`.

## Журнал і файли результатів

`journal.csv` - спільний для server і aggregator: кожен рядок записується одним `write()` у файл, відкритий з `O_APPEND`.

```
time,pid,role,client_id,request_id_or_event,operation,object,result
```

`object` - ідентифікатор прикладного об'єкта (id вимірювання, token, модель). Для подій: `request_id_or_event = EVT` (server, доставка SLOW) або `SLOW` (aggregator, виявлення).

`inference_metrics.csv` (від Aggregator) - два підсумки:

```
model,total,ok,err,mean_ms,tokens
```

`t7_results.csv` (від `client --bench`) - по рядку на кожен запуск T7:

```
time,N,S,E,T_s,RTT_avg_ms,S_per_T,server_cpu_ms,server_ram_kb
```

## Тести

| Тест | Як виконати |
|---|---|
| T1 IPC | сервер і три інтерактивні клієнти A, B, C; у кожному `PROBE <token>`; `ps -o pid,ppid,stat,args -C server,aggregator,client` |
| T2 сценарій | `scenarios/t2_C.txt` (першим), потім `t2_A.txt`, `t2_B.txt`; перевірити `inference_metrics.csv`, `journal.csv` |
| T3 конкурентність | `scenarios/t3_C.txt`, потім `scripts/t3_ab.sh`: A і B одночасно по 50 OBS, C під час навантаження робить STATS і PROBE |
| T4 валідація | `scenarios/t4_C.txt`, на паузі - другий клієнт з `--id C` |
| T5 розрив | закрити клієнт B через Ctrl+C, клієнт A продовжує роботу, B підключається знову |
| T6 помічник | `kill <helper_pid>`, далі PROBE/STATS/OBS -> `HELPER_ERROR` без зависання |
| T7 навантаження | `scripts/t7_all.sh`: для N = 1, 5, 10 по 3 запуски, перед кожним новий `server --quiet`, потім `client --bench N` |

T7: після HELLO всіх N з'єднань клієнт запитує `SRVSTAT` і запускає відлік. Кожне з'єднання (окремий потік L1...LN) надсилає 50 PROBE з різними token, кожен наступний - після відповіді на попередній. RTT міряється за `steady_clock` (монотонний годинник). T - від старту до завершення останнього потоку. Після серії, ще до відключення, клієнт знову запитує `SRVSTAT`: CPU сервера - різниця `CLOCK_PROCESS_CPUTIME_ID` (user + kernel), RAM - `VmRSS` з `/proc/self/status`.

## Використані API Linux і відповідники у Windows

| Призначення | Linux (реалізовано) | Windows (відповідник) |
|---|---|---|
| Анонімні канали | `pipe2(fd, O_CLOEXEC)` | `CreatePipe` + `SetHandleInformation(HANDLE_FLAG_INHERIT, 0)` |
| Запуск помічника | `fork` + `dup2` на 0/1 + `execl` | `CreateProcessW` з `STARTF_USESTDHANDLES`, `bInheritHandles = TRUE` |
| Читання/запис каналу | `read` / `write`, EOF = 0 | `ReadFile` / `WriteFile`, `ERROR_BROKEN_PIPE` |
| Завершення помічника | `waitpid`, `WIFEXITED` / `WIFSIGNALED` | `WaitForSingleObject` + `GetExitCodeProcess` |
| Сокети | `socket` / `bind` / `listen` / `accept4` / `connect` / `send` / `recv` / `close` | Winsock: `WSAStartup`, ті самі виклики, `closesocket`, `WSACleanup` |
| Помилки сокетів | `errno` | `WSAGetLastError()`, `INVALID_SOCKET`, `SOCKET_ERROR` |
| Без SIGPIPE | `MSG_NOSIGNAL`, `signal(SIGPIPE, SIG_IGN)` | не потрібно (у Windows немає SIGPIPE) |
| Тайм-аути сокета | `SO_RCVTIMEO` / `SO_SNDTIMEO` з `timeval` | ті самі опції з `DWORD` у мс |
| Потоки, mutex | `std::thread`, `std::mutex` (pthreads) | `std::thread`, `std::mutex` (Win32) |
| Сигнал завершення | `sigwait` для SIGINT/SIGTERM | `SetConsoleCtrlHandler` |
| CPU процесу | `clock_gettime(CLOCK_PROCESS_CPUTIME_ID)` | `GetProcessTimes` (kernel + user) |
| Резидентна пам'ять | `VmRSS` з `/proc/self/status` | `GetProcessMemoryInfo` -> `WorkingSetSize` |
| Альтернатива IPC 2 | POSIX MQ: `mq_open` / `mq_send` / `mq_receive` | named pipe: `CreateNamedPipeW` / `ConnectNamedPipe` |
