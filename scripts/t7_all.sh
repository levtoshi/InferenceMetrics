#!/usr/bin/env bash
# T7: навантажувальний дослід для N = 1, 5, 10 з'єднань, RUNS запусків кожного.
# Перед кожним запуском - новий сервер (однаковий стан сервісу), після - Ctrl+C (SIGINT).
# Результати: t7_results.csv у поточній папці + рядки RESULT на екрані.
# Запуск: scripts/t7_all.sh [port] [runs]
PORT=${1:-50707}
RUNS=${2:-3}
DIR="$(cd "$(dirname "$0")/.." && pwd)"
for N in 1 5 10; do
    for r in $(seq 1 "$RUNS"); do
        LOG="server_N${N}_run${r}.log"
        "$DIR/build/server" --port "$PORT" --quiet > "$LOG" 2>&1 &
        SPID=$!
        # дочекатися, поки сервер почне слухати порт (не довше 5 с)
        for i in $(seq 1 50); do grep -q "listening" "$LOG" 2>/dev/null && break; sleep 0.1; done
        if ! grep -q "listening" "$LOG"; then echo "server did not start, see $LOG"; kill "$SPID"; exit 1; fi
        echo "--- N=$N run $r (server PID $SPID)"
        "$DIR/build/client" --port "$PORT" --bench "$N" | grep -E "RESULT|failed"
        kill -INT "$SPID"
        wait "$SPID"
    done
done
echo
if command -v column >/dev/null; then column -s, -t t7_results.csv; else cat t7_results.csv; fi
