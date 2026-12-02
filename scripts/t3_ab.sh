#!/usr/bin/env bash
# T3: клієнти A і B майже одночасно надсилають по 50 вимірювань моделі M1.
#   A: 50 x (100 ms, 10 tokens, OK)  - нормальні
#   B: 50 x (400 ms, 20 tokens, OK)  - повільні, кожне дає EVT;SLOW
# Очікуваний підсумок M1: total=100 ok=100 err=0 mean_ms=250 tokens=1500, 50 SLOW.
# Запуск: scripts/t3_ab.sh [port]   (з кореня репозиторію)
PORT=${1:-50707}
DIR="$(cd "$(dirname "$0")/.." && pwd)"
CLIENT="$DIR/build/client"
gen() {  # gen <prefix> <ms> <tokens>
    for i in $(seq -w 1 50); do echo "OBS $1$i M1 $2 $3 OK"; done
    echo "QUIT"
}
gen TA 100 10 | "$CLIENT" --port "$PORT" --id A > t3_A.log 2>&1 &
PA=$!
gen TB 400 20 | "$CLIENT" --port "$PORT" --id B > t3_B.log 2>&1 &
PB=$!
echo "started A (PID $PA) and B (PID $PB) at the same time"
wait $PA; RA=$?
wait $PB; RB=$?
echo "A finished (exit $RA): $(grep -c ';OK;ACCEPTED;' t3_A.log) accepted"
echo "B finished (exit $RB): $(grep -c ';OK;ACCEPTED;' t3_B.log) accepted"
echo "first and last request of each client:"
grep '>> REQ' t3_A.log | sed -n '2p;$p'
grep '>> REQ' t3_B.log | sed -n '2p;$p'
