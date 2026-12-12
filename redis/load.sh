#!/bin/sh
set -eu

key="leaderboard:$(date +%s):$$"
players=1000
updates=50000

echo "=== 1. Load: $updates ZADD operations, $players players ==="
echo "Key: $key"
start=$(redis-cli TIME)
awk -v key="$key" -v players="$players" -v updates="$updates" '
BEGIN {
    for (i = 1; i <= updates; i++) {
        player = sprintf("player-%04d", (i - 1) % players + 1)
        printf "ZADD %s GT %d %s\r\n", key, i, player
    }
}' | redis-cli --pipe
finish=$(redis-cli TIME)
elapsed=$(printf '%s\n' "$start" "$finish" | awk '
    NR == 1 { start_seconds = $1 }
    NR == 2 { start_micros = $1 }
    NR == 3 { end_seconds = $1 }
    NR == 4 { printf "%.0f\n", (end_seconds - start_seconds) * 1000 + ($1 - start_micros) / 1000 }
')
if [ "$elapsed" -gt 0 ]; then
    echo "$elapsed ms, $((updates * 1000 / elapsed)) updates/sec"
fi

printf '\n=== 2. Leaderboard after load ===\n'
count=$(redis-cli ZCARD "$key")
echo "Players: $count"
[ "$count" = "$players" ]
[ "$(redis-cli ZSCORE "$key" player-1000)" = "$updates" ]
redis-cli ZREVRANGE "$key" 0 9 WITHSCORES

printf '\n=== 3. Redis after load ===\n'
redis-cli INFO memory | grep -E '^(used_memory_human|maxmemory_human|maxmemory_policy):'
redis-cli INFO persistence | grep -E '^(aof_enabled|aof_current_size|aof_last_write_status):'
redis-cli INFO stats | grep '^evicted_keys:'

# Keep the latest result available for inspection for one hour.
redis-cli EXPIRE "$key" 3600 > /dev/null
