#!/usr/bin/env bash
# Compare redis-lab with Redis using redis-benchmark, and print a Markdown table.
#
# Both servers run on this machine with the same saving setting:
#   memory: no saving at all
#   aof:    append-only file, synced to disk once a second (Redis: appendfsync everysec)
# Each test runs RUNS times; the table shows the median.
#
# Usage: scripts/bench.sh            (needs redis-server and redis-benchmark on PATH)
#        N=500000 RUNS=5 scripts/bench.sh
set -euo pipefail

N=${N:-200000}            # requests per run
CLIENTS=${CLIENTS:-50}    # connections open at once
RUNS=${RUNS:-3}
LAB_PORT=6400
REDIS_PORT=6401

cd "$(dirname "$0")/.."
cargo build --release --quiet
LAB=./target/release/redis-lab
WORK=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; redis-cli -p $REDIS_PORT shutdown nosave >/dev/null 2>&1 || true; rm -rf "$WORK"' EXIT

start_servers() { # $1 = memory | aof
    if [ "$1" = aof ]; then
        $LAB --port $LAB_PORT --aof "$WORK/lab.aof" >/dev/null &
        redis-server --port $REDIS_PORT --dir "$WORK" --save '' --appendonly yes --appendfsync everysec --daemonize yes >/dev/null
    else
        $LAB --port $LAB_PORT --no-aof >/dev/null &
        redis-server --port $REDIS_PORT --dir "$WORK" --save '' --appendonly no --daemonize yes >/dev/null
    fi
    sleep 0.5
}

stop_servers() {
    kill $(jobs -p) 2>/dev/null || true
    wait 2>/dev/null || true
    redis-cli -p $REDIS_PORT shutdown nosave >/dev/null 2>&1 || true
    rm -rf "${WORK:?}"/*
    sleep 0.5
}

median() { sort -n | awk '{ v[NR] = $1 } END { print v[int((NR + 1) / 2)] }'; }

# One line per run and test: mode,pipeline,server,test,requests_per_second,p50_ms
RAW="${TMPDIR:-/tmp}/redis-lab-bench-$$.csv" # kept after the run
: > "$RAW"
for mode in memory aof; do
    start_servers $mode
    for pipeline in 1 16; do
        for server in redis-lab:$LAB_PORT redis:$REDIS_PORT; do
            name=${server%%:*}; port=${server##*:}
            for _ in $(seq "$RUNS"); do
                # CSV columns: "test","rps","avg_latency_ms","min_latency_ms","p50_latency_ms",...
                redis-benchmark -p "$port" -t ping,set,get,incr -n "$N" -c "$CLIENTS" -P "$pipeline" --csv 2>/dev/null \
                    | tr -d '"' | awk -F, -v m=$mode -v p=$pipeline -v s=$name \
                        'NR > 1 && $1 != "PING_INLINE" { print m "," p "," s "," $1 "," $2 "," $5 }' >> "$RAW"
            done
        done
    done
    stop_servers
done

echo "| Saving | Pipeline | Command | redis-lab (req/s) | Redis (req/s) | redis-lab / Redis | p50 redis-lab | p50 Redis |"
echo "|---|---|---|---:|---:|---:|---:|---:|"
for mode in memory aof; do
    for pipeline in 1 16; do
        for test in PING_MBULK SET GET INCR; do
            pick() { awk -F, -v m=$mode -v p=$pipeline -v s=$1 -v t=$test '$1==m && $2==p && $3==s && $4==t { print $'"$2"' }' "$RAW" | median; }
            lab_rps=$(pick redis-lab 5); redis_rps=$(pick redis 5)
            lab_p50=$(pick redis-lab 6); redis_p50=$(pick redis 6)
            label=$([ $mode = aof ] && echo "AOF, everysec" || echo "none")
            awk -v a="$lab_rps" -v b="$redis_rps" -v l="$label" -v p="$pipeline" -v t="${test/PING_MBULK/PING}" -v la="$lab_p50" -v lb="$redis_p50" \
                'BEGIN { printf "| %s | %s | %s | %\047d | %\047d | %.2f | %.3f ms | %.3f ms |\n", l, p, t, a, b, a / b, la, lb }'
        done
    done
done
echo
echo "Raw results: $RAW"
