#!/usr/bin/env bash
# Benchmarks zcapnp's RPC against the C++ reference over loopback TCP and a
# Unix socket: round-trip latency, call rate with many calls in flight,
# large-payload throughput, and CPU time and syscalls per call.
#
#   nix develop .#bench -c test/bench/run.sh [REPEATS] [OUT_DIR]
#
# The bench shell puts zig, capnp, perf, strace, and bench-cpp (the C++ peer,
# built -O2) on PATH. The client runs pinned to BENCH_CLIENT_CPUS (default 2)
# and the server to BENCH_SERVER_CPUS (default 4) with taskset; give them CPUs
# on different physical cores, or the two compete for one. Each peer serves
# its own client, and with BENCH_CROSS=1 (the default) the C++ client calls
# each Zig server and each Zig client calls the C++ server; such a pair is
# named CLIENT/SERVER. The summary gives the median of REPEATS runs (default
# 5) with the minimum and maximum. Raise RLIMIT_MEMLOCK first (ulimit -l) for
# the io_uring driver to register its buffers; the summary says whether it
# did. BENCH_TIMEOUT caps each client run in seconds (default 300).
set -euo pipefail
cd "$(dirname "$0")/../.."
repeats=${1:-5}
out=${2:-$(mktemp -d)}
mkdir -p "$out"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# perf counts CPU time and taskset pins the peers in every run, so a run
# without them measures nothing. strace is optional; its step is skipped.
for tool in perf taskset; do
  command -v "$tool" >/dev/null || {
    echo "run.sh: $tool not found; the benchmark needs Linux with perf and taskset" >&2
    exit 1
  }
done

inc=$(dirname "$(dirname "$(command -v capnp)")")/include
zig build-exe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/capnpc-zig"
capnp compile -I"$inc" --src-prefix=test/bench -o"$tmp/capnpc-zig:$tmp" test/bench/bench.capnp
zig build-exe -OReleaseFast --dep capnp --dep bench -Mroot=test/bench/bench.zig \
  --dep capnp -Mbench="$tmp/bench.capnp.zig" -Mcapnp=src/capnp.zig -femit-bin="$tmp/bench-zig"

cpp=$(command -v bench-cpp)
zig=$tmp/bench-zig
client_pin="taskset -c ${BENCH_CLIENT_CPUS:-2}"
server_pin="taskset -c ${BENCH_SERVER_CPUS:-4}"

# The peers: name, then the command each side runs before its arguments.
peers=("c++|$cpp" "zig-std.Io|$zig" "zig-uring|$zig --uring")
# The pairs: client peer, then server peer.
pairs=()
for peer in "${peers[@]}"; do pairs+=("$peer|$peer"); done
if [ "${BENCH_CROSS:-1}" = 1 ]; then
  for peer in "${peers[@]:1}"; do pairs+=("${peers[0]}|$peer" "$peer|${peers[0]}"); done
fi
# The workloads: name, the client's arguments, and whether slots must be large.
workloads=(
  "latency|latency 20000|"
  "rate-64|rate 64 100000|"
  "rate-256|rate 256 100000|"
  "payload-64KiB|payload 65536 4 20000|--large"
  "payload-1MiB|payload 1048576 4 1500|--large"
)

# serve CMD ADDRESS: starts a server under perf stat, which counts its CPU
# time and context switches into $tmp/server.perf, and sets $server_pid to
# the server's process and $address.
serve() {
  local log=$tmp/server.log
  # shellcheck disable=SC2086
  $server_pin perf stat -x, -o "$tmp/server.perf" -e task-clock,context-switches -- \
    $1 "$2" >"$log" 2>&1 &
  perf_pid=$!
  for _ in $(seq 1 200); do
    grep -q Listening "$log" && break
    sleep 0.05
  done
  grep -q Listening "$log" || {
    cat "$log"
    return 1
  }
  server_pid=$(pgrep -P "$perf_pid")
  address=$2
  if [ "${2%:0}" != "$2" ]; then
    address="${2%:0}:$(sed -n 's/^Listening on port \([0-9]*\).*/\1/p' "$log")"
  fi
}

# Stops the server; perf stat then writes its counts.
stop() {
  kill "$server_pid" 2>/dev/null || true
  wait "$perf_pid" 2>/dev/null || true
}

# counts SIDE FILE: "SIDE_cpu_s=... SIDE_cs=..." from a perf stat -x, file.
counts() {
  awk -F, -v side="$1" '
    $3 == "task-clock" { cpu = $1 / 1000 }
    $3 == "context-switches" { cs = $1 }
    END { printf "%s_cpu_s=%s %s_cs=%s", side, cpu, side, cs }
  ' "$2"
}

results=$out/results.txt
: >"$results"
{
  echo "kernel $(uname -r)"
  echo "cpus $(nproc) ($(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2 | sed 's/^ //'))"
  echo "client_cpus ${BENCH_CLIENT_CPUS:-2} server_cpus ${BENCH_SERVER_CPUS:-4}"
  echo "memlock_kib $(ulimit -l)"
  echo "repeats $repeats"
} | tee "$out/machine.txt"

for transport in tcp unix; do
  for pair in "${pairs[@]}"; do
    IFS='|' read -r cname ccmd sname scmd <<<"$pair"
    name=$cname
    [ "$cname" = "$sname" ] || name=$cname/$sname
    for workload in "${workloads[@]}"; do
      IFS='|' read -r wname wargs wflag <<<"$workload"
      for run in $(seq 1 "$repeats"); do
        if [ "$transport" = tcp ]; then where=127.0.0.1:0; else where=unix:$tmp/sock; fi
        rm -f "$tmp/sock"
        serve "$scmd server $wflag" "$where"
        start_client=$(date +%s%N)
        # shellcheck disable=SC2086
        if ! timeout "${BENCH_TIMEOUT:-300}" $client_pin perf stat -x, -o "$tmp/client.perf" \
          -e task-clock,context-switches -- $ccmd client $wflag "$address" $wargs \
          >"$tmp/line.txt" 2>&1; then
          echo "FAIL $transport $name $wname run $run" >&2
          cat "$tmp/line.txt" >&2
          stop
          continue
        fi
        end_client=$(date +%s%N)
        line=$(cat "$tmp/line.txt")
        stop
        wall=$(echo "($end_client - $start_client) / 1000000000" | bc -l)
        echo "$transport $name $wname run=$run $(echo "$line" | tr '\n' ' ')" \
          "$(counts client "$tmp/client.perf") $(counts server "$tmp/server.perf")" \
          "wall_s=$wall" | tee -a "$results"
      done
    done
  done
done

# Syscalls per call: one shorter run of each peer with strace counting both
# sides, for one call in flight and for 64.
if command -v strace >/dev/null; then
  for transport in tcp unix; do
    for peer in "${peers[@]}"; do
      name=${peer%%|*}
      cmd=${peer#*|}
      for workload in "latency|latency 5000|5000" "rate-64|rate 64 20000|20000"; do
        IFS='|' read -r wname wargs calls <<<"$workload"
        if [ "$transport" = tcp ]; then where=127.0.0.1:0; else where=unix:$tmp/sock; fi
        rm -f "$tmp/sock"
        serve "strace -f -c -o $tmp/server.strace $cmd server" "$where"
        # shellcheck disable=SC2086
        $client_pin strace -f -c -o "$tmp/client.strace" $cmd client "$address" $wargs >/dev/null
        # strace writes its counts once the server it traces ends.
        kill "$(pgrep -P "$server_pid")" 2>/dev/null || true
        wait "$perf_pid" 2>/dev/null || true
        for side in client server; do
          total=$(awk '$NF == "total" {print $4}' "$tmp/$side.strace")
          # The warm-up adds 1000 calls.
          echo "syscalls $transport $name $wname $side calls=$((calls + 1000)) syscalls=$total" |
            tee -a "$results"
        done
      done
    done
  done
fi

test/bench/summarize.sh "$results" | tee "$out/summary.md"
echo "results in $out"
