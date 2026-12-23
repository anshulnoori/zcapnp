#!/usr/bin/env bash
# Soak test of the RPC drivers: a client keeps SESSIONS connections busy with
# steady, pipelined, and streaming calls, and churns one more connection a
# second, against a server on the same driver and transport (see soak.zig).
#
#   nix develop .#bench -c test/bench/soak/run.sh [SECONDS] [SESSIONS] [OUT_DIR]
#
# The defaults, 60 s and 8 sessions per run, are a check to run before a
# release; `run.sh 14400 64` is a long soak. It runs every driver in DRIVERS
# (default "uring io") over every transport in TRANSPORTS (default "plain
# ws"), one after another, with the client pinned to SOAK_CLIENT_CPUS
# (default 2) and the server to SOAK_SERVER_CPUS (default 4). Raise
# RLIMIT_MEMLOCK first (ulimit -l) for io_uring to register its buffers.
#
# A run fails when a call fails, a task gives up, either side exits early, or
# after the warmup (a quarter of the run, at most 10 minutes) either side's
# RSS grows by more than 4 MiB plus 2%, or its open fds by more than 2. The
# exit status is 1 when any run failed. Logs stay in OUT_DIR.
set -euo pipefail
cd "$(dirname "$0")/../../.."
secs=${1:-60}
sessions=${2:-8}
out=${3:-$(mktemp -d)}
mkdir -p "$out"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

inc=$(dirname "$(dirname "$(command -v capnp)")")/include
zig build-exe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/capnpc-zig"
capnp compile -I"$inc" --src-prefix=test/bench/soak -o"$tmp/capnpc-zig:$tmp" test/bench/soak/soak.capnp
capnp compile -I"$inc" --src-prefix="$inc" -o"$tmp/capnpc-zig:$tmp" "$inc/capnp/stream.capnp"
zig build-exe -OReleaseFast --dep capnp --dep soak -Mroot=test/bench/soak/soak.zig \
  --dep capnp -Msoak="$tmp/soak.capnp.zig" -Mcapnp=src/capnp.zig -femit-bin="$tmp/soak"

# Up to 100 lines a run, every 5 to 30 s.
interval=$((secs / 100))
((interval < 5)) && interval=5
((interval > 30)) && interval=30
warmup=$((secs / 4))
((warmup > 600)) && warmup=600
echo "kernel $(uname -r) memlock $(ulimit -l) seconds $secs sessions $sessions out $out"

# judge LOG SIDE: checks one side's lines past the warmup, prints a summary,
# and fails on growth, failed calls, or tasks that gave up.
judge() {
  awk -v side="$2" -v warmup="$warmup" '
    $1 == side && $2 ~ /^t=/ {
      delete f
      for (i = 2; i <= NF; i++) { split($i, kv, "="); f[kv[1]] = kv[2] }
      for (k in f) if (k ~ /_failed$/) failed += f[k]
      if (f["t"] < warmup) next
      n++
      if (n == 1) { rss0 = f["rss_kib"]; fds0 = f["fds"] }
      rss = f["rss_kib"]; fds = f["fds"]
      if (fds > fdsmax) fdsmax = fds
      p99[n] = f["steady_p99_us"]
      dead = f["steady_dead"] + f["pipe_dead"] + f["stream_dead"] + f["churn_dead"]
    }
    END {
      if (n < 2) { printf "  %s: too few lines past the warmup\n", side; exit 1 }
      bad = 0
      grow = rss - rss0
      printf "  %s: rss_kib %d -> %d, fds %d -> %d (max %d)", side, rss0, rss, fds0, fds, fdsmax
      if (side == "client") {
        q = int(n / 4); if (q < 1) q = 1
        for (i = 1; i <= q; i++) { a += p99[i]; b += p99[n - q + i] }
        printf ", failed %d, dead %d, steady p99 %.1f -> %.1f ms", failed, dead, a / q / 1000, b / q / 1000
        if (failed > 0 || dead > 0) bad = 1
      }
      if (grow > 4096 + rss0 * 0.02) { printf ", RSS GREW %d KiB", grow; bad = 1 }
      if (fds - fds0 > 2) { printf ", FDS GREW %d", fds - fds0; bad = 1 }
      print ""
      exit bad
    }
  ' "$1"
}

status=0
for driver in ${DRIVERS:-uring io}; do
  for transport in ${TRANSPORTS:-plain ws}; do
    name=$driver-$transport
    flags=""
    [ "$driver" = uring ] && flags="--uring"
    [ "$transport" = ws ] && flags="$flags --ws"
    # shellcheck disable=SC2086
    taskset -c "${SOAK_SERVER_CPUS:-4}" "$tmp/soak" server $flags 127.0.0.1:0 "$sessions" "$interval" \
      >"$out/$name.server.out" 2>"$out/$name.server.log" &
    server=$!
    for _ in $(seq 1 200); do
      grep -q Listening "$out/$name.server.out" && break
      sleep 0.05
    done
    port=$(sed -n 's/^Listening on port \([0-9]*\).*/\1/p' "$out/$name.server.out")
    ok=1
    # shellcheck disable=SC2086
    timeout $((secs + 120)) taskset -c "${SOAK_CLIENT_CPUS:-2}" "$tmp/soak" client $flags \
      "127.0.0.1:$port" "$sessions" "$secs" "$interval" >"$out/$name.client.log" 2>&1 || ok=0
    kill -0 "$server" 2>/dev/null || ok=0
    kill "$server" 2>/dev/null || true
    wait "$server" 2>/dev/null || true
    grep -q 'SOAK DONE' "$out/$name.client.log" || ok=0
    echo "$name: $(head -n 1 "$out/$name.client.log")"
    ((ok)) || echo "  a side exited early or the client did not finish"
    judge "$out/$name.client.log" client || ok=0
    judge "$out/$name.server.log" server || ok=0
    if ((ok)); then
      echo "  pass"
    else
      echo "  FAIL"
      status=1
    fi
  done
done
exit $status
