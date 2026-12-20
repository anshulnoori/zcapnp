#!/usr/bin/env bash
# Runs the calculator sample's client against its server, in every pairing
# of the Zig port and the C++ reference, over loopback TCP.
#
#   test/interop/run.sh CPP_BIN_DIR
#
# CPP_BIN_DIR holds calculator-server and calculator-client built from
# capnproto's c++/samples (the flake's calculator-cpp package). Needs zig
# 0.17.1 and capnp on PATH.
set -euo pipefail
cd "$(dirname "$0")/../.."
cpp=$1
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

inc=$(dirname "$(dirname "$(command -v capnp)")")/include
zig build-exe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/capnpc-zig"
capnp compile -I"$inc" --src-prefix=test/interop -o"$tmp/capnpc-zig:$tmp" \
  test/interop/calculator.capnp
zig build-exe -OReleaseSafe --dep capnp --dep calculator -Mroot=test/interop/calculator.zig \
  --dep capnp -Mcalculator="$tmp/calculator.capnp.zig" -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/calculator"

# pair NAME SERVER CLIENT: starts SERVER on a free port, then runs CLIENT
# against it. The C++ client prints PASS five times, as does the Zig one.
pair() {
  local name=$1 server=$2 client=$3 log=$tmp/server.log pid port
  $server 127.0.0.1:0 >"$log" 2>&1 &
  pid=$!
  for _ in $(seq 1 100); do
    grep -q 'Listening on port' "$log" && break
    sleep 0.1
  done
  port=$(sed -n 's/^Listening on port \([0-9]*\).*/\1/p' "$log")
  if [ -z "$port" ]; then
    cat "$log"
    kill "$pid"
    return 1
  fi
  if ! timeout 60 $client "127.0.0.1:$port" >"$tmp/client.log" 2>&1 ||
    [ "$(grep -c PASS "$tmp/client.log")" -ne 5 ]; then
    echo "FAIL $name"
    cat "$tmp/client.log" "$log"
    kill "$pid"
    return 1
  fi
  kill "$pid"
  wait "$pid" 2>/dev/null || true
  echo "ok   $name"
}

z="$tmp/calculator"
pair "c++ client, c++ server" "$cpp/calculator-server" "$cpp/calculator-client"
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "zig client ($d), c++ server" "$cpp/calculator-server" "$z client $driver"
  pair "c++ client, zig server ($d)" "$z server $driver" "$cpp/calculator-client"
  pair "zig client ($d), zig server ($d)" "$z server $driver" "$z client $driver"
done
echo "interop passed"
