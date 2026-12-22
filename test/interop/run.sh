#!/usr/bin/env bash
# Runs the calculator sample's client against its server, and the test peer
# built on test-util.c++ against its Zig counterpart, in every pairing of
# Zig and the C++ reference, over loopback TCP.
#
#   test/interop/run.sh CALCULATOR_BIN_DIR TESTPEER_BIN_DIR
#
# CALCULATOR_BIN_DIR holds calculator-server and calculator-client built from
# capnproto's c++/samples (the flake's calculator-cpp package), and
# TESTPEER_BIN_DIR holds testpeer (the flake's testpeer-cpp package). Needs
# zig 0.17.1 and capnp on PATH.
set -euo pipefail
cd "$(dirname "$0")/../.."
cpp=$1
peer=$2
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
capnp compile -I"$inc" --src-prefix=test/conformance -o"$tmp/capnpc-zig:$tmp" \
  test/conformance/test.capnp
capnp compile -I"$inc" --src-prefix="$inc" -o"$tmp/capnpc-zig:$tmp" "$inc/capnp/stream.capnp"
zig build-exe -OReleaseSafe --dep capnp --dep test_schema -Mroot=test/interop/testpeer.zig \
  --dep capnp -Mtest_schema="$tmp/test.capnp.zig" -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/testpeer"

# pair NAME SERVER CLIENT [PASSES]: starts SERVER on a free port, then runs
# CLIENT against it, which must print PASS PASSES times (default 5, as the
# calculator clients do).
pair() {
  local name=$1 server=$2 client=$3 passes=${4:-5} log=$tmp/server.log pid port
  # Empty the log first: the background server opens it after this shell
  # goes on, so the wait below could read the last server's port.
  : >"$log"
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
  # CLIENT is a command and its arguments, so it splits on purpose.
  # shellcheck disable=SC2086
  if ! timeout 60 $client "127.0.0.1:$port" >"$tmp/client.log" 2>&1 ||
    [ "$(grep -c PASS "$tmp/client.log")" -ne "$passes" ]; then
    echo "FAIL $name"
    cat "$tmp/client.log" "$log"
    kill "$pid"
    return 1
  fi
  # The server must still run: one that crashed once its client left
  # exits with its own status, not SIGTERM's 143. The pause lets it handle
  # the hang-up first; a server that died is reaped by the wait.
  sleep 0.5
  kill "$pid" 2>/dev/null || true
  local status=0
  wait "$pid" 2>/dev/null || status=$?
  if [ "$status" -ne 143 ]; then
    echo "FAIL $name: server exited with $status"
    cat "$log"
    return 1
  fi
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

# The test peer runs seven rpc-test.c++ scenarios.
p="$tmp/testpeer"
pair "test peer: c++ client, c++ server" "$peer/testpeer server" "$peer/testpeer client" 7
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "test peer: zig client ($d), c++ server" "$peer/testpeer server" "$p client $driver" 7
  pair "test peer: c++ client, zig server ($d)" "$p server $driver" "$peer/testpeer client" 7
  pair "test peer: zig client ($d), zig server ($d)" "$p server $driver" "$p client $driver" 7
done

# Two tail-call scenarios, against a peer serving TestTailCallerImpl.
pair "tail peer: c++ client, c++ server" "$peer/testpeer tail-server" "$peer/testpeer tail-client" 2
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "tail peer: zig client ($d), c++ server" \
    "$peer/testpeer tail-server" "$p tail-client $driver" 2
  pair "tail peer: c++ client, zig server ($d)" \
    "$p tail-server $driver" "$peer/testpeer tail-client" 2
  pair "tail peer: zig client ($d), zig server ($d)" \
    "$p tail-server $driver" "$p tail-client $driver" 2
done

# context.setPipeline, against a peer serving TestPipelineImpl.
pair "pipeline peer: c++ client, c++ server" \
  "$peer/testpeer pipeline-server" "$peer/testpeer pipeline-client" 1
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "pipeline peer: zig client ($d), c++ server" \
    "$peer/testpeer pipeline-server" "$p pipeline-client $driver" 1
  pair "pipeline peer: c++ client, zig server ($d)" \
    "$p pipeline-server $driver" "$peer/testpeer pipeline-client" 1
  pair "pipeline peer: zig client ($d), zig server ($d)" \
    "$p pipeline-server $driver" "$p pipeline-client $driver" 1
done

# Streaming under flow control, against a peer serving TestStreaming.
pair "stream peer: c++ client, c++ server" \
  "$peer/testpeer stream-server" "$peer/testpeer stream-client" 2
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "stream peer: zig client ($d), c++ server" \
    "$peer/testpeer stream-server" "$p stream-client $driver" 2
  pair "stream peer: c++ client, zig server ($d)" \
    "$p stream-server $driver" "$peer/testpeer stream-client" 2
  pair "stream peer: zig client ($d), zig server ($d)" \
    "$p stream-server $driver" "$p stream-client $driver" 2
done

# WebSocket and TLS, as capnp/compat/websocket-rpc.h and kj/compat/tls.h
# carry RPC, on both drivers. The Zig side has no TLS server: Zig's std
# library has only a TLS client.
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost \
  -keyout "$tmp/key.pem" -out "$tmp/cert.pem" 2>/dev/null
export TESTPEER_TLS_CERT=$tmp/cert.pem TESTPEER_TLS_KEY=$tmp/key.pem TESTPEER_TLS_CA=$tmp/cert.pem
for transport in ws tls wss; do
  export TESTPEER_TRANSPORT=$transport
  for kind in "" stream-; do
    name="${kind:+${kind%-} }peer over $transport"
    passes=7
    [ -n "$kind" ] && passes=2
    pair "$name: c++ client, c++ server" \
      "$peer/testpeer ${kind}server" "$peer/testpeer ${kind}client" $passes
    for driver in "" --uring; do
      d=${driver:-std.Io}
      d=${d#--}
      pair "$name: zig client ($d), c++ server" \
        "$peer/testpeer ${kind}server" "$p ${kind}client $driver" $passes
      if [ "$transport" = ws ]; then
        pair "$name: c++ client, zig server ($d)" \
          "$p ${kind}server $driver" "$peer/testpeer ${kind}client" $passes
        pair "$name: zig client ($d), zig server ($d)" \
          "$p ${kind}server $driver" "$p ${kind}client $driver" $passes
      fi
    done
  done
done
unset TESTPEER_TRANSPORT
echo "interop passed"
