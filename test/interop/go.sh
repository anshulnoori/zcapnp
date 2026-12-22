#!/usr/bin/env bash
# Runs the Go peers built on go-capnp (capnproto.org/go/capnp/v3) against
# the Zig ones, over loopback TCP, in each direction, with the Zig side on
# both of its drivers, and Go against Go as a control; then has each side
# read the TestAllTypes message the other wrote, framed and packed.
#
#   test/interop/go.sh GO_BIN_DIR
#
# GO_BIN_DIR holds calculator, testpeer, and serial built from
# test/interop/go (the flake's interop-go package). Needs zig 0.17.1 and
# capnp on PATH.
#
# A pairing that go-capnp v3.1.0-alpha.2 cannot run is skipped, with the
# reason, rather than run to fail.
set -euo pipefail
cd "$(dirname "$0")/../.."
go=$1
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
# serial.zig uses test/conformance.zig, which imports its neighbours and
# gen/test.capnp.zig by path, so it builds among copies of them.
mkdir -p "$tmp/serial/gen"
cp test/*.zig test/interop/serial.zig "$tmp/serial/"
cp -r "$tmp/test.capnp.zig" "$tmp/capnp" "$tmp/serial/gen/"
zig build-exe -OReleaseSafe --dep capnp -Mroot="$tmp/serial/serial.zig" -Mcapnp=src/capnp.zig \
  -femit-bin="$tmp/serial/serial"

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

# skip NAME REASON: a pairing go-capnp cannot run.
skip() {
  echo "skip $1: $2"
}

z="$tmp/calculator"
# go-capnp's (*Future).Client returns without unlocking the promise when a
# connection asks twice for the same pipelined capability of a call that
# has not returned (answer.go), which rpc/rpc.go does for each
# receiverAnswer descriptor. "Pipelining eval() calls" passes one answer's
# value to two evaluate calls, so a Go server deadlocks there.
skip "go client, go server" "go-capnp server deadlocks on two receiverAnswer caps of one pending answer"
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "go client, zig server ($d)" "$z server $driver" "$go/calculator client"
  skip "zig client ($d), go server" "go-capnp server deadlocks on two receiverAnswer caps of one pending answer"
done

# The test peer runs seven rpc-test.c++ scenarios.
p="$tmp/testpeer"
# A go-capnp client sends a Resolve each time it sends a promise
# (sendSenderPromise in rpc/export.go), and a go-capnp server aborts the
# connection on a Resolve for an import it has released (handleResolve in
# rpc/rpc.go), as it has after the first one. C++ and Zig ignore it.
skip "test peer: go client, go server" "go-capnp aborts on the duplicate Resolve go-capnp sends"
# A go-capnp server panics in (*AnswerQueue).Fulfill (answerqueue.go) when
# a call pipelined on a result's capability came before the method
# returned, and the method returns a null capability: "embargo null" does
# that. Whether the call comes in time depends on timing; the uring client
# makes it every time.
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "test peer: go client, zig server ($d)" "$p server $driver" "$go/testpeer client" 7
  skip "test peer: zig client ($d), go server" "go-capnp server panics on a call pipelined on a null result cap"
done

# go-capnp answers a call with sendResultsTo.yourself with Unimplemented
# and fails a Return of takeFromOtherQuestion (handleCall and parseReturn
# in rpc/rpc.go), and its server API has no tail call.
skip "tail peer: every pairing with go" "go-capnp has no tail calls"

# go-capnp's server.Call has no setPipeline: a method's pipeline exists only
# once it returns. So only the Go client runs.
skip "pipeline peer: go server" "go-capnp cannot set a pipeline before returning"
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "pipeline peer: go client, zig server ($d)" \
    "$p pipeline-server $driver" "$go/testpeer pipeline-client" 1
done

# Streaming under flow control, against a peer serving TestStreaming.
pair "stream peer: go client, go server" \
  "$go/testpeer stream-server" "$go/testpeer stream-client" 2
for driver in "" --uring; do
  d=${driver:-std.Io}
  d=${d#--}
  pair "stream peer: go client, zig server ($d)" \
    "$p stream-server $driver" "$go/testpeer stream-client" 2
  pair "stream peer: zig client ($d), go server" \
    "$go/testpeer stream-server" "$p stream-client $driver" 2
done

# TestAllTypes, written by one side and checked field by field by the other.
s="$tmp/serial/serial"
for writer in zig go; do
  w=$s
  [ "$writer" = go ] && w=$go/serial
  "$w" write "$tmp/$writer.bin"
  "$w" write-packed "$tmp/$writer.packed"
  for reader in zig go; do
    r=$s
    [ "$reader" = go ] && r=$go/serial
    "$r" read "$tmp/$writer.bin"
    "$r" read-packed "$tmp/$writer.packed"
    # Both canonical forms of both messages must be the same bytes.
    "$r" canonical "$tmp/$writer.bin" "$tmp/$writer-$reader.canonical"
    cmp "$tmp/zig-zig.canonical" "$tmp/$writer-$reader.canonical"
    echo "ok   serialization: $writer writes, $reader reads, framed and packed"
  done
done
# The framed bytes differ: go-capnp's NewVoidList allocates nothing, so the
# two voidList pointers point elsewhere (see go/serial/main.go). Zig's are
# the C++ reference's.
cmp "$tmp/zig.bin" test/conformance/testdata/binary
cmp "$tmp/zig.packed" test/conformance/testdata/packed
echo "ok   serialization: canonical forms are the same bytes"
echo "go interop passed"
