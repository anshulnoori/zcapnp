#!/usr/bin/env bash
# Builds capnpc-zig, regenerates the test code, and runs every test.
# Needs zig 0.17.1 and capnp, the C++ reference tool, on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p zig-out/bin
plugin=$PWD/zig-out/bin/capnpc-zig
zig build-exe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig -femit-bin="$plugin"
inc=$(dirname "$(dirname "$(command -v capnp)")")/include

# The generator's own bindings must regenerate unchanged.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
(cd "$inc/capnp" && capnp compile -o"$plugin:$tmp" schema.capnp rpc.capnp)
cmp "$tmp/schema.capnp.zig" src/capnpc-zig/schema.capnp.zig
# The library's RPC bindings import it by path, since they are part of it.
sed 's|@import("capnp")|@import("../capnp.zig")|' "$tmp/rpc.capnp.zig" | cmp - src/rpc/rpc.capnp.zig

rm -rf test/gen && mkdir -p test/gen
capnp compile -I"$inc" --src-prefix=test/schemas -o"$plugin:test/gen" test/schemas/*.capnp
capnp compile -I"$inc" --src-prefix=test/conformance -o"$plugin:test/gen" test/conformance/test.capnp
capnp compile -I"$inc" --src-prefix="$inc" -o"$plugin:test/gen" "$inc/capnp/stream.capnp"
zig fmt --check src test

zig test --dep capnp -Mroot=test/main.zig -Mcapnp=src/capnp.zig
zig test --dep capnp -Mroot=test/conformance.zig -Mcapnp=src/capnp.zig
# The TLS client vendored from std, with its tests and zcapnp's.
zig test src/rpc/tls_client.zig
# A failing RPC test can hang instead of failing: bound it.
timeout 900 zig test --dep capnp --dep test_schema -Mroot=test/rpc.zig \
  --dep capnp -Mtest_schema=test/gen/test.capnp.zig -Mcapnp=src/capnp.zig
# Each of these must fail to build, with the error its first line names.
for f in test/compile_fail/*.zig; do
  expect=$(sed -n '1s|^//! expect: ||p' "$f")
  if zig build-obj -fno-emit-bin --dep capnp --dep test_schema --dep gaps -Mroot="$f" \
    --dep capnp -Mtest_schema=test/gen/test.capnp.zig --dep capnp -Mgaps=test/gen/gaps.capnp.zig \
    -Mcapnp=src/capnp.zig 2>"$tmp/cf"; then
    echo "$f built" >&2
    exit 1
  fi
  grep -qF "$expect" "$tmp/cf"
done

# A std.Io connection's reader and writer share std's TLS client, which a
# peer's KeyUpdate rewrites: ThreadSanitizer sees any race between them. It
# also runs the fuzz tests, whose messages drive the actor, the drivers and
# method tasks at once.
# Where zig cannot find the host's libc, as in Nix's sandbox, TSAN_FLAGS
# names a glibc target and its dynamic linker.
if [ "$(uname -s)" = Linux ]; then
  # shellcheck disable=SC2086
  timeout 600 zig test -fsanitize-thread ${TSAN_FLAGS:-} --test-filter "KeyUpdate" --test-filter "fuzz: " \
    --dep capnp --dep test_schema \
    -Mroot=test/rpc.zig --dep capnp -Mtest_schema=test/gen/test.capnp.zig -Mcapnp=src/capnp.zig
fi

# The C++ implementation must decode what this one wrote, one-word
# segments included, to the reference text.
for f in zig-out/conformance/*.bin; do
  capnp decode --short -I"$inc" test/conformance/test.capnp TestAllTypes <"$f" | cmp - test/conformance/testdata/short.txt
done

# The library and generated code build into a static musl binary with no C.
zig build-exe -target x86_64-linux-musl -OReleaseSafe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig -femit-bin="$tmp/capnpc-zig-musl"
file "$tmp/capnpc-zig-musl" | grep -q 'statically linked'
echo "all tests passed"
