# Contributing

Bug reports, fixes, and ports of missing C++ behavior are welcome. For a
large change, such as a new RPC level or a new transport, open an issue
first so the design can be agreed before the code.

## Setup

`nix develop` gives you Zig 0.17.1, the C++ `capnp` tool, and the Git
hooks. Without Nix, put Zig 0.17.1 and capnproto on `PATH`.

## Checks

1. `zig build test` runs every test, on both RPC drivers where they apply.
2. `nix flake check` adds the C++ and go-capnp interop pairings and the
   formatters. CI runs it on every pull request.
3. For RPC changes, `test/flaky.sh` runs the RPC tests many times to catch
   results that depend on timing.

A fix comes with a test that fails without it. Behavior should match the C++
reference implementation (capnproto v1.1.0); where it cannot, say why in
the code and the README.

## Style

1. The code follows TigerStyle: assertions on invariants, bounded queues and
   loops, no allocation after init on hot paths, and `snake_case` names.
   Read the module you change and match it.
2. Commit messages are conventional commits, such as
   `fix(rpc): end an io_uring session whose write fails`. A subject line is
   usually all a commit needs; add a sentence or two only for a reason the
   diff cannot show. The hooks check the format.
3. Branch names are `<type>/<description>`, such as `fix/uring-write-failure`.
