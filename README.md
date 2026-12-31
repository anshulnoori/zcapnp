# zcapnp

Cap'n Proto serialization and RPC for Zig 0.17.1, in pure Zig with no C
dependencies.

It has zero-copy readers, builders that allocate from your allocator, standard
stream framing over `std.Io`, read limits for untrusted input, and
`capnpc-zig`, a `capnp compile` plugin that writes plain `.zig` files. It
reads and writes the C++ reference implementation's test message byte for
byte.

It speaks Cap'n Proto RPC at Level 1, two-party, with promise pipelining,
and interoperates with the C++ implementation in both directions.

Not yet: RPC Levels 2 to 4 (persistence, three-party handoff, equality), the
dynamic (reflection) API, JSON.

## Using it without build.zig

The library is one module whose root is `src/capnp.zig`. Generated files
import it as `capnp`:

```sh
zig build-exe --dep capnp --dep schema -Mmain=src/main.zig \
  -Mcapnp=zcapnp/src/capnp.zig \
  --dep capnp -Mschema=gen/ani.capnp.zig
```

When generated files import each other, put them in one module: give that
module a root file next to them that imports each one. A `.zig` file can
belong to only one module.

With `build.zig`, depend on this package and use its `capnp` module and
`capnpc-zig` artifact.

## Generating code

Build the plugin, then run the reference schema compiler with it:

```sh
zig build-exe -OReleaseSafe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig
capnp compile -I"$CAPNP_INCLUDE" --src-prefix=schemas -o./capnpc-zig:gen schemas/ani.capnp
```

This writes `gen/ani.capnp.zig`. `capnpc-zig` reads the request on stdin and
writes into its working directory, which `capnp compile` sets to the
directory after the colon.

## The generated API

For `struct Change` the plugin writes `Change.Reader`, `Change.Builder`, and
`Change.Which` for its union. Every name the schema writes in camelCase
becomes snake_case: field `fooBar` reads with `get_foo_bar()`, enumerant
`fooBar` is `.foo_bar`, and constant `fooBar` is `foo_bar`. Scalars read with
`get_x()`; pointers read with `get_x()` returning an error union, and
`has_x()`. Builders add `set_x`, `init_x`, and for structs and lists
`set_x(reader)`, which deep-copies. Groups are `get_x()` and `init_x()`.
Enums are non-exhaustive `enum(u16)`, so values from a newer schema read as
their number.

```zig
const capnp = @import("capnp");
const ani = @import("schema");

// Write. The builder's state is on the heap, so it may move; a buffer
// given to `init_buffer` must outlive it.
var mb = try capnp.MessageBuilder.init(allocator);
defer mb.deinit();
const req = try mb.init_root(ani.Request);
req.set_id(1);
try req.set_hello("ani-tui 0.4");
try capnp.write_message(writer, &mb); // then writer.flush()

// Read
var msg = try capnp.read_message(allocator, reader, .{});
defer msg.deinit();
const r = try msg.get_root(ani.Request);
switch (r.which()) {
    .hello => std.debug.print("{s}\n", .{try r.get_hello()}),
    .change => handle(try r.get_change()),
    else => {}, // includes members added by newer versions
}
```

`read_message` takes any `*std.Io.Reader` and reads one framed message, however
the stream delivers it. `write_packed_message` and `read_packed_message` do the
same in the packed encoding, which drops zero bytes. For non-blocking sockets, `frame_size` says how many
bytes a message needs, and `parse_frame` reads one in place from a buffer.

`canonicalize` encodes a value in canonical form, the one encoding equal
values share, for hashing or signing; `MessageReader.is_canonical` checks
that a message is already in it. `total_size` gives the words a value takes.

## RPC

For `interface Calculator` the plugin writes `Calculator.Client`, with a
method per call that starts a request, and `Calculator.Methods`, which a
server implements. `rpc.Server.of(Calculator, &impl)` builds the dispatch at
compile time from `impl`'s methods, named as each interface's client names
them; a missing method is a compile error unless `impl` declares
`pub const partial = true`. Methods, and a `release` hook, must be `pub`:
`Server.of` does not see the others. The RPC API is `capnp.rpc`.
Capability fields read and write as clients: a getter lends the message's
reference, and a setter takes one of its own, so the caller still releases
the client it set. `rpc.local(Interface, vat, io, impl)` makes a client for
a server in this program, as `vat.local_client(io, server)` does untyped.
Every results struct has a `Pipeline` for calls on capabilities it will
hold; as in C++, it has none for union members. A call that fails ends
`wait` with `error.Failed`, and `promise.failure().?.reason()` gives the
peer's reason.
A method sets its own with `return call.fail(.init(.failed, "no such key"))`.

```zig
var request = try calculator.evaluate(io);
defer request.deinit(io); // Does nothing once the request is sent.
(try (try request.params()).init_expression()).set_literal(123);
var promise = try request.send(io);
defer promise.deinit(io);
// Pipelined: read() goes out before evaluate() returns.
const value = try promise.pipeline().get_value(io);
defer value.raw.release(io);
var read_request = try value.read(io);
defer read_request.deinit(io);
var read = try read_request.send(io);
defer read.deinit(io);
const response = try read.wait(io);
const result = (try response.results()).get_value();
```

A vat's life, on the std.Io driver: start its actor, attach connections,
then end every task that uses it before `deinit`. A client lets go of its
capabilities first, and a server ends every `Deferred` it handed out.

```zig
const rpc = capnp.rpc;

const Impl = struct {
    pub fn evaluate(_: *Impl, call: rpc.Call(Calculator.Methods.evaluate)) rpc.Error!void {
        const params = try call.params();
        const results = try call.results();
        _ = .{ params, results }; // Read the one, write the other.
    }
};
var impl: Impl = .{};

var vat: rpc.Vat = undefined;
try vat.init(gpa, io, .{ .bootstrap = rpc.Server.of(Calculator, &impl) });
var actors: Io.Group = .init;
var connections: Io.Group = .init;
try actors.concurrent(io, rpc.IoDriver.run, .{&vat});

// A server attaches each connection it accepts.
const stream = try listener.accept(io);
_ = rpc.IoDriver.attach(&vat, io, &connections, stream) catch stream.close(io);

// A client attaches its connection and bootstraps the peer's capability.
const conn = try address.connect(io, .{ .mode = .stream });
const session = try rpc.IoDriver.attach(&vat, io, &connections, conn);
const calculator: Calculator.Client = .{ .raw = try vat.bootstrap(io, session) };
// ... calls ...
calculator.raw.release(io);

// The end: fail what is in flight, end every connection, then the actor.
rpc.IoDriver.shutdown(&vat, io);
connections.cancel(io);
actors.cancel(io);
vat.deinit();
```

On io_uring the driver owns the loop, whose `run` returns its ring's
errors:

```zig
var driver: rpc.UringDriver = undefined;
try driver.init(&vat, gpa);
var loop = try io.concurrent(rpc.UringDriver.run, .{&driver});
_ = try driver.attach(io, stream);
// ... calls ...
driver.shutdown(io);
try loop.await(io);
driver.deinit();
vat.deinit();
```

A `Vat` holds every table, message buffer, and client, allocated once at
`init` with the sizes in `rpc.Options`. One actor runs it, so its tables need
no locks; any task can hold clients, send requests, and wait on promises.
Server methods run on the actor and must not wait: one that needs another
call's result calls `defer_return()` and finishes from a task. Every handle
it returns must end with `finish`, `fail` or `tail_call`, even after the
method failed or the vat shut down: it holds the params until then, and
`Vat.deinit` keeps the vat's memory while a handle is open. A wait inside
a method panics, and methods run with cancelation blocked, so canceling the
actor takes effect once the method returns. A method may send calls, but
only the actor frees message slots and promises, so a send there fails with
`error.Overloaded` once none is free instead of waiting.
`send`, `send_stream` and `tail_call` take a `*Request` and spend it, so
`defer request.deinit(io)` right after building one is always safe: it does
nothing once the request was spent, and discards it if `send` failed, which
leaves it with the caller. A second send is a bug that safe builds catch.
Cancellation is cooperative: `Call.is_canceled()` says the caller is gone.
A method can end with a tail call, whose results its caller gets:
`call.tail_request(target, M)` builds it and `call.tail_call(&request)` hands
it over, or `Deferred.tail_call` from a task. A tail call back to the peer
that called goes out with `sendResultsTo.yourself`, so the results never
make the round trip.
A deferred call can also set a pipeline, as C++'s `setPipeline` does:
`call.pipeline()` builds results holding only capabilities, and
`call.set_pipeline()` sends calls pipelined on the call there before it
returns (`Deferred.pipeline` and `Deferred.set_pipeline` from a task).
A `-> stream` method's request has `send_stream(io)`, which returns once
the capability's window has room: the stream calls in flight through it
fit 64 KiB and half of `calls_max`, as C++'s flow control decides. A local
server runs one stream call at a time, and later calls to it wait behind
it. When a stream call fails, later stream calls through the capability
fail too, and a local server fails every later call. `send_stream` takes
its request even when it fails. From a server method, it returns once the
call is queued, without waiting for the window, which would wait for the
method itself; a proxy that forwards a stream should use a tail call.
`rpc.new_promise(C, vat)` makes a promise capability and its resolver,
which takes only a `C`.
Calls to the promise, local or from a peer it was passed to, wait until
`resolve` or `reject` runs, then go to the resolution in order.
`Client.local_server(io)` unwraps a client to the server in this program
it leads to, once it resolves, as C++'s `CapabilityServerSet` does. Its
waits take no message buffer, and at most `(sessions_max + 1) * calls_max`
wait at once.

Two drivers run a vat. `rpc.IoDriver` works on any `std.Io` that supports
`concurrent` and runs each task on its own thread, as `std.Io.Threaded`
does: a server method is known by a thread-local. On Linux, `rpc.UringDriver` runs the actor and every
connection on one io_uring: reads land in message buffers and are parsed in
place, and writes go out in batches. The std.Io driver's threads cost about
0.5 MiB of resident memory per session in stacks, 6.7 GB at 10,000 sessions
against 1.6 GB in all on io_uring, so a server with that many sessions
should run on io_uring.

`UringDriver` needs Linux 5.10 or newer and runs fastest on 6.1 or newer.
`init` fails with `error.IoUringUnsupported` on an older kernel, and with
`error.IoUringDenied` when the kernel refuses io_uring to the process: by
default Docker 25 and later and containerd 2.0 refuse it with their
seccomp profiles, and `sysctl kernel.io_uring_disabled` refuses it to some
or every process. To allow it, run the container with a seccomp profile
that permits `io_uring_setup`, `io_uring_enter` and `io_uring_register`
(in Kubernetes, a `Localhost` profile; `RuntimeDefault` refuses them) and
set `kernel.io_uring_disabled=0` on the host. Nothing falls back on its
own: to run without io_uring, run the vat with `rpc.IoDriver` instead,
which needs only a `std.Io` and serves the same peers, at about half the
call rate. `run` ends only once `shutdown` is posted and every connection
closed; canceling its task does not end it.

Message buffers come from one pool of `slots_max` slots of `message_bytes_max`
bytes each, and 16 more for an `unimplemented` echo, which all sessions share.
Left null, it is the most the sessions can hold at once,
`sessions_max * (7 * calls_max + 2) + calls_max` slots, which never runs short
but grows with `sessions_max`; the least allowed is
`sessions_max + 2 * calls_max` (`Vat.slots_min`); `Vat.options_error(options)`
names the first rule options break, as `init` would, before it runs. About
`sessions_max * (2 * calls_max + 2)` slots serve that many peers with
`calls_max` calls each in flight, deferred ones included, since a deferred
call holds its params' slot and its results'. With `slots_max` set, the
`std.Io` driver reads fewer frames ahead the more sessions are open, down to
2, so its frames do not take the slots results need; at 2 each busy peer runs
about a third slower. Each session keeps one slot to read with, so only its
own frames hold its peer back. Past the rest, a call that would take the last
free slot, or whose results find none, is answered `overloaded`, and readers
wait: a call holds the slot it was read into until it returns, so deferred
calls could otherwise hold every slot their results need. A peer that
half-closes or hangs up while its reader waits for a slot is aborted, since
other peers may hold the slots for good: it gets no reply to what it sent and
the vat did not read. `slots_min` is a floor that keeps sessions from stalling
each other, not a size to run at: at the floor, `2 * calls_max` peers that
each keep one answer waiting for its `Finish` hold every shared slot, and
every other caller gets `overloaded`; and deferred calls get `overloaded` once
their params hold all but one shared slot, which at the floor is fewer than
`2 * calls_max` calls. Give a server headroom: with
`2 * sessions_max + 2 * calls_max` slots at 10,000 sessions, a peer that never
read or never sent `Finish` cost io_uring nothing measurable and std.Io 11 to
19% of its call rate. On Linux the pool is mapped with `MAP_NORESERVE`, so
only the pages messages touch become resident, but it reserves
`slots_max * (message_bytes_max + 16)` bytes of address space: 9.8 GiB at the
least `slots_max` for 10,000 sessions, `calls_max` 32, and 1 MiB messages. A
host with strict overcommit (`vm.overcommit_memory=2`) counts all of it, and
`init` fails with `error.OutOfMemory` when the mapping is refused. If hosts
refuse it, the plan is slots the size of a segment, with a few full-size ones
for large messages, which needs about 1/28 of that address space.

`vat.metrics(io)` returns counters and gauges for an exporter, read through
a barrier on the actor: sessions accepted and refused, aborts by side and
kind, calls answered `overloaded`, and the slots, sessions, questions,
answers, and queued bytes in use, in all and for the busiest session.
`vat.session_usage(io, session)` gives one session's bytes and messages in
and out, and what waits to be written.
`Options.on_session` is told on the actor when a session opens, aborts, and
closes. On `std.Io` a session opens before its transport's handshake, so a
failed one opens, aborts and closes too; on io_uring it opens once the
handshake succeeds. Each event carries the `Transport.context`
the session was attached with, as the `open` may come before `attach_over`
returns the session. It may call what a server method may, and must not
wait for the vat.
Per call, this costs two byte counts.

`attach_over`, on either driver, runs a connection over the transports the
C++ reference offers besides TCP. With `.websocket`, each message travels as
one binary WebSocket message, as capnp's `WebSocketMessageStream` sends it,
in either role. With `.tls`, the connection runs over TLS 1.2 or 1.3, as
kj's `TlsContext` wraps a stream, but only as the client: Zig's std library
has no TLS server, so terminate TLS in front of a Zig server. Both together
give WebSocket over TLS. On either driver, `attach_over` runs the
handshakes in the task that calls it and returns once they end, so what the
transport points to need stay valid only until then, and a failed handshake
returns `error.Disconnected` (or `error.Canceled`, if the task was canceled)
and leaves the stream to the caller. A server therefore attaches each
accepted connection from a task of its own, or one slow client's handshake
holds back the accepts after it. The io_uring loop then decrypts and
unframes what it reads into message buffers.

```zig
_ = try rpc.IoDriver.attach_over(&vat, io, &group, stream, .{
    .tls = .{
        .host = .{ .explicit = "example.com" },
        .ca = .{ .bundle = .{ .gpa = gpa, .io = io, .lock = &lock, .bundle = &bundle } },
    },
    .websocket = .{ .client = .{ .host = "example.com", .path = "/rpc" } },
});
```

`test/interop` ports the C++ calculator sample, server and client, and a
test peer that serves and calls the C++ `test-util.c++` interfaces through
`rpc-test.c++` scenarios. `nix build .#checks.<system>.zcapnp-interop` runs
both against their C++ counterparts in every pairing, and the test peer over
WebSocket, TLS, and WebSocket over TLS too, on both drivers.

## Untrusted input

Readers check every pointer against its segment and fail with an error
instead of reading out of bounds. `ReaderOptions` sets two limits: the
traversal limit (default 64 MiB of reads, counting repeated reads of shared
objects) and the nesting limit (default 64). `read_message` refuses segment
tables over 511 segments or larger than the traversal limit before allocating.

An RPC peer is held to more: a frame over `message_bytes_max` (256 KiB) or
32 segments ends the connection before it is read, and everything it can
grow has a fixed bound: calls in flight each way (`calls_max`, 16),
capabilities each way (`caps_max`, 256), caps per message
(`caps_per_message_max`, 64), pipeline path length (8), and disembargoes
waiting to be reflected (`calls_max`, or more when other connections
leave theirs unused). The vat sizes its tables, message
slots, and queues from these and `sessions_max`. A message that breaks the
protocol gets `Abort`, as in C++.

A peer that sends more than `calls_max` calls at once is held back, not
refused: the call over the limit waits until one of the peer's calls
returns, and the vat reads nothing more from that peer meanwhile, as C++'s
`RpcSystem::setFlowLimit` stops reading. A call counts until its `Return`
is written, so a peer that reads slowly, or not at all, holds back its own
calls instead of every reply the vat has written for it; C++ counts it
until the `Return` is queued, and queues output without bound. A zcapnp
peer counts its calls until their `Return`s arrive, so it has no more in
flight than the vat allows, save for a `Return` written whose write the
driver has not reported yet, and two zcapnp peers never stall each other.
Returned answers stay until their `Finish`, for calls pipelined
on them. Each connection keeps `calls_max` answers, in flight or returned,
of its own, and takes more from a pool of `sessions_max * calls_max` (64
with the defaults) that all connections share, as a client that holds many
responses at once needs. A call past both is answered `overloaded`. One
peer takes at most `4 * calls_max` answers from the pool, and with
`slots_max` set, no more than half the shared message slots hold (at least
`calls_max` in all), so its answers and their messages hold no more than
its share of the message slots, and never another connection's own answers.

A peer's replies waiting to be written, with its calls in flight, may fill
its read slot and half the shared message slots. Past that the vat holds its
reader, which reads ahead only as many frames as there is room for, so a
peer that never reads keeps the other half free for every other session, and
the vat aborts it only if what it is owed grows on regardless.

As in C++, a peer can stall when every call in flight waits on it, on
callbacks whose `Return`s it sent after the held call. Shutting the vat
down ends a stall, and so does the peer going: the io_uring driver polls a
held connection for it, and the std.Io driver reads ahead to see it while
what the peer sent after the held call fits its 16 KiB read buffer. A
larger `calls_max` makes a stall unlikely.

A peer that half-closes, ending its side of the stream, is gone, as in
C++, whose `rpc.c++` takes the end of the stream as "Peer disconnected."
and tears the connection down at once. The vat handles every message the
peer sent first, including calls held back by the limit above, and writes
their replies if they are ready, then sends `Abort` (disconnected) and
cancels the rest. A call still running then, such as one a method
deferred, gets no `Return`: keep the stream open until the replies arrive.

A vat serves `sessions_max` connections at once (4 by default), and C++
has no such limit. A driver's `attach` waits for a free session, so a
server whose accept loop calls it stops accepting while that many peers
stay connected, even idle ones. `attach_or_refuse`, which takes a
transport as `attach_over` does, fails with `error.Overloaded` instead,
and the server closes the stream; a server
for untrusted peers should use it, and size `sessions_max` for them.

## Testing

`test/run.sh` needs `zig` and `capnp` on `PATH`. It regenerates the
generator's own bindings and checks they are unchanged, runs the tests, has
the C++ `capnp decode` read messages this library wrote, and builds a static
musl binary. `test/rpc.zig` ports tests from the C++ implementation's
`rpc-test.c++` and runs each on both drivers. `test/interop/run.sh` runs the
calculator and the test peer against the C++ ones, and `test/interop/go.sh`
runs the test peer against go-capnp's (`nix build
.#checks.<system>.zcapnp-interop-go` in the flake). `zig build fuzz
--fuzz` fuzzes the parsers of a peer's bytes: framed and packed messages
with canonicalization, and the WebSocket frame and handshake parsers.
Before a release, `nix develop .#bench -c test/bench/soak/run.sh` soaks
both drivers over TCP and WebSocket for a minute each and fails if memory
or open files grow; CI runs neither. `test/conformance`
holds capnproto v1.1.0's `test.capnp` and test
messages, under their MIT license, and `test/interop/calculator.capnp` is
the C++ sample's schema, under the same license.

## License

MIT, in `LICENSE`. The io_uring driver's submit retry,
`UringDriver.enter`, is adapted from TigerBeetle under the Apache License
2.0, whose text is in `LICENSES/Apache-2.0.txt`; the function's comment
names its source and what changed.
