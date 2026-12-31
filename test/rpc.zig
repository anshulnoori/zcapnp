//! RPC tests: ports of the C++ reference implementation's tests, run over
//! real connections between two vats.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const testing = std.testing;
const Io = std.Io;
const capnp = @import("capnp");
const rpc = capnp.rpc;

/// Sends `request`, discarding it when the send fails.
fn send_now(request: anytype, io: Io) rpc.Error!rpc.Promise(@TypeOf(request).Method) {
    var r = request;
    errdefer r.deinit(io);
    return r.send(io);
}
const t = @import("test_schema");

const TestInterface = t.TestInterface;

/// What runs a vat in a test: the `std.Io` driver, or the io_uring one.
/// `websocket` and `uring_websocket` are those drivers with a `Pair`'s
/// connection over WebSocket, which tests of a `Pair` alone run on too;
/// the `tls` and `wss` ones, over TLS and WebSocket over TLS, through a
/// `TlsProxy` to a server that speaks the protocol and WebSocket in the
/// clear.
const Driver = enum { io, uring, websocket, uring_websocket, tls, uring_tls, wss, uring_wss };

/// Whether the io_uring driver runs a vat of `driver`.
fn on_uring(driver: Driver) bool {
    return switch (driver) {
        .io, .websocket, .tls, .wss => false,
        .uring, .uring_websocket, .uring_tls, .uring_wss => true,
    };
}

/// Every test runs once on each driver, with both vats on the same one.
const drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .io, .uring } else &.{.io};

/// A vat and the driver that runs it.
const Node = struct {
    vat: rpc.Vat,
    driver: Driver,
    uring: if (builtin.os.tag == .linux) rpc.UringDriver else void = undefined,

    fn start(node: *Node, io: Io, driver: Driver, options: rpc.Options, actors: *Io.Group) !void {
        node.driver = driver;
        try node.vat.init(testing.allocator, io, options);
        errdefer node.vat.deinit();
        switch (driver) {
            .io, .websocket, .tls, .wss => try actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
            .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) {
                try node.uring.init(&node.vat, testing.allocator);
                errdefer node.uring.deinit();
                try actors.concurrent(io, run_uring, .{&node.uring});
            } else unreachable,
        }
    }

    fn run_uring(driver: *rpc.UringDriver) void {
        driver.run() catch |err| std.debug.panic("io_uring driver failed: {t}", .{err});
    }

    fn attach(node: *Node, io: Io, connections: *Io.Group, stream: Io.net.Stream) !u16 {
        return switch (node.driver) {
            .io => rpc.IoDriver.attach(&node.vat, io, connections, stream),
            .uring => if (builtin.os.tag == .linux) node.uring.attach(io, stream) else unreachable,
            .websocket, .uring_websocket, .tls, .uring_tls, .wss, .uring_wss => unreachable,
        };
    }

    fn attach_over(
        node: *Node,
        io: Io,
        connections: *Io.Group,
        stream: Io.net.Stream,
        transport: rpc.Transport,
    ) !u16 {
        return switch (node.driver) {
            .websocket, .tls, .wss => rpc.IoDriver.attach_over(&node.vat, io, connections, stream, transport),
            .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.attach_over(io, stream, transport) else unreachable,
            .io, .uring => unreachable,
        };
    }

    /// Ends what runs the vat. The uring loop must be told to stop; the
    /// `std.Io` actor stops when its group is canceled.
    fn stop(node: *Node, io: Io) void {
        if (builtin.os.tag == .linux and on_uring(node.driver)) node.uring.shutdown(io);
    }

    fn deinit(node: *Node) void {
        if (builtin.os.tag == .linux and on_uring(node.driver)) node.uring.deinit();
        node.vat.deinit();
    }
};

/// Holds back writes on `stream` until uncorked, so they reach the peer
/// together. Only on Linux.
fn cork(stream: Io.net.Stream, on: bool) void {
    if (builtin.os.tag != .linux) return;
    const value: c_int = @intFromBool(on);
    const option = std.os.linux.TCP.CORK;
    const level = std.posix.IPPROTO.TCP;
    std.posix.setsockopt(stream.socket.handle, level, option, std.mem.asBytes(&value)) catch {};
}

/// A TCP loopback connection: the listening end and the connecting end.
fn loopback(io: Io) !struct { Io.net.Stream, Io.net.Stream } {
    var address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    const a = try listener.socket.address.connect(io, .{ .mode = .stream });
    errdefer a.close(io);
    const b = try listener.accept(io);
    return .{ a, b };
}

/// Two vats joined by a TCP loopback connection.
const Pair = struct {
    server: Node,
    client: Node,
    actors: Io.Group = .init,
    connections: Io.Group = .init,
    client_session: u16 = 0,
    server_session: u16 = 0,
    /// Between the vats over TLS.
    proxy: TlsProxy = undefined,

    const options: rpc.Options = .{
        .sessions_max = 2,
        .calls_max = 8,
        .message_bytes_max = 64 * 1024,
        .caps_max = 32,
    };

    fn init(pair: *Pair, io: Io, driver: Driver, bootstrap_server: ?rpc.Server) !void {
        pair.actors = .init;
        pair.connections = .init;
        var server_options = options;
        server_options.bootstrap = bootstrap_server;
        try pair.server.start(io, driver, server_options, &pair.actors);
        pair.client.start(io, driver, options, &pair.actors) catch |err| {
            pair.server.stop(io);
            pair.actors.cancel(io);
            pair.server.deinit();
            return err;
        };
        // Otherwise the actors run on after the test's frame is gone.
        errdefer pair.deinit(io);
        const a, const b = try loopback(io);
        var server: rpc.Transport = .{ .websocket = .server };
        var client: rpc.Transport = .{ .websocket = .{ .client = .{ .host = "localhost" } } };
        var server_end = b;
        switch (driver) {
            .io, .uring => {
                pair.server_session = try pair.server.attach(io, &pair.connections, b);
                pair.client_session = try pair.client.attach(io, &pair.connections, a);
                return;
            },
            .websocket, .uring_websocket => {},
            .tls, .uring_tls, .wss, .uring_wss => {
                // The client's TLS ends at the proxy, which carries what
                // is inside to the server.
                const c, const d = try loopback(io);
                pair.proxy.init(io, b, c, .close_notify);
                try pair.connections.concurrent(io, TlsProxy.run, .{ &pair.proxy, io, &pair.connections });
                server_end = d;
                client.tls = TlsPeer.tls_client;
                if (driver == .tls or driver == .uring_tls) {
                    server = .{};
                    client.websocket = null;
                }
            },
        }
        // On io_uring the handshakes run in the attaching task, so the
        // server's runs alongside the client's.
        var accepted = try io.concurrent(Node.attach_over, .{ &pair.server, io, &pair.connections, server_end, server });
        pair.client_session = pair.client.attach_over(io, &pair.connections, a, client) catch |err| {
            _ = accepted.cancel(io) catch {};
            return err;
        };
        pair.server_session = try accepted.await(io);
    }

    fn deinit(pair: *Pair, io: Io) void {
        pair.server.stop(io);
        pair.client.stop(io);
        pair.connections.cancel(io);
        pair.actors.cancel(io);
        pair.server.deinit();
        pair.client.deinit();
    }

    fn bootstrap(pair: *Pair, io: Io, comptime Interface: type) !Interface.Client {
        return .{ .raw = try pair.client.vat.bootstrap(io, pair.client_session) };
    }
};

/// Counts calls across every server of a test, as the C++ tests'
/// `TestRestorer.callCount` does.
const Counter = std.atomic.Value(u32);

/// `TestInterfaceImpl` in `test-util.c++`.
const TestInterfaceImpl = struct {
    call_count: *Counter,

    pub const partial = true;

    pub fn foo(self: *TestInterfaceImpl, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const params = try call.params();
        if (params.get_i() != 123 or !params.get_j()) return error.Failed;
        try (try call.results()).set_x("foo");
    }
};

/// `TestExtendsImpl` in `test-util.c++`.
const TestExtendsImpl = struct {
    call_count: *Counter,

    pub const partial = true;

    pub fn foo(self: *TestExtendsImpl, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const params = try call.params();
        if (params.get_i() != 321 or params.get_j()) return error.Failed;
        try (try call.results()).set_x("bar");
    }

    pub fn grault(
        self: *TestExtendsImpl,
        call: rpc.Call(t.TestExtends.Methods.grault),
    ) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const results = try call.results();
        results.set_int32_field(-12345678);
        try results.set_text_field("foo");
    }
};

/// `TestCallOrderImpl` in `test-util.c++`.
const TestCallOrderImpl = struct {
    count: u32 = 0,

    pub fn get_call_sequence(
        self: *TestCallOrderImpl,
        call: rpc.Call(t.TestCallOrder.Methods.get_call_sequence),
    ) rpc.Error!void {
        (try call.results()).set_n(self.count);
        self.count += 1;
    }
};

/// Calls `foo(123, true)` on `cap` and checks that it returns "foo".
fn expect_foo(io: Io, cap: TestInterface.Client) !void {
    if (expect_foo_gate) |gate| try gate.wait(io);
    var request = try cap.foo(io);
    const params = try request.params();
    params.set_i(123);
    params.set_j(true);
    var promise = try request.send(io);
    try expect_foo_result(io, &promise);
}

/// Waits for a `foo` call's result, checks that it is "foo", and drops it.
fn expect_foo_result(io: Io, promise: *rpc.Promise(TestInterface.Methods.foo)) !void {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    if (!std.mem.eql(u8, "foo", try (try response.results()).get_x())) return error.Failed;
}

fn call_sequence(io: Io, cap: t.TestCallOrder.Client, expected: u32) !CallSequence {
    var request = try cap.get_call_sequence(io);
    (try request.params()).set_expected(expected);
    return try request.send(io);
}

const CallSequence = rpc.Promise(t.TestCallOrder.Methods.get_call_sequence);

/// While set, `expect_foo` waits for it before it calls: a test makes the
/// task that calls run late, as it may on a loaded machine.
var expect_foo_gate: ?*Io.Event = null;

fn sequence_of(io: Io, promise: *CallSequence) !u32 {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    return (try response.results()).get_n();
}

/// `TestPipelineImpl` in `test-util.c++`. A method that waits on another
/// call defers its return and finishes in a task of `tasks`, since methods
/// run on the actor and must not wait.
const TestPipelineImpl = struct {
    io: Io,
    vat: *rpc.Vat,
    call_count: *Counter,
    extends: TestExtendsImpl,
    tasks: Io.Group = .init,
    /// `get_cap_pipeline_only` sets its pipeline from a task, through the
    /// deferred call.
    pipeline_from_task: bool = false,
    /// The task builds the pipeline but never sets it.
    pipeline_unset: bool = false,
    /// The call `get_cap_pipeline_only` never finishes, until the test
    /// fails it.
    pipeline_only: ?rpc.Deferred(PO) = null,

    pub const partial = true;

    const M = t.TestPipeline.Methods.get_cap;
    const PO = t.TestPipeline.Methods.get_cap_pipeline_only;

    /// Sets a pipeline whose `outBox.cap` is a `TestExtendsImpl`, and never
    /// returns.
    pub fn get_cap_pipeline_only(self: *TestPipelineImpl, call: rpc.Call(PO)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const extends = rpc.Server.of(t.TestExtends, &self.extends);
        const client = try self.vat.local_client(self.io, extends);
        if (self.pipeline_from_task) {
            var deferred = call.defer_return();
            self.tasks.concurrent(self.io, set_pipeline_later, .{ self, deferred, client }) catch {
                client.release(self.io);
                return deferred.fail(self.io, .init(.overloaded, "no task"));
            };
            return;
        }
        defer client.release(self.io);
        try (try (try call.pipeline()).init_out_box()).set_cap(.{ .raw = client });
        call.set_pipeline();
        self.pipeline_only = call.defer_return();
    }

    fn set_pipeline_later(
        self: *TestPipelineImpl,
        deferred: rpc.Deferred(PO),
        client: rpc.Client,
    ) Io.Cancelable!void {
        defer client.release(self.io);
        self.pipeline_only = deferred;
        const d = &self.pipeline_only.?;
        const pipeline = d.pipeline(self.io) catch return;
        const box = pipeline.init_out_box() catch return;
        box.set_cap(.{ .raw = client }) catch return;
        if (!self.pipeline_unset) d.set_pipeline(self.io);
    }

    pub fn get_cap(self: *TestPipelineImpl, call: rpc.Call(M)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const params = try call.params();
        if (params.get_n() != 234) return error.Failed;
        const cap = (try params.get_in_cap()).raw.dup();
        var deferred = call.defer_return();
        self.tasks.concurrent(self.io, get_cap_finish, .{ self, deferred, cap }) catch {
            cap.release(self.io);
            return deferred.fail(self.io, .init(.overloaded, "no task"));
        };
    }

    fn get_cap_finish(
        self: *TestPipelineImpl,
        deferred: rpc.Deferred(M),
        cap: rpc.Client,
    ) Io.Cancelable!void {
        var d = deferred;
        defer cap.release(self.io);
        expect_foo(self.io, .{ .raw = cap }) catch return d.fail(self.io, .init(.failed, "foo"));
        const extends = rpc.Server.of(t.TestExtends, &self.extends);
        const client = self.vat.local_client(self.io, extends) catch
            return d.fail(self.io, .init(.overloaded, "no client"));
        defer client.release(self.io);
        const results = d.results(self.io) catch return d.fail(self.io, .init(.failed, "results"));
        results.set_s("bar") catch return d.fail(self.io, .init(.failed, "s"));
        const box = results.init_out_box() catch return d.fail(self.io, .init(.failed, "box"));
        box.set_cap(.{ .raw = client }) catch return d.fail(self.io, .init(.failed, "cap"));
        d.finish(self.io);
    }
};

/// `TestMoreStuffImpl` in `test-util.c++`, for the methods the tests here use.
const TestMoreStuffImpl = struct {
    io: Io,
    vat: *rpc.Vat = undefined,
    call_count: *Counter,
    handle_count: Counter = .init(0),
    held: rpc.Client = .{},
    tasks: Io.Group = .init,
    handles: [8]HandleImpl = undefined,
    handles_used: u8 = 0,
    never: ?rpc.Deferred(t.TestMoreStuff.Methods.never_return) = null,
    /// How `echo` answers, set by the fuzzer: at once; with a tail call of
    /// `echo` on its capability, passing none, so the vat sends tail calls
    /// to the peer; or by setting a pipeline with its capability and
    /// returning it later from a task.
    echo_mode: enum { plain, tail, pipeline } = .plain,
    /// Set once the peer is gone: methods start no more tasks, which would
    /// outlive the cancel of `tasks`.
    stopping: std.atomic.Value(bool) = .init(false),

    pub const partial = true;
    const Self = @This();
    const MS = t.TestMoreStuff.Methods;

    const HandleImpl = struct {
        count: *Counter,

        pub fn release(self: *HandleImpl) void {
            _ = self.count.fetchSub(1, .monotonic);
        }
    };

    fn deinit(self: *Self) void {
        self.tasks.cancel(self.io);
        self.held.release(self.io);
    }

    pub fn get_call_sequence(
        self: *Self,
        call: rpc.Call(t.TestCallOrder.Methods.get_call_sequence),
    ) rpc.Error!void {
        (try call.results()).set_n(self.call_count.fetchAdd(1, .monotonic));
    }

    pub fn call_foo(self: *Self, call: rpc.Call(MS.call_foo)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const cap = (try (try call.params()).get_cap()).raw.dup();
        try self.spawn_foo(call.defer_return(), cap);
    }

    /// Calls to a promise wait for it to resolve, so this is `call_foo`.
    pub fn call_foo_when_resolved(
        self: *Self,
        call: rpc.Call(MS.call_foo_when_resolved),
    ) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const cap = (try (try call.params()).get_cap()).raw.dup();
        try self.spawn_foo(call.defer_return(), cap);
    }

    /// Returns a null capability.
    pub fn get_null(self: *Self, call: rpc.Call(MS.get_null)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        _ = try call.results();
    }

    pub fn hold(self: *Self, call: rpc.Call(MS.hold)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const cap = (try (try call.params()).get_cap()).raw.dup();
        self.held.release(self.io);
        self.held = cap;
    }

    pub fn call_held(self: *Self, call: rpc.Call(MS.call_held)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        try self.spawn_foo(call.defer_return(), self.held.dup());
    }

    pub fn get_held(self: *Self, call: rpc.Call(MS.get_held)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        try (try call.results()).set_cap(.{ .raw = self.held });
    }

    pub fn echo(self: *Self, call: rpc.Call(MS.echo)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const cap = try (try call.params()).get_cap();
        switch (self.echo_mode) {
            .plain => try (try call.results()).set_cap(cap),
            .tail => {
                var request = try call.tail_request(cap.raw, MS.echo);
                return call.tail_call(&request);
            },
            .pipeline => {
                if (self.stopping.load(.acquire)) return error.Disconnected;
                // Without a free slot, the call goes on without a pipeline.
                if (call.pipeline()) |pipeline| {
                    try pipeline.set_cap(cap);
                    call.set_pipeline();
                } else |_| {}
                const held = cap.raw.dup();
                var deferred = call.defer_return();
                self.tasks.concurrent(self.io, EchoFinish.run, .{ self, deferred, held }) catch {
                    held.release(self.io);
                    return deferred.fail(self.io, .init(.overloaded, "no task"));
                };
            },
        }
    }

    pub fn never_return(self: *Self, call: rpc.Call(MS.never_return)) rpc.Error!void {
        _ = self.call_count.fetchAdd(1, .monotonic);
        const cap = try (try call.params()).get_cap();
        try (try call.results()).set_cap_copy(cap);
        // Cancelation is cooperative: the test finishes the call once the
        // caller has canceled it, which releases everything it holds.
        assert(self.never == null);
        self.never = call.defer_return();
    }

    pub fn get_handle(self: *Self, call: rpc.Call(MS.get_handle)) rpc.Error!void {
        assert(self.handles_used < self.handles.len);
        const h = &self.handles[self.handles_used];
        self.handles_used += 1;
        h.* = .{ .count = &self.handle_count };
        _ = self.handle_count.fetchAdd(1, .monotonic);
        const client = try self.vat.local_client(self.io, rpc.Server.of(t.TestHandle, h));
        defer client.release(self.io);
        try (try call.results()).set_handle(.{ .raw = client });
    }

    pub fn throw_exception(self: *Self, call: rpc.Call(MS.throw_exception)) rpc.Error!void {
        _ = self;
        return call.fail(.init(.failed, "test exception"));
    }

    /// Returns `echo`'s capability from a task.
    const EchoFinish = struct {
        fn run(self: *Self, deferred: rpc.Deferred(MS.echo), cap: rpc.Client) Io.Cancelable!void {
            var d = deferred;
            defer cap.release(self.io);
            const results = d.results(self.io) catch
                return d.fail(self.io, .init(.failed, "results"));
            results.set_cap(.{ .raw = cap }) catch return d.fail(self.io, .init(.failed, "cap"));
            d.finish(self.io);
        }
    };

    /// Calls `foo` on `cap` from the method, as `callFoo` and `callHeld` in
    /// `test-util.c++` do, and finishes in a task. Sent from a task, the
    /// call could go after the vat handled the peer's next messages, such
    /// as a `Resolve` of `cap` to this call's own answer: it would then
    /// wait for that answer, which waits for it, forever.
    fn spawn_foo(self: *Self, deferred: anytype, cap: rpc.Client) rpc.Error!void {
        defer cap.release(self.io);
        var d = deferred;
        errdefer d.fail(self.io, .init(.failed, "not started"));
        if (self.stopping.load(.acquire)) return error.Disconnected;
        var promise = sent: {
            var request = try TestInterface.Client.foo(.{ .raw = cap }, self.io);
            errdefer request.deinit(self.io);
            const params = try request.params();
            params.set_i(123);
            params.set_j(true);
            break :sent try request.send(self.io);
        };
        const finish = FooFinish(@TypeOf(deferred)).run;
        self.tasks.concurrent(self.io, finish, .{ self, d, promise }) catch {
            promise.deinit(self.io);
            return error.Overloaded;
        };
    }

    /// Waits for `foo`'s result, then returns "bar" from a deferred call.
    fn FooFinish(comptime D: type) type {
        return struct {
            fn run(
                self: *Self,
                deferred: D,
                promise: rpc.Promise(TestInterface.Methods.foo),
            ) Io.Cancelable!void {
                var d = deferred;
                var p = promise;
                expect_foo_result(self.io, &p) catch
                    return d.fail(self.io, .init(.failed, "foo"));
                const results = d.results(self.io) catch
                    return d.fail(self.io, .init(.failed, "results"));
                results.set_s("bar") catch return d.fail(self.io, .init(.failed, "s"));
                d.finish(self.io);
            }
        };
    }
};

fn test_basic(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer pair.deinit(io);

    const client = try pair.bootstrap(io, TestInterface);
    defer client.raw.release(io);
    try expect_foo(io, client);
    try testing.expectEqual(1, count.load(.monotonic));
}

fn test_pipelining(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var chained: Counter = .init(0);
    var pair: Pair = undefined;
    var impl: TestPipelineImpl = .{
        .io = io,
        .call_count = &count,
        .extends = .{ .call_count = &count },
        .vat = &pair.server.vat,
    };
    try pair.init(io, driver, rpc.Server.of(t.TestPipeline, &impl));
    defer pair.deinit(io);
    defer impl.tasks.cancel(io);

    const client = try pair.bootstrap(io, t.TestPipeline);
    defer client.raw.release(io);

    var in_impl: TestInterfaceImpl = .{ .call_count = &chained };
    const in_cap = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &in_impl));
    var request = try client.get_cap(io);
    const params = try request.params();
    params.set_n(234);
    try params.set_in_cap(.{ .raw = in_cap });
    in_cap.release(io);
    var promise = try request.send(io);

    const out_cap = try promise.pipeline().get_out_box().get_cap(io);
    defer out_cap.raw.release(io);
    var foo_request = try out_cap.foo(io);
    (try foo_request.params()).set_i(321);
    var foo_promise = try foo_request.send(io);
    defer foo_promise.deinit(io);

    const extends: t.TestExtends.Client = .{ .raw = out_cap.raw };
    var grault_request = try extends.grault(io);
    var grault_promise = try grault_request.send(io);
    defer grault_promise.deinit(io);

    // Just to be annoying, drop the original promise. The C++ test also
    // checks that nothing ran yet, which holds only on its one-thread event
    // loop: here the vats run while the test does.
    promise.deinit(io);

    const response = try foo_promise.wait(io);
    try testing.expectEqualStrings("bar", try (try response.results()).get_x());
    const response2 = try grault_promise.wait(io);
    const all = try response2.results();
    try testing.expectEqual(-12345678, all.get_int32_field());
    try testing.expectEqualStrings("foo", try all.get_text_field());

    try testing.expectEqual(3, count.load(.monotonic));
    try testing.expectEqual(1, chained.load(.monotonic));
}

/// Messages of 40 KiB in both directions: frames that take several reads,
/// and reads that end inside a frame.
const LargeImpl = struct {
    pub const partial = true;

    const bytes = 40 * 1024;

    fn fill(data: []u8, seed: u8) void {
        for (data, 0..) |*b, i| b.* = @truncate(i *% 31 +% seed);
    }

    fn check(data: []const u8, seed: u8) bool {
        if (data.len != bytes) return false;
        for (data, 0..) |b, i| if (b != @as(u8, @truncate(i *% 31 +% seed))) return false;
        return true;
    }

    pub fn corge(self: *LargeImpl, call: rpc.Call(t.TestExtends.Methods.corge)) rpc.Error!void {
        _ = self;
        if (!check(try (try call.params()).get_data_field(), 7)) return error.Failed;
    }

    pub fn grault(self: *LargeImpl, call: rpc.Call(t.TestExtends.Methods.grault)) rpc.Error!void {
        _ = self;
        fill(try (try call.results()).init_data_field(bytes), 11);
    }
};

fn test_large_messages(driver: Driver) !void {
    const io = testing.io;
    var impl: LargeImpl = .{};
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(t.TestExtends, &impl));
    defer pair.deinit(io);
    const client = try pair.bootstrap(io, t.TestExtends);
    defer client.raw.release(io);

    // Several in flight at once, so frames queue behind one another.
    var corges: [4]rpc.Promise(t.TestExtends.Methods.corge) = undefined;
    var graults: [4]rpc.Promise(t.TestExtends.Methods.grault) = undefined;
    for (&corges, &graults) |*c, *g| {
        var request = try client.corge(io);
        LargeImpl.fill(try (try request.params()).init_data_field(LargeImpl.bytes), 7);
        c.* = try request.send(io);
        g.* = try send_now(try client.grault(io), io);
    }
    for (&corges, &graults) |*c, *g| {
        defer c.deinit(io);
        defer g.deinit(io);
        _ = try c.wait(io);
        const response = try g.wait(io);
        try testing.expect(LargeImpl.check(try (try response.results()).get_data_field(), 11));
    }
    // A message larger than `message_bytes_max` fails as too large, not as
    // out of memory.
    var request = try client.corge(io);
    defer request.deinit(io);
    const params = try request.params();
    try testing.expectError(
        error.MessageTooLarge,
        params.init_data_field(Pair.options.message_bytes_max),
    );
}

test "large messages" {
    for (drivers) |driver| try test_large_messages(driver);
}

/// Barriers on both vats until neither has a frame in flight to the other,
/// where the C++ tests run the event loop with `evalLater`. A vat sends
/// only in reply to a command or a frame, so once the server has handled
/// every frame the client had sent, and the client every frame the server
/// had sent, commands posted before are applied and all they caused too.
/// A task finishing a deferred call posts on its own time, so settling
/// also waits until only the `held` deferred calls the test keeps remain.
fn settle(io: Io, pair: *Pair, held: u32) !void {
    for (0..settle_rounds_max) |_| {
        const c = try pair.client.vat.sync(io);
        const s = try pair.server.vat.sync(io);
        if (s.frames_received == c.frames_sent and c.frames_received == s.frames_sent and
            c.deferred + s.deferred == held) return;
        try settle_pause(io);
    }
    return error.NotSettled;
}

/// Barriers on `vat` until it has handled the `sent` frames its hand-driven
/// peers wrote, which the kernel may still hold, and only `held` deferred
/// calls remain, as `settle` does.
fn settle_raw(io: Io, vat: *rpc.Vat, sent: u64, held: u32) !rpc.Vat.Usage {
    for (0..settle_rounds_max) |_| {
        const u = try vat.sync(io);
        assert(u.frames_received <= sent);
        if (u.frames_received == sent and u.deferred == held) return u;
        try settle_pause(io);
    }
    return error.NotSettled;
}

/// Lets the drivers' readers run: on one core, barriers back to back keep
/// them off it. The pause decides only how long settling takes, never what
/// it finds.
fn settle_pause(io: Io) !void {
    try io.sleep(.fromMicroseconds(100), .awake);
}

/// Rounds before settling gives up: tens of seconds, which bounds a hang.
const settle_rounds_max = 200_000;

fn more_stuff(
    pair: *Pair,
    io: Io,
    driver: Driver,
    impl: *TestMoreStuffImpl,
) !t.TestMoreStuff.Client {
    impl.vat = &pair.server.vat;
    try pair.init(io, driver, rpc.Server.of(t.TestMoreStuff, impl));
    return .{ .raw = try pair.client.vat.bootstrap(io, pair.client_session) };
}

fn test_release(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var p1 = try send_now(try client.get_handle(io), io);
    const r1 = try p1.wait(io);
    const handle1 = (try (try r1.results()).get_handle()).raw.dup();
    p1.deinit(io);
    var p2 = try send_now(try client.get_handle(io), io);
    const r2 = try p2.wait(io);
    const handle2 = (try (try r2.results()).get_handle()).raw.dup();
    try testing.expectEqual(2, impl.handle_count.load(.monotonic));

    handle1.release(io);
    try settle(io, &pair, 0);
    try testing.expectEqual(1, impl.handle_count.load(.monotonic));

    handle2.release(io);
    try settle(io, &pair, 0);
    // The response still holds the handle.
    try testing.expectEqual(1, impl.handle_count.load(.monotonic));

    p2.deinit(io);
    try settle(io, &pair, 0);
    try testing.expectEqual(0, impl.handle_count.load(.monotonic));
}

fn test_retainandrelease(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var chained: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var cap_impl: TestInterfaceImpl = .{ .call_count = &chained };
    const cap = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &cap_impl));
    {
        var request = try client.hold(io);
        try (try request.params()).set_cap(.{ .raw = cap });
        cap.release(io);
        var p = try request.send(io);
        defer p.deinit(io);
        _ = try p.wait(io);
    }
    var seq = try call_sequence(io, .{ .raw = client.raw }, 1);
    try testing.expectEqual(1, try sequence_of(io, &seq));

    {
        var p = try send_now(try client.call_held(io), io);
        defer p.deinit(io);
        var r = try p.wait(io);
        try testing.expectEqualStrings("bar", try (try r.results()).get_s());
    }
    {
        var p = try send_now(try client.get_held(io), io);
        defer p.deinit(io);
        var r = try p.wait(io);
        const copy = try (try r.results()).get_cap();
        // The held capability is this vat's own: calling it stays local.
        try expect_foo(io, copy);
        var request = try client.call_foo(io);
        try (try request.params()).set_cap(copy);
        var p2 = try request.send(io);
        defer p2.deinit(io);
        const r2 = try p2.wait(io);
        try testing.expectEqualStrings("bar", try (try r2.results()).get_s());
    }
    try testing.expectEqual(3, chained.load(.monotonic));
}

fn test_embargo(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var order: TestCallOrderImpl = .{};
    const cap = try pair.client.vat.local_client(io, rpc.Server.of(t.TestCallOrder, &order));
    var early = try call_sequence(io, .{ .raw = client.raw }, 0);

    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipeline = try echo.pipeline().get_cap(io);
    defer pipeline.raw.release(io);

    var calls: [6]CallSequence = undefined;
    calls[0] = try call_sequence(io, pipeline, 0);
    calls[1] = try call_sequence(io, pipeline, 1);
    _ = try sequence_of(io, &early);
    calls[2] = try call_sequence(io, pipeline, 2);
    _ = try echo.wait(io);
    calls[3] = try call_sequence(io, pipeline, 3);
    calls[4] = try call_sequence(io, pipeline, 4);
    calls[5] = try call_sequence(io, pipeline, 5);
    for (&calls, 0..) |*call, i| try testing.expectEqual(i, try sequence_of(io, call));
}

fn test_promise_resolve(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    const promise = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    var request = try client.call_foo(io);
    try (try request.params()).set_cap(promise.client);
    var request2 = try client.call_foo_when_resolved(io);
    try (try request2.params()).set_cap(promise.client);
    promise.client.raw.release(io);
    var call = try request.send(io);
    defer call.deinit(io);
    var call2 = try request2.send(io);
    defer call2.deinit(io);

    // Both methods ran and wait on the promise.
    var sequence = try call_sequence(io, .{ .raw = client.raw }, 2);
    try testing.expectEqual(2, try sequence_of(io, &sequence));
    try testing.expectEqual(3, count.load(.monotonic));

    var chained: Counter = .init(0);
    var target: TestInterfaceImpl = .{ .call_count = &chained };
    const local = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &target));
    promise.resolver.resolve(io, .{ .raw = local });
    local.release(io);

    const response = try call.wait(io);
    try testing.expectEqualStrings("bar", try (try response.results()).get_s());
    const response2 = try call2.wait(io);
    try testing.expectEqualStrings("bar", try (try response2.results()).get_s());
    try testing.expectEqual(3, count.load(.monotonic));
    try testing.expectEqual(2, chained.load(.monotonic));
}

fn test_call_broken_promise(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    const promise = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    {
        var request = try client.hold(io);
        try (try request.params()).set_cap(promise.client);
        promise.client.raw.release(io);
        var held = try request.send(io);
        defer held.deinit(io);
        _ = try held.wait(io);
    }
    var call = try send_now(try client.call_held(io), io);
    defer call.deinit(io);
    // The held call waits on the promise: its method has not returned.
    try settle(io, &pair, 1);
    try testing.expect(call.failure() == null);

    promise.resolver.reject(io, .init(.failed, "foo"));
    try testing.expectError(error.Failed, call.wait(io));
    // No protocol error: the connection still serves.
    var sequence = try call_sequence(io, .{ .raw = client.raw }, 3);
    _ = try sequence_of(io, &sequence);
}

/// `EmbargoUnwrap`: unwrapping a capability waits behind the embargo, as a
/// call does, so it sees the server only after the calls made before it.
fn test_embargo_unwrap(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var order: TestCallOrderImpl = .{};
    const cap = try pair.client.vat.local_client(io, rpc.Server.of(t.TestCallOrder, &order));
    var early = try call_sequence(io, .{ .raw = client.raw }, 0);
    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipeline = try echo.pipeline().get_cap(io);
    defer pipeline.raw.release(io);

    var calls: [6]CallSequence = undefined;
    calls[0] = try call_sequence(io, pipeline, 0);
    calls[1] = try call_sequence(io, pipeline, 1);
    _ = try sequence_of(io, &early);
    calls[2] = try call_sequence(io, pipeline, 2);
    // C++ asks before the first call and relies on its single thread to
    // return the echo only later. Here the echo may already be back, so
    // the probe goes after the calls it must not overtake: behind the
    // embargo if there is one, or behind the calls themselves.
    var unwrap = try io.concurrent(unwrap_count, .{ io, pipeline.raw, &order });
    _ = try echo.wait(io);
    calls[3] = try call_sequence(io, pipeline, 3);
    calls[4] = try call_sequence(io, pipeline, 4);
    calls[5] = try call_sequence(io, pipeline, 5);
    for (&calls, 0..) |*call, i| try testing.expectEqual(i, try sequence_of(io, call));
    const unwrapped_at = try unwrap.await(io);
    try testing.expect(unwrapped_at >= 3);
}

/// The call count of `order` when `cap` unwraps to it.
fn unwrap_count(io: Io, cap: rpc.Client, order: *TestCallOrderImpl) !u32 {
    const server = (try cap.local_server(io)) orelse return error.NotLocal;
    if (server.ptr != @as(*anyopaque, order)) return error.NotLocal;
    return @atomicLoad(u32, &order.count, .monotonic);
}

/// `CapabilityServerSet` in `capability-test.c++`: a client unwraps to its
/// server once it resolves to it, and to nothing when it leads elsewhere.
fn test_capability_server_set(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);
    const vat = &pair.client.vat;

    var target: TestInterfaceImpl = .{ .call_count = &count };
    const local = try vat.local_client(io, rpc.Server.of(TestInterface, &target));
    defer local.release(io);
    try testing.expectEqual(@as(*anyopaque, &target), (try local.local_server(io)).?.ptr);
    // A capability the peer hosts is not local.
    try testing.expectEqual(null, try client.raw.local_server(io));
    try testing.expectEqual(null, try (rpc.Client{}).local_server(io));

    // A promise unwraps once it resolves.
    const promise = try rpc.new_promise(TestInterface.Client, vat);
    defer promise.client.raw.release(io);
    var unwrap = try io.concurrent(client_local_server, .{ io, promise.client.raw });
    promise.resolver.resolve(io, .{ .raw = local });
    try testing.expectEqual(@as(*anyopaque, &target), (try unwrap.await(io)).?.ptr);

    // So does a capability sent to the peer and back, once it returns.
    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(.{ .raw = local });
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipeline = try echo.pipeline().get_cap(io);
    defer pipeline.raw.release(io);
    try testing.expectEqual(@as(*anyopaque, &target), (try pipeline.raw.local_server(io)).?.ptr);
}

fn client_local_server(io: Io, c: rpc.Client) rpc.Error!?rpc.Server {
    return c.local_server(io);
}

/// Unwrapping a peer's promise waits without a message slot, so a peer
/// whose promises never resolve cannot take the slots readers need, and
/// the waits can be canceled.
fn test_unwraps_take_no_slot(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    const promise = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    {
        var request = try client.hold(io);
        try (try request.params()).set_cap(promise.client);
        promise.client.raw.release(io);
        var held = try request.send(io);
        defer held.deinit(io);
        _ = try held.wait(io);
    }
    const vat = &pair.server.vat;
    // Settled, nothing takes a slot, but a written frame's slot may still
    // come back: its `written` command can trail the peer's reading it.
    try settle(io, &pair, 0);
    const before = try vat.sync(io);
    const probes_max = (Pair.options.sessions_max + 1) * Pair.options.calls_max;
    const half = probes_max / 2;
    var unwraps: [probes_max]Io.Future(rpc.Error!?rpc.Server) = undefined;
    var started: u32 = 0;
    // A failed check still ends every unwrap: resolving the promise ends
    // those not canceled.
    errdefer for (unwraps[0..started]) |*u| {
        _ = u.cancel(io) catch {};
    };
    for (&unwraps) |*u| {
        u.* = try io.concurrent(client_local_server, .{ io, impl.held });
        started += 1;
    }
    const usage = try probes_waiting(io, vat, probes_max);
    try testing.expect(usage.slots <= before.slots);
    try testing.expectError(error.Overloaded, impl.held.local_server(io));

    // A canceled unwrap gives its probe back.
    for (unwraps[0..half]) |*u| try testing.expectError(error.Canceled, u.cancel(io));
    _ = try probes_waiting(io, vat, probes_max - half);

    // The rest end once the promise resolves, to a capability this vat
    // imports.
    var target: TestInterfaceImpl = .{ .call_count = &count };
    const local = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &target));
    promise.resolver.resolve(io, .{ .raw = local });
    local.release(io);
    for (unwraps[half..]) |*u| try testing.expectEqual(null, try u.await(io));
    _ = try probes_waiting(io, vat, 0);
}

/// Barriers on `vat` until `count` probes wait.
fn probes_waiting(io: Io, vat: *rpc.Vat, count: u32) !rpc.Vat.Usage {
    for (0..settle_rounds_max) |_| {
        const u = try vat.sync(io);
        if (u.probes == count) return u;
        try settle_pause(io);
    }
    return error.NotSettled;
}

/// A local promise resolved to the result of a call queued on it, directly
/// or behind another call, breaks: the call would wait on itself. C++
/// leaves such a call waiting forever.
fn test_promise_resolved_to_its_own_call(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    const before = try vat.sync(io);

    for (0..2) |depth| {
        const promise = try rpc.new_promise(t.TestMoreStuff.Client, vat);
        var first = try send_now(try promise.client.echo(io), io);
        var pipeline = try first.pipeline().get_cap(io);
        var second: ?@TypeOf(first) = null;
        if (depth == 1) {
            const more: t.TestMoreStuff.Client = .{ .raw = pipeline.raw };
            second = try send_now(try more.echo(io), io);
            const next = try second.?.pipeline().get_cap(io);
            pipeline.raw.release(io);
            pipeline = next;
        }
        promise.resolver.resolve(io, .{ .raw = pipeline.raw });
        try testing.expectError(error.Failed, first.wait(io));
        if (second) |*p| try testing.expectError(error.Failed, p.wait(io));
        try testing.expectError(error.Failed, expect_foo(io, .{ .raw = promise.client.raw }));
        pipeline.raw.release(io);
        promise.client.raw.release(io);
        first.deinit(io);
        if (second) |*p| p.deinit(io);
    }
    const after = try vat.sync(io);
    try testing.expectEqual(before.clients, after.clients);
    try testing.expectEqual(before.promises, after.promises);
}

/// A tail call queued on a local promise that later resolves to a pipeline
/// on the call the tail call ends would wait for its own result: the
/// promise breaks, and the call fails. With `forward`, the tail call first
/// moves to a second promise, the one that resolves so, as the first
/// promise is linked to it after the enqueue.
fn test_tail_call_on_a_promise_resolved_to_its_own_pipeline(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count, .echo_mode = .tail };
    defer impl.deinit();
    const server = try rpc.local(t.TestMoreStuff, vat, io, &impl);
    defer server.raw.release(io);
    const before = try vat.sync(io);

    for ([_]bool{ false, true }) |forward| {
        const first = try rpc.new_promise(t.TestMoreStuff.Client, vat);
        const second = try rpc.new_promise(t.TestMoreStuff.Client, vat);
        var request = try server.echo(io);
        try (try request.params()).set_cap(.{ .raw = first.client.raw });
        var echo = try request.send(io);
        // `echo` has run, and its tail call waits on `first`.
        _ = try vat.sync(io);
        try testing.expectEqual(@as(u32, 1) + @intFromBool(forward), count.load(.monotonic));
        const pipeline = try echo.pipeline().get_cap(io);
        if (forward) {
            first.resolver.resolve(io, second.client);
            _ = try vat.sync(io);
            second.resolver.resolve(io, .{ .raw = pipeline.raw });
        } else {
            first.resolver.resolve(io, .{ .raw = pipeline.raw });
            second.resolver.resolve(io, server);
        }
        try testing.expectError(error.Failed, echo.wait(io));
        try testing.expectError(error.Failed, expect_foo(io, .{ .raw = first.client.raw }));
        pipeline.raw.release(io);
        first.client.raw.release(io);
        second.client.raw.release(io);
        echo.deinit(io);
    }
    const after = try vat.sync(io);
    try testing.expectEqual(before.clients, after.clients);
    try testing.expectEqual(before.promises, after.promises);
    try testing.expectEqual(before.slots, after.slots);
}

/// A resolver used again changes nothing: the first resolution stands.
fn test_resolver_used_twice(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const local = try vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    defer local.release(io);

    const promise = try rpc.new_promise(TestInterface.Client, vat);
    defer promise.client.raw.release(io);
    promise.resolver.resolve(io, .{ .raw = local });
    promise.resolver.reject(io, .init(.failed, "too late"));
    promise.resolver.resolve(io, .{ .raw = .{} });
    try expect_foo(io, promise.client);
    try testing.expectEqual(1, count.load(.monotonic));
}

/// `ReleaseOnCancel`: capabilities in a `Return` that crosses the caller's
/// `Finish` are not leaked. The `Finish` asks the callee to release them
/// (`releaseResultCaps`), so the caller neither imports them nor sends a
/// `Release` for them. C++ times the crossing with two turns of its event
/// loop; here the peer is driven by hand, so it always crosses.
fn test_release_on_cancel(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: t.TestMoreStuff.Client = .{
        .raw = try raw.node.vat.bootstrap(io, raw.session),
    };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });

    var promise = try send_now(try client.get_handle(io), io);
    const question = try raw.next_call();
    const before = try raw.sync(io, 0);
    promise.deinit(io);
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .finish) continue;
        const finish = try root.get_finish();
        if (finish.get_question_id() != question) continue;
        try testing.expect(finish.get_release_result_caps());
        break;
    }
    try raw.send_return_cap(io, &minter, question, .{ .sender_hosted = 9 });
    const after = try raw.sync(io, 0);
    try testing.expect(after.clients <= before.clients);
    // A probe: nothing about export 9 comes before its reply.
    try raw.send_bootstrap(io, 0);
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        try testing.expect(root.which() != .release);
        if (root.which() == .@"return") break;
    }
}

fn test_send_twice(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var destroyed: Destructor = .{};
    const cap = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &destroyed));
    {
        var request = try client.call_foo(io);
        try (try request.params()).set_cap(.{ .raw = cap });
        var call = try request.send(io);
        defer call.deinit(io);
        const response = try call.wait(io);
        try testing.expectEqualStrings("bar", try (try response.results()).get_s());
    }
    var sequence = try call_sequence(io, .{ .raw = client.raw }, 1);
    try testing.expectEqual(1, try sequence_of(io, &sequence));
    {
        var request = try client.call_foo(io);
        var request2 = try client.call_foo(io);
        try (try request.params()).set_cap(.{ .raw = cap });
        try (try request2.params()).set_cap(.{ .raw = cap });
        cap.release(io);
        var call = try request.send(io);
        defer call.deinit(io);
        var call2 = try request2.send(io);
        defer call2.deinit(io);
        const response = try call.wait(io);
        try testing.expectEqualStrings("bar", try (try response.results()).get_s());
        const response2 = try call2.wait(io);
        try testing.expectEqualStrings("bar", try (try response2.results()).get_s());
    }
    // The server's tasks release `cap` after they return "bar".
    try impl.tasks.await(io);
    try settle(io, &pair, 0);
    try testing.expect(destroyed.released.load(.acquire));
}

fn test_embargo_error(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    const promise = try rpc.new_promise(t.TestCallOrder.Client, &pair.client.vat);
    var early = try call_sequence(io, .{ .raw = client.raw }, 0);
    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(promise.client);
    promise.client.raw.release(io);
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipeline = try echo.pipeline().get_cap(io);
    defer pipeline.raw.release(io);

    var calls: [6]CallSequence = undefined;
    calls[0] = try call_sequence(io, pipeline, 0);
    calls[1] = try call_sequence(io, pipeline, 1);
    _ = try sequence_of(io, &early);
    calls[2] = try call_sequence(io, pipeline, 2);
    _ = try echo.wait(io);
    calls[3] = try call_sequence(io, pipeline, 3);
    calls[4] = try call_sequence(io, pipeline, 4);
    calls[5] = try call_sequence(io, pipeline, 5);

    promise.resolver.reject(io, .init(.failed, "foo"));
    for (&calls) |*c| try testing.expectError(error.Failed, sequence_of(io, c));
    // No protocol error: the connection still serves.
    var sequence = try call_sequence(io, .{ .raw = client.raw }, 1);
    _ = try sequence_of(io, &sequence);
}

fn test_embargo_null(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var promise = try send_now(try client.get_null(io), io);
    defer promise.deinit(io);
    const cap = try promise.pipeline().get_null_cap(io);
    defer cap.raw.release(io);
    var call0 = try call_sequence(io, .{ .raw = cap.raw }, 0);
    _ = try promise.wait(io);
    var call1 = try call_sequence(io, .{ .raw = cap.raw }, 1);
    try testing.expect(std.meta.isError(sequence_of(io, &call0)));
    try testing.expect(std.meta.isError(sequence_of(io, &call1)));
    // No `Disembargo` went to the null capability: the connection serves.
    var sequence = try call_sequence(io, .{ .raw = client.raw }, 0);
    _ = try sequence_of(io, &sequence);
}

/// Vats joined by TCP loopback connections in a chain, for the
/// `rpc-twoparty-test.c++` cases that need more than one connection or
/// both sides serving.
const Chain = struct {
    nodes: [3]Node = undefined,
    count: usize = 0,
    actors: Io.Group = .init,
    connections: Io.Group = .init,

    fn add(chain: *Chain, io: Io, driver: Driver, bootstrap: ?rpc.Server) !*rpc.Vat {
        var options = Pair.options;
        options.bootstrap = bootstrap;
        const node = &chain.nodes[chain.count];
        try node.start(io, driver, options, &chain.actors);
        chain.count += 1;
        return &node.vat;
    }

    /// Connects vat `a` to vat `b`: the sessions on each.
    fn connect(chain: *Chain, io: Io, a: usize, b: usize) !struct { u16, u16 } {
        const x, const y = try loopback(io);
        const sa = try chain.nodes[a].attach(io, &chain.connections, x);
        const sb = try chain.nodes[b].attach(io, &chain.connections, y);
        return .{ sa, sb };
    }

    fn deinit(chain: *Chain, io: Io) void {
        for (chain.nodes[0..chain.count]) |*node| node.stop(io);
        chain.connections.cancel(io);
        chain.actors.cancel(io);
        for (chain.nodes[0..chain.count]) |*node| node.deinit();
    }
};

/// "promise cap resolves between starting request and sending it": calls
/// arrive in the order they were sent, not started.
fn test_promise_resolves_before_send(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    var order: TestCallOrderImpl = .{};
    const client = try chain.add(io, driver, rpc.Server.of(t.TestCallOrder, &order));
    const server = try chain.add(io, driver, null);
    // The server's bootstrap is a promise, which will loop back to the
    // client's own bootstrap.
    const promise = try server.promise_client();
    server.set_bootstrap(promise);
    defer promise.release(io);
    const client_session, const server_session = try chain.connect(io, 0, 1);

    const cap: t.TestCallOrder.Client = .{ .raw = try client.bootstrap(io, client_session) };
    defer cap.raw.release(io);
    var request = try cap.get_call_sequence(io);
    server.promise_resolve(io, promise, try server.bootstrap(io, server_session));
    // `whenResolved`: the client unwraps to its own server once the
    // resolution comes back.
    const local = (try cap.raw.local_server(io)) orelse return error.NotLocal;
    try testing.expectEqual(@as(*anyopaque, &order), local.ptr);

    var first = try request.send(io);
    var second = try call_sequence(io, cap, 0);
    try testing.expectEqual(0, try sequence_of(io, &first));
    try testing.expectEqual(1, try sequence_of(io, &second));
}

/// A `TestInterface` that counts its live instances, and whose `foo`
/// waits until the test finishes it.
const HeldFoo = struct {
    live: *Counter,
    pending: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *HeldFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        assert(self.pending == null);
        self.pending = call.defer_return();
    }

    pub fn release(self: *HeldFoo) void {
        _ = self.live.fetchSub(1, .monotonic);
    }
};

/// A bootstrap whose `getHeld` makes a new `HeldFoo` each time.
const HeldFooMaker = struct {
    vat: *rpc.Vat,
    io: Io,
    live: Counter = .init(0),
    held: HeldFoo = undefined,

    pub const partial = true;

    pub fn get_held(self: *HeldFooMaker, call: rpc.Call(t.TestMoreStuff.Methods.get_held)) rpc.Error!void {
        self.held = .{ .live = &self.live };
        _ = self.live.fetchAdd(1, .monotonic);
        const client = try self.vat.local_client(self.io, rpc.Server.of(TestInterface, &self.held));
        defer client.release(self.io);
        try (try call.results()).set_cap(.{ .raw = client });
    }
};

/// "Dropping capability during call doesn't destroy server": a call holds
/// its target until it returns, even once the caller dropped both.
fn test_dropping_capability_during_call(driver: Driver) !void {
    const io = testing.io;
    var maker: HeldFooMaker = .{ .vat = undefined, .io = io };
    var pair: Pair = undefined;
    maker.vat = &pair.server.vat;
    try pair.init(io, driver, rpc.Server.of(t.TestMoreStuff, &maker));
    defer pair.deinit(io);
    const client = try pair.bootstrap(io, t.TestMoreStuff);
    defer client.raw.release(io);

    var held = try send_now(try client.get_held(io), io);
    const cap = try held.pipeline().get_cap(io);
    held.deinit(io);
    var request = try cap.foo(io);
    (try request.params()).set_i(123);
    var promise = try request.send(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, maker.live.load(.monotonic));
    try testing.expect(maker.held.pending != null);

    cap.raw.release(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, maker.live.load(.monotonic));
    // The method does not check for cancelation, so it keeps running.
    promise.deinit(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, maker.live.load(.monotonic));

    var pending = maker.held.pending.?;
    maker.held.pending = null;
    pending.finish(io);
    try settle(io, &pair, 0);
    try testing.expectEqual(0, maker.live.load(.monotonic));
}

/// The vat keeps a reference of its own to its bootstrap, so the caller
/// may release its copy: the peer still gets that capability, not one that
/// reused its entry.
fn test_set_bootstrap_borrows(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const client = try chain.add(io, driver, null);
    const server = try chain.add(io, driver, null);
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const boot = try server.local_client(io, rpc.Server.of(TestInterface, &impl));
    server.set_bootstrap(boot);
    boot.release(io);
    _ = try server.sync(io);
    var other_count: Counter = .init(0);
    var other_impl: TestInterfaceImpl = .{ .call_count = &other_count };
    const other = try server.local_client(io, rpc.Server.of(TestInterface, &other_impl));
    defer other.release(io);
    const session, _ = try chain.connect(io, 0, 1);
    const cap: TestInterface.Client = .{ .raw = try client.bootstrap(io, session) };
    defer cap.raw.release(io);
    var request = try cap.foo(io);
    defer request.deinit(io);
    const params = try request.params();
    params.set_i(123);
    params.set_j(true);
    var promise = try request.send(io);
    defer promise.deinit(io);
    _ = try promise.wait(io);
    try testing.expectEqual(1, count.load(.monotonic));
    try testing.expectEqual(0, other_count.load(.monotonic));
}

test "set_bootstrap keeps a reference of its own" {
    for (drivers) |driver| try test_set_bootstrap_borrows(driver);
}

/// "Two-hop embargo": `Embargo` through a proxy vat in the middle, whose
/// bootstrap is the server's, so disembargoes run on both hops at once.
fn test_two_hop_embargo(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var chain: Chain = .{};
    defer chain.deinit(io);
    defer impl.deinit();
    const client_vat = try chain.add(io, driver, null);
    const proxy = try chain.add(io, driver, null);
    const server = try chain.add(io, driver, rpc.Server.of(t.TestMoreStuff, &impl));
    impl.vat = server;
    const front = try proxy.promise_client();
    proxy.set_bootstrap(front);
    defer front.release(io);
    const proxy_back, _ = try chain.connect(io, 1, 2);
    proxy.promise_resolve(io, front, try proxy.bootstrap(io, proxy_back));
    const client_session, _ = try chain.connect(io, 0, 1);

    const client: t.TestMoreStuff.Client = .{ .raw = try client_vat.bootstrap(io, client_session) };
    defer client.raw.release(io);
    var order: TestCallOrderImpl = .{};
    const cap = try client_vat.local_client(io, rpc.Server.of(t.TestCallOrder, &order));
    var early = try call_sequence(io, .{ .raw = client.raw }, 0);
    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipeline = try echo.pipeline().get_cap(io);
    defer pipeline.raw.release(io);

    var calls: [6]CallSequence = undefined;
    calls[0] = try call_sequence(io, pipeline, 0);
    calls[1] = try call_sequence(io, pipeline, 1);
    _ = try sequence_of(io, &early);
    calls[2] = try call_sequence(io, pipeline, 2);
    _ = try echo.wait(io);
    calls[3] = try call_sequence(io, pipeline, 3);
    calls[4] = try call_sequence(io, pipeline, 4);
    calls[5] = try call_sequence(io, pipeline, 5);
    for (&calls, 0..) |*call, i| try testing.expectEqual(i, try sequence_of(io, call));
}

/// `Capability.Basic` in `capability-test.c++`: calls to a server in the
/// same vat, including one to a method it does not implement.
fn test_local_basic(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const client = try rpc.local(TestInterface, vat, io, &impl);
    defer client.raw.release(io);

    var foo = try client.foo(io);
    (try foo.params()).set_i(123);
    (try foo.params()).set_j(true);
    var foo_promise = try foo.send(io);
    defer foo_promise.deinit(io);
    var bar_promise = try send_now(try client.bar(io), io);
    defer bar_promise.deinit(io);
    const response = try foo_promise.wait(io);
    try testing.expectEqualStrings("foo", try (try response.results()).get_x());
    try testing.expectError(error.Unimplemented, bar_promise.wait(io));
    try testing.expectEqual(1, count.load(.monotonic));
}

/// `Capability.Inheritance`: a client of a base interface reaches the
/// derived server's methods.
fn test_local_inheritance(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var count: Counter = .init(0);
    var impl: TestExtendsImpl = .{ .call_count = &count };
    const base: TestInterface.Client = .{
        .raw = try vat.local_client(io, rpc.Server.of(t.TestExtends, &impl)),
    };
    defer base.raw.release(io);
    const client: t.TestExtends.Client = .{ .raw = base.raw };

    var foo = try client.foo(io);
    (try foo.params()).set_i(321);
    var foo_promise = try foo.send(io);
    defer foo_promise.deinit(io);
    var grault_promise = try send_now(try client.grault(io), io);
    defer grault_promise.deinit(io);
    const grault = try grault_promise.wait(io);
    try testing.expectEqual(-12345678, (try grault.results()).get_int32_field());
    const response = try foo_promise.wait(io);
    try testing.expectEqualStrings("bar", try (try response.results()).get_x());
    try testing.expectEqual(2, count.load(.monotonic));
}

/// `Capability.Pipelining`, and "use pipeline after dropping response"
/// when `wait_first`: pipelined calls on a server in the same vat.
fn test_local_pipelining(driver: Driver, wait_first: bool) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var count: Counter = .init(0);
    var chained: Counter = .init(0);
    var impl: TestPipelineImpl = .{
        .io = io,
        .call_count = &count,
        .extends = .{ .call_count = &count },
        .vat = vat,
    };
    defer impl.tasks.cancel(io);
    const client = try rpc.local(t.TestPipeline, vat, io, &impl);
    defer client.raw.release(io);

    var in_impl: TestInterfaceImpl = .{ .call_count = &chained };
    const in_cap = try vat.local_client(io, rpc.Server.of(TestInterface, &in_impl));
    var request = try client.get_cap(io);
    (try request.params()).set_n(234);
    try (try request.params()).set_in_cap(.{ .raw = in_cap });
    in_cap.release(io);
    var promise = try request.send(io);
    if (wait_first) {
        const response = try promise.wait(io);
        try testing.expectEqualStrings("bar", try (try response.results()).get_s());
    }
    const out_cap = try promise.pipeline().get_out_box().get_cap(io);
    defer out_cap.raw.release(io);
    // Just to be annoying, drop the original promise.
    promise.deinit(io);

    var foo = try out_cap.foo(io);
    (try foo.params()).set_i(321);
    var foo_promise = try foo.send(io);
    defer foo_promise.deinit(io);
    const extends: t.TestExtends.Client = .{ .raw = out_cap.raw };
    var grault_promise = try send_now(try extends.grault(io), io);
    defer grault_promise.deinit(io);
    const response = try foo_promise.wait(io);
    try testing.expectEqualStrings("bar", try (try response.results()).get_x());
    const grault = try grault_promise.wait(io);
    try testing.expectEqual(-12345678, (try grault.results()).get_int32_field());
    try testing.expectEqual(3, count.load(.monotonic));
    try testing.expectEqual(1, chained.load(.monotonic));
}

/// `context.setPipeline` in `capability-test.c++` and `rpc-test.c++`: calls
/// pipelined on a call that never returns reach the capability its method
/// put in the pipeline. The method sets it as it returns, or `from_task`
/// sets it later through the deferred call.
fn test_set_pipeline(driver: Driver, remote: bool, from_task: bool) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    var count: Counter = .init(0);
    var impl: TestPipelineImpl = .{
        .io = io,
        .call_count = &count,
        .extends = .{ .call_count = &count },
        .vat = undefined,
        .pipeline_from_task = from_task,
    };
    defer impl.tasks.cancel(io);
    const server = rpc.Server.of(t.TestPipeline, &impl);
    var client: t.TestPipeline.Client = undefined;
    if (remote) {
        impl.vat = try chain.add(io, driver, server);
        const vat = try chain.add(io, driver, null);
        _, const session = try chain.connect(io, 0, 1);
        client = .{ .raw = try vat.bootstrap(io, session) };
    } else {
        impl.vat = try chain.add(io, driver, null);
        client = .{ .raw = try impl.vat.local_client(io, server) };
    }
    defer client.raw.release(io);

    var promise = try send_now(try client.get_cap_pipeline_only(io), io);
    defer promise.deinit(io);
    const out_cap = try promise.pipeline().get_out_box().get_cap(io);
    defer out_cap.raw.release(io);
    var foo = try out_cap.foo(io);
    (try foo.params()).set_i(321);
    var foo_promise = try foo.send(io);
    defer foo_promise.deinit(io);
    const extends: t.TestExtends.Client = .{ .raw = out_cap.raw };
    var grault_promise = try send_now(try extends.grault(io), io);
    defer grault_promise.deinit(io);

    const response = try foo_promise.wait(io);
    try testing.expectEqualStrings("bar", try (try response.results()).get_x());
    const grault = try grault_promise.wait(io);
    try testing.expectEqual(-12345678, (try grault.results()).get_int32_field());
    try testing.expectEqual(3, count.load(.monotonic));
    // The original call never completed.
    const vat = promise.raw.vat;
    try testing.expect(!vat.promises[promise.raw.handle.index].event.isSet());
    impl.pipeline_only.?.fail(io, .init(.failed, "test over"));
    try testing.expectError(error.Failed, promise.wait(io));
}

/// A deferred call that builds a pipeline and finishes without setting it
/// gives the pipeline's slot and capability back.
fn test_pipeline_never_set(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    var count: Counter = .init(0);
    var impl: TestPipelineImpl = .{
        .io = io,
        .call_count = &count,
        .extends = .{ .call_count = &count },
        .vat = try chain.add(io, driver, null),
        .pipeline_from_task = true,
        .pipeline_unset = true,
    };
    defer impl.tasks.cancel(io);
    const client = try rpc.local(t.TestPipeline, impl.vat, io, &impl);
    defer client.raw.release(io);
    const before = try impl.vat.sync(io);

    var promise = try send_now(try client.get_cap_pipeline_only(io), io);
    _ = try impl.vat.sync(io);
    try impl.tasks.await(io);
    impl.pipeline_only.?.fail(io, .init(.failed, "test over"));
    try testing.expectError(error.Failed, promise.wait(io));
    promise.deinit(io);
    const after = try impl.vat.sync(io);
    try testing.expectEqual(before.clients, after.clients);
    try testing.expectEqual(before.promises, after.promises);
    try testing.expectEqual(before.slots, after.slots);
}

fn test_cancel(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var destroyed: Destructor = .{};
    const cap = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &destroyed));
    {
        var request = try client.never_return(io);
        try (try request.params()).set_cap(.{ .raw = cap });
        cap.release(io);
        var p = try request.send(io);
        try settle(io, &pair, 1);
        try testing.expect(!destroyed.released.load(.acquire));
        try testing.expect(!impl.never.?.is_canceled());
        p.deinit(io);
    }
    try settle(io, &pair, 1);
    try testing.expect(impl.never.?.is_canceled());
    try testing.expect(!destroyed.released.load(.acquire));
    impl.never.?.fail(io, .init(.failed, "canceled"));
    try settle(io, &pair, 0);
    try testing.expect(destroyed.released.load(.acquire));
}

/// A deferred call's task posts on its own time: settling waits for it,
/// so the call's result is there afterwards without a wait.
fn test_settle_waits_for_deferred_calls(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var foo_count: Counter = .init(0);
    var foo: TestInterfaceImpl = .{ .call_count = &foo_count };
    const cap = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &foo));
    var request = try client.call_foo(io);
    try (try request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    // The server's task calls `foo` back on this vat, then finishes.
    var p = try request.send(io);
    defer p.deinit(io);
    try settle(io, &pair, 0);
    try testing.expectEqual(1, foo_count.load(.monotonic));
    const vat = p.raw.vat;
    try testing.expect(vat.promises[p.raw.handle.index].event.isSet());
    var r = try p.wait(io);
    try testing.expectEqualStrings("bar", try (try r.results()).get_s());
}

const TailCallee = t.TestTailCallee;
const TailCaller = t.TestTailCaller;

/// `TestTailCalleeImpl` in `test-util.c++`: echoes its params, with a fresh
/// call order capability.
const TestTailCalleeImpl = struct {
    io: Io,
    vat: *rpc.Vat,
    count: u32 = 0,
    order: TestCallOrderImpl = .{},

    pub fn foo(self: *TestTailCalleeImpl, call: rpc.Call(TailCallee.Methods.foo)) rpc.Error!void {
        self.count += 1;
        const params = try call.params();
        const results = try call.results();
        results.set_i(@bitCast(params.get_i()));
        try results.set_t(try params.get_t());
        const c = try self.vat.local_client(self.io, rpc.Server.of(t.TestCallOrder, &self.order));
        defer c.release(self.io);
        try results.set_c(.{ .raw = c });
    }
};

/// `TestTailCallerImpl` in `test-util.c++`: tail-calls `foo` on its
/// `callee` param, or on `callee` when set.
const TestTailCallerImpl = struct {
    io: Io,
    count: u32 = 0,
    callee: rpc.Client = .{},

    pub fn foo(self: *TestTailCallerImpl, call: rpc.Call(TailCaller.Methods.foo)) rpc.Error!void {
        self.count += 1;
        const params = try call.params();
        const callee = if (self.callee.is_null()) (try params.get_callee()).raw else self.callee;
        var request = try call.tail_request(callee, TailCallee.Methods.foo);
        defer request.deinit(self.io); // Does nothing after `tail_call`.
        const tail_params = try request.params();
        tail_params.set_i(params.get_i());
        try tail_params.set_t("from TestTailCaller");
        call.tail_call(&request);
    }
};

/// `TestHangingTailCallee` in `rpc-test.c++`: never returns. The test
/// finishes it once the caller canceled it.
const HangingTailCallee = struct {
    count: u32 = 0,
    deferred: ?rpc.Deferred(TailCallee.Methods.foo) = null,

    pub fn foo(self: *HangingTailCallee, call: rpc.Call(TailCallee.Methods.foo)) rpc.Error!void {
        self.count += 1;
        assert(self.deferred == null);
        self.deferred = call.defer_return();
    }
};

/// `TestRacingTailCaller` in `rpc-test.c++`: defers, and the test makes the
/// tail call later, from another task.
const RacingTailCaller = struct {
    callee: rpc.Client = .{},
    deferred: ?rpc.Deferred(TailCaller.Methods.foo) = null,

    pub fn foo(self: *RacingTailCaller, call: rpc.Call(TailCaller.Methods.foo)) rpc.Error!void {
        self.callee = (try (try call.params()).get_callee()).raw.dup();
        self.deferred = call.defer_return();
    }
};

fn tail_foo(
    io: Io,
    caller: TailCaller.Client,
    callee: rpc.Client,
) !rpc.Promise(TailCaller.Methods.foo) {
    var request = try caller.foo(io);
    const params = try request.params();
    params.set_i(456);
    try params.set_callee(.{ .raw = callee });
    return request.send(io);
}

/// `Rpc.TailCall` and `Capability.TailCall`: the caller gets the tail
/// call's results, and calls pipelined on its call before and after the
/// results reach the callee's capability in order. `where` places the
/// caller and callee: a caller across the connection that tail-calls back
/// into the client's callee, which goes as `sendResultsTo.yourself`; both
/// local; or a caller that tail-calls a third vat, whose results come back
/// through it.
fn test_tail_call(driver: Driver, where: enum { remote, local, third }) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    var caller_impl: TestTailCallerImpl = .{ .io = io };
    var callee_impl: TestTailCalleeImpl = .{ .io = io, .vat = undefined };
    const caller_server = rpc.Server.of(TailCaller, &caller_impl);
    const callee_server = rpc.Server.of(TailCallee, &callee_impl);
    var caller: TailCaller.Client = undefined;
    var callee: rpc.Client = undefined;
    var server_vat: *rpc.Vat = undefined;
    switch (where) {
        .remote => {
            server_vat = try chain.add(io, driver, caller_server);
            const client = try chain.add(io, driver, null);
            _, const session = try chain.connect(io, 0, 1);
            caller = .{ .raw = try client.bootstrap(io, session) };
            callee_impl.vat = client;
            callee = try client.local_client(io, callee_server);
        },
        .local => {
            const vat = try chain.add(io, driver, null);
            server_vat = vat;
            callee_impl.vat = vat;
            caller = .{ .raw = try vat.local_client(io, caller_server) };
            callee = try vat.local_client(io, callee_server);
        },
        .third => {
            server_vat = try chain.add(io, driver, caller_server);
            const far = try chain.add(io, driver, callee_server);
            const client = try chain.add(io, driver, null);
            const to_far, _ = try chain.connect(io, 0, 1);
            _, const session = try chain.connect(io, 0, 2);
            callee_impl.vat = far;
            caller_impl.callee = try server_vat.bootstrap(io, to_far);
            caller = .{ .raw = try client.bootstrap(io, session) };
            callee = .{};
        },
    }
    errdefer caller_impl.callee.release(io);
    errdefer caller.raw.release(io);

    var promise = try tail_foo(io, caller, callee);
    callee.release(io);
    var c = try promise.pipeline().get_c(io);
    var call0 = try call_sequence(io, c, 0);
    {
        const response = try promise.wait(io);
        const results = try response.results();
        try testing.expectEqual(456, results.get_i());
        try testing.expectEqualStrings("from TestTailCaller", try results.get_t());
        var call1 = try call_sequence(io, c, 1);
        try testing.expectEqual(0, try sequence_of(io, &call0));
        try testing.expectEqual(1, try sequence_of(io, &call1));
        // As in C++, the response's capability is ordered with nothing
        // made through the promise: only once those are done.
        var call2 = try call_sequence(io, try results.get_c(), 2);
        try testing.expectEqual(2, try sequence_of(io, &call2));
    }
    c.raw.release(io);
    promise.deinit(io);
    try testing.expectEqual(1, callee_impl.count);
    try testing.expectEqual(1, caller_impl.count);
    // The tail call, its pipeline, and the answer it ended are all gone
    // once the bootstraps are.
    caller_impl.callee.release(io);
    caller_impl.callee = .{};
    caller.raw.release(io);
    caller.raw = .{};
    for (0..settle_rounds_max) |_| {
        if ((try server_vat.sync(io)).promises == 0) break;
        try settle_pause(io);
    } else return error.NotSettled;
}

/// A tail call that fails before it is sent fails the call it ended.
fn test_tail_call_to_a_broken_capability(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    var caller_impl: TestTailCallerImpl = .{ .io = io };
    const server = try chain.add(io, driver, rpc.Server.of(TailCaller, &caller_impl));
    const client = try chain.add(io, driver, null);
    _, const session = try chain.connect(io, 0, 1);
    const caller: TailCaller.Client = .{ .raw = try client.bootstrap(io, session) };
    defer caller.raw.release(io);
    caller_impl.callee = try server.broken_client(.init(.failed, "callee is gone"));
    defer caller_impl.callee.release(io);
    var promise = try tail_foo(io, caller, .{});
    defer promise.deinit(io);
    try testing.expectError(error.Failed, promise.wait(io));
    try testing.expectEqualStrings("callee is gone", promise.failure().?.reason());
}

/// `Rpc.TailCallCancel`: dropping the call cancels the tail call it ended
/// with, at the callee across the connection.
fn test_tail_call_cancel(driver: Driver) !void {
    const io = testing.io;
    var caller_impl: TestTailCallerImpl = .{ .io = io };
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(TailCaller, &caller_impl));
    defer pair.deinit(io);
    const caller = try pair.bootstrap(io, TailCaller);
    defer caller.raw.release(io);
    var callee_impl: HangingTailCallee = .{};
    const callee = try pair.client.vat.local_client(io, rpc.Server.of(TailCallee, &callee_impl));
    var promise = try tail_foo(io, caller, callee);
    callee.release(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, callee_impl.count);
    try testing.expect(!callee_impl.deferred.?.is_canceled());
    promise.deinit(io);
    try settle(io, &pair, 1);
    try testing.expect(callee_impl.deferred.?.is_canceled());
    callee_impl.deferred.?.fail(io, .init(.failed, "canceled"));
    try settle(io, &pair, 0);
}

/// Dropping a call cancels the tail call it ended with on a local server,
/// as `rpc.c++` cancels the tail call's promise.
fn test_tail_call_cancel_local(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var caller_impl: TestTailCallerImpl = .{ .io = io };
    const caller = try rpc.local(TailCaller, vat, io, &caller_impl);
    defer caller.raw.release(io);
    var callee_impl: HangingTailCallee = .{};
    const callee = try vat.local_client(io, rpc.Server.of(TailCallee, &callee_impl));
    var promise = try tail_foo(io, caller, callee);
    callee.release(io);
    _ = try vat.sync(io);
    try testing.expectEqual(1, callee_impl.count);
    try testing.expect(!callee_impl.deferred.?.is_canceled());
    promise.deinit(io);
    _ = try vat.sync(io);
    try testing.expect(callee_impl.deferred.?.is_canceled());
    callee_impl.deferred.?.fail(io, .init(.failed, "canceled"));
    _ = try vat.sync(io);
}

/// Dropping a call to a local server cancels it, as a peer's `Finish` does
/// and as `rpc.c++` cancels a dropped promise: the server's deferred call
/// sees it once the promise and a capability pipelined on it are both gone,
/// whichever goes last (`pipelined`).
fn test_call_cancel_local(driver: Driver, pipelined: bool) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var callee_impl: HangingTailCallee = .{};
    const callee = try rpc.local(TailCallee, vat, io, &callee_impl);
    defer callee.raw.release(io);
    var request = try callee.foo(io);
    defer request.deinit(io);
    var promise = try request.send(io);
    const c = if (pipelined) try promise.pipeline().get_c(io) else null;
    _ = try vat.sync(io);
    try testing.expectEqual(1, callee_impl.count);
    try testing.expect(!callee_impl.deferred.?.is_canceled());
    promise.deinit(io);
    _ = try vat.sync(io);
    if (c) |cap| {
        try testing.expect(!callee_impl.deferred.?.is_canceled());
        cap.raw.release(io);
        _ = try vat.sync(io);
    }
    try testing.expect(callee_impl.deferred.?.is_canceled());
    callee_impl.deferred.?.fail(io, .init(.failed, "canceled"));
    _ = try vat.sync(io);
}

/// `Rpc.TailCallCancelRace`: the caller cancels as the server makes its
/// tail call, from a deferred call. The callee is called once and canceled,
/// whichever comes first.
fn test_tail_call_cancel_race(driver: Driver) !void {
    const io = testing.io;
    var caller_impl: RacingTailCaller = .{};
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(TailCaller, &caller_impl));
    defer pair.deinit(io);
    const caller = try pair.bootstrap(io, TailCaller);
    defer caller.raw.release(io);
    var callee_impl: HangingTailCallee = .{};
    const callee = try pair.client.vat.local_client(io, rpc.Server.of(TailCallee, &callee_impl));
    var promise = try tail_foo(io, caller, callee);
    callee.release(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(0, callee_impl.count);
    // Unblock the server and at the same time cancel the client.
    const target: TailCallee.Client = .{ .raw = caller_impl.callee };
    var request = try target.foo(io);
    defer request.deinit(io); // Does nothing after `tail_call`.
    promise.deinit(io);
    caller_impl.deferred.?.tail_call(io, &request);
    caller_impl.callee.release(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, callee_impl.count);
    try testing.expect(callee_impl.deferred.?.is_canceled());
    callee_impl.deferred.?.fail(io, .init(.failed, "canceled"));
    try settle(io, &pair, 0);
}

/// A tail call back to the peer that asked goes with
/// `sendResultsTo.yourself`, and the answer returns `takeFromOtherQuestion`
/// naming it. The tail call's `Return` must then say `resultsSentElsewhere`,
/// as `rpc.c++` requires, and the question stays open for pipelined calls
/// until the answer is finished.
fn test_tail_call_redirects_to_the_caller(driver: Driver) !void {
    const io = testing.io;
    for ([_]bool{ false, true }) |sent_elsewhere| {
        var caller_impl: TestTailCallerImpl = .{ .io = io };
        var minter: Minter = undefined;
        try minter.init(io);
        defer minter.deinit();
        var raw: Raw = undefined;
        try raw.init(io, driver, rpc.Server.of(TailCaller, &caller_impl));
        defer raw.deinit(io);
        const bootstrap = try raw.bootstrap_export(io);
        try raw.send_call(io, &minter, .{
            .question = 1,
            .target = bootstrap,
            .interface_id = TailCaller.type_id,
            .method_id = TailCaller.Methods.foo.id,
            .caps = &.{.{ .sender_hosted = 5 }},
        });
        const tail = blk: {
            var m = try raw.next_kind(.call);
            defer m.deinit();
            const call = try (try m.get_root(rpc.wire.Message)).get_call();
            try testing.expectEqual(.yourself, call.get_send_results_to().which());
            try testing.expectEqual(5, (try call.get_target()).get_imported_cap());
            break :blk call.get_question_id();
        };
        {
            var m = try raw.next_return(1);
            defer m.deinit();
            const ret = try (try m.get_root(rpc.wire.Message)).get_return();
            try testing.expectEqual(tail, ret.get_take_from_other_question());
        }
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(tail);
        if (sent_elsewhere) ret.set_results_sent_elsewhere() else _ = try ret.init_results();
        try raw.send_message(io, &msg);
        if (!sent_elsewhere) {
            try raw.expect_violation(io, 9);
            continue;
        }
        // The answer's `Finish` ends the tail call too.
        try raw.send_finish(io, 1, false);
        var m = try raw.next_kind(.finish);
        defer m.deinit();
        const finish = try (try m.get_root(rpc.wire.Message)).get_finish();
        try testing.expectEqual(tail, finish.get_question_id());
        try testing.expect(!finish.get_release_result_caps());
    }
}

/// A `resultsSentElsewhere` for a question that was no tail call breaks
/// the protocol, as in `rpc.c++`.
fn test_results_sent_elsewhere_needs_a_tail_call(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    const client = try raw.node.vat.bootstrap(io, raw.session);
    defer client.release(io);
    try send_results_sent_elsewhere(&raw, io, try raw.next_bootstrap());
    try raw.expect_violation(io, 9);
}

/// A `Return` with `canceled` for a question still wanted breaks the
/// protocol: as in `rpc.c++`, only a question already finished may be
/// canceled.
fn test_false_canceled_return(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    const client = try raw.node.vat.bootstrap(io, raw.session);
    defer client.release(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(try raw.next_bootstrap());
    ret.set_canceled();
    try raw.send_message(io, &msg);
    try raw.expect_violation(io, 9);
}

fn test_method_throws_exception(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var p = try send_now(try client.throw_exception(io), io);
    defer p.deinit(io);
    try testing.expectError(error.Failed, p.wait(io));
    try testing.expectEqualStrings("test exception", p.failure().?.reason());
    // The connection survives.
    try settle(io, &pair, 0);
}

fn test_call_unimplemented_method(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);

    var p = try send_now(try client.get_enormous_string(io), io);
    defer p.deinit(io);
    try testing.expectError(error.Unimplemented, p.wait(io));
}

/// `TestCapDestructor` in `test-util.h`: records that its last reference is
/// gone.
const Destructor = struct {
    released: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    /// `TestCapDestructor` in `test-util.c++` answers `foo` as
    /// `TestInterfaceImpl` does.
    pub fn foo(self: *Destructor, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = self;
        const params = try call.params();
        if (params.get_i() != 123 or !params.get_j()) return error.Failed;
        try (try call.results()).set_x("foo");
    }

    pub fn release(self: *Destructor) void {
        self.released.store(true, .release);
    }
};

/// A vat serving one end of a TCP loopback connection, with the test
/// speaking the protocol by hand on the other end.
const Raw = struct {
    node: Node,
    actors: Io.Group = .init,
    connections: Io.Group = .init,
    stream: Io.net.Stream,
    /// One reader for the stream's life, so bytes it buffers are not lost.
    reader: Io.net.Stream.Reader,
    session: u16,
    read_buffer: [4096]u8 = undefined,
    write_buffer: [4096]u8 = undefined,
    /// Messages sent with `send_message`, for `sync`, and their bytes.
    frames_sent: u64 = 0,
    bytes_sent: u64 = 0,

    fn init(raw: *Raw, io: Io, driver: Driver, bootstrap: ?rpc.Server) !void {
        try raw.init_options(io, driver, bootstrap, Pair.options);
    }

    fn init_options(
        raw: *Raw,
        io: Io,
        driver: Driver,
        bootstrap: ?rpc.Server,
        options: rpc.Options,
    ) !void {
        raw.actors = .init;
        raw.connections = .init;
        raw.frames_sent = 0;
        raw.bytes_sent = 0;
        var o = options;
        o.bootstrap = bootstrap;
        try raw.node.start(io, driver, o, &raw.actors);
        errdefer raw.stop(io);
        try raw.connect(io);
    }

    /// Undoes `node.start`, for a test that starts the node itself.
    fn stop(raw: *Raw, io: Io) void {
        raw.node.stop(io);
        raw.connections.cancel(io);
        raw.actors.cancel(io);
        raw.node.deinit();
    }

    /// Opens a connection to the vat, as the hand-driven peer.
    fn connect(raw: *Raw, io: Io) !void {
        const a, const b = try loopback(io);
        // Each message goes at once, as from a vat: `Fuzzer.settle` waits for
        // them without reading, so no reply would carry the ACK Nagle waits for.
        rpc.no_delay(a);
        raw.stream = a;
        raw.reader = a.reader(io, &raw.read_buffer);
        raw.session = try raw.node.attach(io, &raw.connections, b);
    }

    fn deinit(raw: *Raw, io: Io) void {
        raw.stream.close(io);
        raw.stop(io);
    }

    /// Sends raw bytes, which `sync` does not count: they need not be one
    /// frame the vat accepts.
    fn send(raw: *Raw, io: Io, bytes: []const u8) !void {
        var w = raw.stream.writer(io, &raw.write_buffer);
        try w.interface.writeAll(bytes);
        try w.interface.flush();
    }

    fn send_message(raw: *Raw, io: Io, msg: *capnp.MessageBuilder) !void {
        var w = raw.stream.writer(io, &raw.write_buffer);
        try capnp.write_message(&w.interface, msg);
        try w.interface.flush();
        raw.frames_sent += 1;
        const n = msg.segment_count();
        raw.bytes_sent += std.mem.alignForward(u64, 4 + 4 * @as(u64, n), 8);
        for (0..n) |i| raw.bytes_sent += msg.segment(i).len;
    }

    /// A barrier: the vat has applied every command posted before,
    /// handled every message sent here, and has only `held` deferred calls.
    fn sync(raw: *Raw, io: Io, held: u32) !rpc.Vat.Usage {
        return settle_raw(io, &raw.node.vat, raw.frames_sent, held);
    }

    /// The next message from the vat, or null once it closed the connection.
    fn next(raw: *Raw) !?capnp.Message {
        const options: capnp.ReaderOptions = .{};
        return capnp.read_message(testing.allocator, &raw.reader.interface, options) catch |err| {
            return switch (err) {
                // A vat that ends a connection can cut a frame.
                error.EndOfStream, error.TruncatedMessage, error.ReadFailed => null,
                else => err,
            };
        };
    }

    fn send_bootstrap(raw: *Raw, io: Io, question: u32) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(question);
        try raw.send_message(io, &msg);
    }

    /// Bootstraps the vat as question 0 and returns the export id it gives.
    fn bootstrap_export(raw: *Raw, io: Io) !u32 {
        try raw.send_bootstrap(io, 0);
        return raw.return_export(0);
    }

    /// Skips messages up to the `Return` for `answer`, and returns the one
    /// export id its results hold.
    fn return_export(raw: *Raw, answer: u32) !u32 {
        var reply = try raw.next_return(answer);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        const caps = try (try ret.get_results()).get_cap_table();
        try testing.expectEqual(1, caps.len());
        return caps.get(0).get_sender_hosted();
    }

    /// Skips messages up to the `Return` for `answer`.
    fn next_return(raw: *Raw, answer: u32) !capnp.Message {
        while (true) {
            var m = (try raw.next()) orelse return error.ConnectionClosed;
            const root = try m.get_root(rpc.wire.Message);
            if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == answer) {
                return m;
            }
            m.deinit();
        }
    }

    fn send_finish(raw: *Raw, io: Io, question: u32, release: bool) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const finish = try (try msg.init_root(rpc.wire.Message)).init_finish();
        finish.set_question_id(question);
        finish.set_release_result_caps(release);
        try raw.send_message(io, &msg);
    }

    /// Sends a call on export `target` whose params are a struct with one
    /// capability pointer for each of `caps`, in order.
    fn send_call(raw: *Raw, io: Io, minter: *Minter, call: CallSpec) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        var buffer: [64]rpc.Client = undefined;
        var table: capnp.CapTable = .{ .clients = &buffer };
        msg.set_cap_table(&table);
        defer for (table.items()) |c| c.release(io);
        const c = try (try msg.init_root(rpc.wire.Message)).init_call();
        c.set_question_id(call.question);
        c.set_interface_id(call.interface_id);
        c.set_method_id(call.method_id);
        const target = try c.init_target();
        if (call.promised) |question| {
            const pa = try target.init_promised_answer();
            pa.set_question_id(question);
            if (call.promised_field) |field| {
                (try pa.init_transform(1)).get(0).set_get_pointer_field(field);
            }
        } else {
            target.set_imported_cap(call.target);
        }
        if (call.yourself) c.get_send_results_to().set_yourself();
        if (call.third_party) _ = c.get_send_results_to().get_third_party();
        const params = try c.init_params();
        const content = try params.get_content().init_struct(0, @intCast(call.caps.len));
        for (call.caps, 0..) |_, i| {
            try content.get_pointer(@intCast(i)).set_capability(minter.client);
        }
        const descriptors = try params.init_cap_table(@intCast(call.caps.len));
        for (call.caps, 0..) |cap, i| {
            const d = descriptors.get(@intCast(i));
            switch (cap) {
                .sender_hosted => |id| d.set_sender_hosted(id),
                .sender_promise => |id| d.set_sender_promise(id),
                .receiver_answer => |q| (try d.init_receiver_answer()).set_question_id(q),
                .receiver_answer_field => |a| {
                    const pa = try d.init_receiver_answer();
                    pa.set_question_id(a.question);
                    (try pa.init_transform(1)).get(0).set_get_pointer_field(a.field);
                },
                .receiver_hosted => |id| d.set_receiver_hosted(id),
            }
        }
        try raw.send_message(io, &msg);
    }

    /// Sends a `Resolve` of promise `id` to the capability `to`, or to an
    /// exception when `to` is null.
    fn send_resolve(raw: *Raw, io: Io, id: u32, to: ?Descriptor) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        var r = try (try msg.init_root(rpc.wire.Message)).init_resolve();
        r.set_promise_id(id);
        if (to) |d| switch (d) {
            .sender_hosted => |e| (try r.init_cap()).set_sender_hosted(e),
            .sender_promise => |e| (try r.init_cap()).set_sender_promise(e),
            .receiver_hosted => |e| (try r.init_cap()).set_receiver_hosted(e),
            .receiver_answer => |q| {
                (try (try r.init_cap()).init_receiver_answer()).set_question_id(q);
            },
        } else {
            try (try r.init_exception()).set_reason("broken");
        }
        try raw.send_message(io, &msg);
    }

    /// Answers question `question` with a struct whose pointer fields hold
    /// `caps`, in order.
    fn send_return_caps(
        raw: *Raw,
        io: Io,
        minter: *Minter,
        question: u32,
        caps: []const Descriptor,
    ) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        var buffer: [64]rpc.Client = undefined;
        var table: capnp.CapTable = .{ .clients = &buffer };
        msg.set_cap_table(&table);
        defer for (table.items()) |c| c.release(io);
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(question);
        // As `rpc.c++` sends it: the peer releases param caps itself.
        ret.set_release_param_caps(false);
        const results = try ret.init_results();
        const content = try results.get_content().init_struct(0, @intCast(caps.len));
        const descriptors = try results.init_cap_table(@intCast(caps.len));
        for (caps, 0..) |cap, i| {
            try content.get_pointer(@intCast(i)).set_capability(minter.client);
            const d = descriptors.get(@intCast(i));
            switch (cap) {
                .sender_hosted => |id| d.set_sender_hosted(id),
                .sender_promise => |id| d.set_sender_promise(id),
                .receiver_hosted => |id| d.set_receiver_hosted(id),
                .receiver_answer => |q| (try d.init_receiver_answer()).set_question_id(q),
            }
        }
        try raw.send_message(io, &msg);
    }

    /// Answers question `question` with the one capability `cap`.
    fn send_return_cap(raw: *Raw, io: Io, minter: *Minter, question: u32, cap: Descriptor) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        var buffer: [1]rpc.Client = undefined;
        var table: capnp.CapTable = .{ .clients = &buffer };
        msg.set_cap_table(&table);
        defer for (table.items()) |c| c.release(io);
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(question);
        // As `rpc.c++` sends it: the peer releases param caps itself.
        ret.set_release_param_caps(false);
        const results = try ret.init_results();
        try results.get_content().set_capability(minter.client);
        const d = (try results.init_cap_table(1)).get(0);
        switch (cap) {
            .sender_hosted => |id| d.set_sender_hosted(id),
            .sender_promise => |id| d.set_sender_promise(id),
            .receiver_hosted => |id| d.set_receiver_hosted(id),
            .receiver_answer => |q| (try d.init_receiver_answer()).set_question_id(q),
        }
        try raw.send_message(io, &msg);
    }

    /// Skips messages up to the next one of kind `which`.
    fn next_kind(raw: *Raw, which: rpc.wire.Message.Which) !capnp.Message {
        while (true) {
            var m = (try raw.next()) orelse return error.ConnectionClosed;
            if ((try m.get_root(rpc.wire.Message)).which() == which) return m;
            m.deinit();
        }
    }

    /// Sends a `Disembargo` with sender loopback `id` to the results of
    /// `question`, or reflects `id` to export `target` as a receiver
    /// loopback.
    fn send_disembargo(raw: *Raw, io: Io, to: union(enum) {
        sender_loopback: struct { question: u32, id: u32 },
        receiver_loopback: struct { target: u32, id: u32 },
    }) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const d = try (try msg.init_root(rpc.wire.Message)).init_disembargo();
        const target = try d.init_target();
        switch (to) {
            .sender_loopback => |l| {
                (try target.init_promised_answer()).set_question_id(l.question);
                d.get_context().set_sender_loopback(l.id);
            },
            .receiver_loopback => |l| {
                target.set_imported_cap(l.target);
                d.get_context().set_receiver_loopback(l.id);
            },
        }
        try raw.send_message(io, &msg);
    }

    /// Waits for the vat's next `Call` and returns its question id.
    fn next_call(raw: *Raw) !u32 {
        while (true) {
            var m = (try raw.next()) orelse return error.ConnectionClosed;
            defer m.deinit();
            const root = try m.get_root(rpc.wire.Message);
            if (root.which() == .call) return (try root.get_call()).get_question_id();
        }
    }

    /// Waits for the vat's next `Bootstrap` and returns its question id.
    fn next_bootstrap(raw: *Raw) !u32 {
        while (true) {
            var m = (try raw.next()) orelse return error.ConnectionClosed;
            defer m.deinit();
            const root = try m.get_root(rpc.wire.Message);
            if (root.which() == .bootstrap) return (try root.get_bootstrap()).get_question_id();
        }
    }

    /// Expects the vat to abort the connection for a protocol violation the
    /// test just sent. A probe `Bootstrap` behind it would get its `Return`
    /// if the vat let the violation pass, which fails the test instead of
    /// hanging it.
    fn expect_violation(raw: *Raw, io: Io, probe: u32) !void {
        // The vat may have closed the connection already.
        raw.send_bootstrap(io, probe) catch {};
        while (try raw.next()) |m| {
            var reply = m;
            defer reply.deinit();
            const root = try reply.get_root(rpc.wire.Message);
            switch (root.which()) {
                .abort => {
                    try testing.expectEqual(null, try raw.next());
                    return;
                },
                .@"return" => if ((try root.get_return()).get_answer_id() == probe) {
                    return error.ViolationAccepted;
                },
                else => {},
            }
        }
        return error.ClosedWithoutAbort;
    }
};

const CallSpec = struct {
    question: u32,
    target: u32,
    interface_id: u64,
    method_id: u16,
    caps: []const union(enum) {
        sender_hosted: u32,
        sender_promise: u32,
        /// The results of one of the vat's answers, with no transform.
        receiver_answer: u32,
        /// Pointer field `field` of the results of one of its answers.
        receiver_answer_field: struct { question: u32, field: u16 },
        receiver_hosted: u32,
    } = &.{},
    yourself: bool = false,
    /// Results to a third party, which the vat does not support.
    third_party: bool = false,
    /// Targets this question's results instead of `target`: their pointer
    /// field `promised_field`, or the whole content when that is null.
    promised: ?u32 = null,
    promised_field: ?u16 = 0,
};

/// A capability in a hand-built message. `receiver_answer` names the
/// results of one of the vat's answers, with no transform.
const Descriptor = union(enum) {
    sender_hosted: u32,
    sender_promise: u32,
    receiver_hosted: u32,
    receiver_answer: u32,
};

/// A vat no actor runs, for minting a client to put in a hand-built
/// message: only its cap table's descriptors reach the peer.
const Minter = struct {
    vat: rpc.Vat,
    impl: TestInterfaceImpl,
    count: Counter = .init(0),
    client: rpc.Client,

    fn init(m: *Minter, io: Io) !void {
        try m.vat.init(testing.allocator, io, Pair.options);
        m.count = .init(0);
        m.impl = .{ .call_count = &m.count };
        m.client = try m.vat.local_client(io, rpc.Server.of(TestInterface, &m.impl));
    }

    fn deinit(m: *Minter) void {
        m.vat.deinit();
    }
};

/// The vat answers a protocol violation with `Abort`, then closes.
fn expect_abort(raw: *Raw) !void {
    var reply = (try raw.next()) orelse return error.TestUnexpectedResult;
    defer reply.deinit();
    const root = try reply.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.abort, root.which());
    try testing.expectEqual(null, try raw.next());
}

/// What `Options.on_session` was told, read after a barrier.
const SessionEvents = struct {
    events: [8]rpc.SessionEvent = undefined,
    count: u32 = 0,

    fn record(context: *anyopaque, event: rpc.SessionEvent) void {
        const self: *SessionEvents = @ptrCast(@alignCast(context));
        self.events[self.count] = event;
        self.count += 1;
    }

    fn expect(self: *const SessionEvents, i: u32, event: anytype, side: rpc.Side) !void {
        try testing.expectEqual(event, self.events[i].event);
        try testing.expectEqual(side, self.events[i].side);
    }
};

/// Metrics and the session hook see a peer's session open, carry frames
/// both ways, empty its queue once it read everything, and end, by the
/// side that sent the `Abort`.
fn test_metrics(driver: Driver, remote: bool) !void {
    const io = testing.io;
    var events: SessionEvents = .{};
    var options = Pair.options;
    options.on_session = .{ .context = &events, .call = SessionEvents.record };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    try raw.send_bootstrap(io, 0);
    var reply = try raw.next_return(0);
    reply.deinit();
    while ((try vat.metrics(io)).queued_messages > 0) try io.sleep(.fromMilliseconds(1), .awake);
    const m = try vat.metrics(io);
    try testing.expectEqual(1, m.sessions_accepted);
    try testing.expectEqual(1, m.sessions_open);
    try testing.expectEqual(0, m.queued_bytes);
    try testing.expectEqual(0, m.questions_in_flight);
    try testing.expectEqual(0, m.answers_in_flight);
    // The bootstrap's answer, an exception, waits for its `Finish`.
    try testing.expectEqual(1, m.answers_held);
    try testing.expect(m.slots_in_use <= 1);
    try testing.expectEqual((try vat.sync(io)).slots, m.slots_in_use);
    const u = try vat.session_usage(io, raw.session);
    try testing.expectEqual(1, u.messages_in);
    try testing.expectEqual(raw.bytes_sent, u.bytes_in);
    try testing.expectEqual(1, u.messages_out);
    try testing.expect(u.bytes_out > 0);
    try testing.expectEqual(0, u.queued_messages);
    try testing.expectEqual(0, u.queued_bytes);
    // A question to the peer, which it never answers.
    const peer = try vat.bootstrap(io, raw.session);
    try testing.expectEqual(1, (try vat.metrics(io)).questions_in_flight);
    peer.release(io);
    if (remote) {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const abort = try (try msg.init_root(rpc.wire.Message)).init_abort();
        abort.set_type(.overloaded);
        try abort.set_reason("going");
        try raw.send_message(io, &msg);
    } else {
        // A `Return` to a question that was never asked.
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(1234);
        ret.set_canceled();
        try raw.send_message(io, &msg);
    }
    try drain(&raw);
    while ((try vat.metrics(io)).sessions_open > 0 or events.count < 3) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const after = try vat.metrics(io);
    const side: rpc.Side = if (remote) .remote else .local;
    const kind: rpc.wire.Exception.Type = if (remote) .overloaded else .failed;
    try testing.expectEqual(1, after.aborted(side, kind));
    var aborts: u64 = 0;
    for (after.aborts) |by_kind| for (by_kind) |n| {
        aborts += n;
    };
    try testing.expectEqual(1, aborts);
    // The session's slots all went back.
    try testing.expectEqual(0, after.slots_in_use);
    try testing.expectEqual(3, events.count);
    try events.expect(0, .open, .local);
    try events.expect(1, .abort, side);
    // Kept past the hook.
    const reason = events.events[1].reason.?;
    try testing.expectEqual(kind, reason.kind);
    if (remote) try testing.expectEqualStrings("going", reason.reason());
    try events.expect(2, .close, .local);
}

test "metrics and the session hook follow a session" {
    for (drivers) |driver| {
        try test_metrics(driver, false);
        try test_metrics(driver, true);
    }
}

/// Holds back a std.Io connection's `.closed` until the shutdown closed
/// the inbox, which it otherwise often reaches first.
fn delay_closed(io: Io) void {
    io.sleep(.fromMilliseconds(20), .awake) catch {};
}

/// A vat shuts down with a peer still connected: the session hook is told
/// the session closed, on every driver, as a hook that frees what it made
/// at `open` needs.
fn test_hook_close_at_shutdown(driver: Driver) !void {
    const io = testing.io;
    rpc.IoDriver.test_before_closed = delay_closed;
    defer rpc.IoDriver.test_before_closed = null;
    var events: SessionEvents = .{};
    var options = Pair.options;
    options.on_session = .{ .context = &events, .call = SessionEvents.record };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    try raw.send_bootstrap(io, 0);
    var reply = try raw.next_return(0);
    reply.deinit();
    if (builtin.os.tag == .linux and driver == .uring) {
        raw.node.uring.shutdown(io);
    } else rpc.IoDriver.shutdown(&raw.node.vat, io);
    try raw.actors.await(io);
    raw.deinit(io);
    try testing.expectEqual(3, events.count);
    try events.expect(0, .open, .local);
    try events.expect(1, .abort, .local);
    try events.expect(2, .close, .local);
}

test "the session hook is told a session closed at shutdown" {
    for (drivers) |driver| try test_hook_close_at_shutdown(driver);
}

test "metrics count no answers of a session torn down while its call runs" {
    // A peer aborts while its call runs, and keeps its end of the connection
    // open, so the session is torn down but its driver has not freed it.
    const io = testing.io;
    var foo: HoldFoo = .{};
    var options = Pair.options;
    options.bootstrap = rpc.Server.of(TestInterface, &foo);
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, options);
    defer vat.deinit();
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    var d: HandDriver = .{ .vat = &vat, .session = try vat.session_take(io), .stream = b, .reader = undefined };
    d.reader = b.reader(io, &d.read_buffer);
    vat.apply(.{ .open = .{ .session = d.session } });
    var peer: Raw = .{ .node = undefined, .stream = a, .reader = undefined, .session = d.session };
    peer.reader = a.reader(io, &peer.read_buffer);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try peer.send_bootstrap(io, 0);
    try d.read(io);
    try d.write(io, false, 64);
    const target = try peer.return_export(0);
    try peer.send_finish(io, 0, false);
    try d.read(io);
    try send_foo(&peer, io, &minter, 1, target);
    try d.read(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const abort = try (try msg.init_root(rpc.wire.Message)).init_abort();
    abort.set_type(.failed);
    try abort.set_reason("bye");
    try peer.send_message(io, &msg);
    try d.read(io);
    var done: std.atomic.Value(bool) = .init(false);
    var task = try io.concurrent(metrics_into, .{ &vat, io, &done });
    while (!done.load(.acquire)) {
        try io.sleep(.fromMilliseconds(1), .awake);
        d.step(io);
    }
    const m = try task.await(io);
    try testing.expectEqual(0, m.sessions_open);
    try testing.expectEqual(0, m.answers_in_flight);
    try testing.expectEqual(0, m.answers_held);
    foo.end(io, 1);
    d.step(io);
}

fn metrics_into(vat: *rpc.Vat, io: Io, done: *std.atomic.Value(bool)) rpc.Error!rpc.Metrics {
    defer done.store(true, .release);
    return vat.metrics(io);
}

/// Sends a stream call from `Options.on_session` once a session closes.
const StreamingHook = struct {
    io: Io,
    target: ?rpc.Client = null,
    sent: std.atomic.Value(bool) = .init(false),

    fn call(context: *anyopaque, event: rpc.SessionEvent) void {
        const self: *StreamingHook = @ptrCast(@alignCast(context));
        if (event.event != .close) return;
        const target: Streaming.Client = .{ .raw = self.target.? };
        var request = target.do_stream_i(self.io) catch return;
        const params = request.params() catch return request.deinit(self.io);
        params.set_i(5);
        request.send_stream(self.io) catch return;
        self.sent.store(true, .release);
    }
};

/// The session hook runs as a server method does: a stream call it sends
/// to a server of the same vat returns once queued, where waiting for its
/// window would wait for the actor running the hook.
fn test_session_hook_calls(driver: Driver) !void {
    const io = testing.io;
    var hook: StreamingHook = .{ .io = io };
    var options = Pair.options;
    options.on_session = .{ .context = &hook, .call = StreamingHook.call };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var sink: TestStreamingImpl = .{};
    const target = try vat.local_client(io, rpc.Server.of(Streaming, &sink));
    defer target.release(io);
    hook.target = target;
    raw.stream.shutdown(io, .both) catch {};
    for (0..2000) |_| {
        if (hook.sent.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.HookStuck;
    try wait_running(io, vat, &sink);
    sink.fulfill(io);
    _ = try vat.sync(io);
    try testing.expectEqual(5, sink.i_sum);
}

test "the session hook may send calls, as a server method may" {
    for (drivers) |driver| try test_session_hook_calls(driver);
}

fn test_abort(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);

    // A Return to a question that was never asked.
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(1234);
    ret.set_canceled();
    try raw.send_message(io, &msg);
    try expect_abort(&raw);
}

fn drain(raw: *Raw) !void {
    while (try raw.next()) |m| {
        var reply = m;
        reply.deinit();
    }
}

fn test_untrusted_peer_too_many_segments(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);

    // A segment table claiming 1000 segments, over the per-frame limit.
    var header: [8]u8 = @splat(0);
    std.mem.writeInt(u32, header[0..4], 999, .little);
    try raw.send(io, &header);
    // The vat drops a connection whose framing it cannot trust.
    try drain(&raw);
}

fn test_untrusted_peer_frame_larger_than_a_slot(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);

    var header: [8]u8 = @splat(0);
    std.mem.writeInt(u32, header[4..8], Pair.options.message_bytes_max / 8 + 1, .little);
    try raw.send(io, &header);
    try drain(&raw);
}

/// `Finish` with `releaseResultCaps` drops what the `Return` exported, as
/// `rpc.c++` does; without it, the caps stay the peer's to release.
fn test_finish_releases_result_caps(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    for ([_]bool{ false, true }) |release| {
        var raw: Raw = undefined;
        try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
        defer raw.deinit(io);
        const id = try raw.bootstrap_export(io);
        try raw.send_finish(io, 0, release);

        var release_msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer release_msg.deinit();
        const rel = try (try release_msg.init_root(rpc.wire.Message)).init_release();
        rel.set_id(id);
        rel.set_reference_count(1);
        try raw.send_message(io, &release_msg);

        if (release) {
            // The export is gone, so releasing it again breaks the protocol.
            try raw.expect_violation(io, 1);
        } else {
            // The release was valid: the session survives it and still
            // answers.
            try raw.send_bootstrap(io, 1);
            var answer = try raw.next_return(1);
            answer.deinit();
        }
    }
}

fn test_untrusted_peer_call_to_an_unknown_import(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const call = try (try msg.init_root(rpc.wire.Message)).init_call();
    call.set_question_id(0);
    call.set_interface_id(TestInterface.type_id);
    (try call.init_target()).set_imported_cap(77);
    _ = try call.init_params();
    try raw.send_message(io, &msg);

    // An unknown import is a protocol error in C++: the vat aborts.
    try expect_abort(&raw);
}

fn test_untrusted_peer_release_of_an_unknown_export(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);

    // Releasing no references releases nothing, even of an id never
    // exported; releasing one of it is a protocol error.
    for ([_]u32{ 0, 1 }) |count| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const release = try (try msg.init_root(rpc.wire.Message)).init_release();
        release.set_id(5);
        release.set_reference_count(count);
        try raw.send_message(io, &msg);
    }
    try expect_abort(&raw);
}

const MoreStuff = t.TestMoreStuff;

/// A `TestMoreStuff` vat driven by hand: its bootstrap export, and the
/// minter for capabilities the test sends it.
const RawMoreStuff = struct {
    raw: Raw,
    impl: TestMoreStuffImpl,
    count: Counter,
    minter: Minter,
    bootstrap: u32,

    fn init(r: *RawMoreStuff, io: Io, driver: Driver, options: rpc.Options) !void {
        r.count = .init(0);
        r.impl = .{ .io = io, .call_count = &r.count };
        try r.minter.init(io);
        errdefer r.minter.deinit();
        const server = rpc.Server.of(MoreStuff, &r.impl);
        try r.raw.init_options(io, driver, server, options);
        r.impl.vat = &r.raw.node.vat;
        r.bootstrap = try r.raw.bootstrap_export(io);
    }

    fn deinit(r: *RawMoreStuff, io: Io) void {
        r.impl.deinit();
        r.raw.deinit(io);
        r.minter.deinit();
    }

    /// A second hand-driven connection to the same vat. Only its stream
    /// and reader are used.
    fn second(r: *RawMoreStuff, io: Io) !*Raw {
        const b = try testing.allocator.create(Raw);
        errdefer testing.allocator.destroy(b);
        b.* = .{
            .node = undefined,
            .stream = undefined,
            .reader = undefined,
            .session = undefined,
        };
        const b_stream, const vat_stream = try loopback(io);
        b.stream = b_stream;
        b.reader = b_stream.reader(io, &b.read_buffer);
        b.session = try r.raw.node.attach(io, &r.raw.connections, vat_stream);
        return b;
    }

    fn second_end(_: *RawMoreStuff, io: Io, b: *Raw) void {
        b.stream.close(io);
        testing.allocator.destroy(b);
    }

    fn call(r: *RawMoreStuff, io: Io, spec: CallSpec) !void {
        var s = spec;
        s.target = r.bootstrap;
        try r.raw.send_call(io, &r.minter, s);
    }
};

/// A task released an import's last reference, and before it queued the
/// node the peer sent the import again and the actor revived it, then
/// dropped it again and freed it. The task then queued a freed node, which
/// crashed the actor. The test runs the two halves of `client_release`
/// with the actor's work in between, as the race does.
fn test_release_races_a_revive(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    const vat = &r.raw.node.vat;
    const before = try r.raw.sync(io, 0);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var held = try r.raw.next_return(1);
    held.deinit();
    try r.raw.send_finish(io, 1, false);
    _ = try r.raw.sync(io, 0);
    // The server's copy is now the import's only reference.
    const client = r.impl.held;
    r.impl.held = .{};
    try testing.expect(vat.client_release_ref(client));
    // The actor revives the import for the echo, and frees it once the
    // echo is finished.
    try r.call(io, .{
        .question = 2,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(2);
    echoed.deinit();
    try r.raw.send_finish(io, 2, false);
    _ = try r.raw.sync(io, 0);
    vat.client_queue_drop(io, client.index);
    const after = try r.raw.sync(io, 0);
    try testing.expectEqual(before.clients, after.clients);
    // Both references the peer sent come back in one `Release`.
    while (true) {
        var m = (try r.raw.next()) orelse return error.TestUnexpectedResult;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .release) continue;
        const release = try root.get_release();
        try testing.expectEqual(7, release.get_id());
        try testing.expectEqual(2, release.get_reference_count());
        break;
    }
}

/// P11: every `receiverAnswer` a peer sends makes a node, and nodes came
/// from one pool for the whole vat, so one peer's deferred call could hold
/// most of it and starve other connections and local tasks. A session's
/// messages now make at most its share; past it, the message fails.
fn test_peer_cannot_take_the_node_pool(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    const vat = &r.raw.node.vat;
    const before = try r.raw.sync(io, 0);
    // More pipelines on the open bootstrap answer than the session's share
    // of nodes, all in one call that would hold them while deferred.
    const share = Pair.options.caps_max + 2 * @as(u32, Pair.options.calls_max);
    var caps: [64]@typeInfo(@FieldType(CallSpec, "caps")).pointer.child = undefined;
    comptime assert(caps.len <= Pair.options.caps_per_message_max);
    @memset(&caps, .{ .receiver_answer = 0 });
    try testing.expect(caps.len > share);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.never_return.id,
        .caps = &caps,
    });
    // The call fails rather than defer holding the nodes.
    const after = try r.raw.sync(io, 0);
    try testing.expect(after.clients <= before.clients + share);
    try testing.expectEqual(null, r.impl.never);
    var reply = try r.raw.next_return(1);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
    // Local tasks and other connections still get nodes.
    const local = try vat.local_client(io, rpc.Server.of(TestInterface, &r.minter.impl));
    local.release(io);
    const b = try r.second(io);
    defer r.second_end(io, b);
    _ = try b.bootstrap_export(io);
}

/// Nodes a closed session's messages made, kept alive by local code,
/// still count against what peers may hold in all: a peer that reconnects
/// cannot get past its share that way.
fn test_orphaned_nodes_count_against_peers(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    const share = options.caps_max + 2 * @as(u32, options.calls_max);
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    const vat = &r.raw.node.vat;
    // The first connection's deferred call holds most of its share.
    const held_count = 40;
    var held: [held_count]@typeInfo(@FieldType(CallSpec, "caps")).pointer.child = undefined;
    @memset(&held, .{ .receiver_answer = 0 });
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.never_return.id,
        .caps = &held,
    });
    _ = try r.raw.sync(io, 1);
    try testing.expect(r.impl.never != null);
    r.raw.stream.close(io);
    while ((try vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);

    // The next connection has only what the orphans left.
    try r.raw.connect(io);
    r.bootstrap = try r.raw.bootstrap_export(io);
    for ([_]u32{ share - held_count + 1, share - held_count }, [_]bool{ false, true }, 1..) |n, ok, q| {
        var caps: [64]@typeInfo(@FieldType(CallSpec, "caps")).pointer.child = undefined;
        @memset(&caps, .{ .receiver_answer = 0 });
        try r.call(io, .{
            .question = @intCast(q),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.hold.id,
            .caps = caps[0..n],
        });
        var reply = try r.raw.next_return(@intCast(q));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(ok, ret.which() == .results);
        try r.raw.send_finish(io, @intCast(q), false);
    }
    r.impl.never.?.fail(io, .init(.failed, "done"));
    r.impl.never = null;
}

/// Review blocker 1: a `Resolve` must not resolve a promise to itself, nor
/// resolve an import that is not a promise (`rpc.c++` aborts on both).
fn test_resolve_to_itself_or_of_a_non_promise(driver: Driver) !void {
    const io = testing.io;
    for ([_]bool{ true, false }) |promise| {
        var r: RawMoreStuff = undefined;
        try r.init(io, driver, Pair.options);
        defer r.deinit(io);
        // The vat holds import 5, a promise or not.
        try r.call(io, .{
            .question = 1,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.hold.id,
            .caps = &.{if (promise) .{ .sender_promise = 5 } else .{ .sender_hosted = 5 }},
        });
        var held = try r.raw.next_return(1);
        held.deinit();
        try r.raw.send_resolve(io, 5, if (promise) .{ .sender_hosted = 5 } else null);
        if (promise) {
            // Calling the self-forward must not loop forever.
            try r.call(io, .{
                .question = 2,
                .target = 0,
                .interface_id = MoreStuff.type_id,
                .method_id = MoreStuff.Methods.call_held.id,
            });
        }
        try r.raw.expect_violation(io, 9);
    }
}

/// Review blocker 2, as `rpc.c++` rules: `takeFromOtherQuestion` may only
/// name an answer whose results stay here (`sendResultsTo.yourself`), once,
/// though it may still be running.
fn test_take_from_other_question_names_an_untaken_redirect(driver: Driver) !void {
    const io = testing.io;
    for ([_]bool{ false, true }) |yourself| {
        var r: RawMoreStuff = undefined;
        try r.init(io, driver, Pair.options);
        defer r.deinit(io);
        defer if (r.impl.never) |*d| d.fail(io, .init(.failed, "test over"));
        // Answer 1 never finishes.
        try r.call(io, .{
            .question = 1,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.never_return.id,
            .yourself = yourself,
        });
        const vat = &r.raw.node.vat;
        var questions: [2]u32 = undefined;
        var clients: [2]rpc.Client = undefined;
        for (&questions, &clients) |*q, *c| {
            c.* = try vat.bootstrap(io, r.raw.session);
            q.* = try r.raw.next_bootstrap();
        }
        defer for (clients) |c| c.release(io);
        for (questions, 0..) |question, i| {
            var msg: capnp.MessageBuilder = try .init(testing.allocator);
            defer msg.deinit();
            const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
            ret.set_answer_id(question);
            ret.set_take_from_other_question(1);
            try r.raw.send_message(io, &msg);
            if (!yourself or i == 1) break;
            // The first take of a redirect is fine.
            try r.raw.send_bootstrap(io, 9);
            var reply = try r.raw.next_return(9);
            reply.deinit();
        }
        try r.raw.expect_violation(io, 10);
    }
}

/// Calls refused `overloaded` keep no answer, but as in `rpc.c++`, where a
/// call that failed keeps its exception for what was pipelined on it: a
/// call pipelined on a refused one fails `overloaded` too, and a refused
/// tail call is answered `resultsSentElsewhere`, so the question that
/// takes its results fails instead of the connection. A `Return` that
/// names the refused call not redirected (`name_caller`) breaks the
/// protocol, as in `rpc.c++`. The tail call reuses the id of a call refused
/// just before it, as a C++ peer may: only the latest refusal counts.
fn test_refused_calls_fail_what_depends_on_them(driver: Driver, name_caller: bool) !void {
    const io = testing.io;
    var options = Pair.options;
    options.answers_shared_max = 3;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    // The bootstrap's answer and these fill the session's answers.
    const kept = rpc.Vat.answers_per_session_max(options);
    for (1..kept) |q| try echo_call(io, &r, @intCast(q), null, 7);
    for (1..kept) |q| {
        var reply = try r.raw.next_return(@intCast(q));
        reply.deinit();
    }
    const tail = kept;
    try echo_call(io, &r, tail, null, null);
    {
        var reply = try r.raw.next_return(tail);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.exception, ret.which());
        try testing.expect(ret.get_no_finish_needed());
    }
    try r.call(io, .{
        .question = tail,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
        .yourself = true,
    });
    {
        var reply = try r.raw.next_return(tail);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.results_sent_elsewhere, ret.which());
    }
    const refused = kept + 1;
    try echo_call(io, &r, refused, null, 7);
    {
        var reply = try r.raw.next_return(refused);
        reply.deinit();
    }
    // Room for one more, pipelined on the refused call.
    try r.raw.send_finish(io, 1, true);
    try echo_call(io, &r, refused + 1, refused, null);
    {
        var reply = try r.raw.next_return(refused + 1);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.exception, ret.which());
        try testing.expect(!ret.get_no_finish_needed());
        const e = try ret.get_exception();
        try testing.expectEqual(.overloaded, e.get_type());
        try testing.expectEqualStrings("too many answers kept", try e.get_reason());
    }
    try r.raw.send_finish(io, refused + 1, false);
    // The vat's own question takes the refused tail call's results.
    const vat = &r.raw.node.vat;
    const client = try vat.bootstrap(io, r.raw.session);
    defer client.release(io);
    const question = try r.raw.next_bootstrap();
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    ret.set_take_from_other_question(if (name_caller) refused else tail);
    try r.raw.send_message(io, &msg);
    if (name_caller) return r.raw.expect_violation(io, 50);
    // A call pipelined on the taken tail call still fails as it did.
    try echo_call(io, &r, refused + 2, tail, null);
    {
        var reply = try r.raw.next_return(refused + 2);
        defer reply.deinit();
        const e = try (try (try reply.get_root(rpc.wire.Message)).get_return()).get_exception();
        try testing.expectEqual(.overloaded, e.get_type());
    }
    try r.raw.send_finish(io, refused + 2, false);
    try r.raw.send_bootstrap(io, 50);
    var reply = try r.raw.next_return(50);
    reply.deinit();
    try testing.expectEqual(1, (try vat.sync(io)).sessions);
    // A tail call's results go to one question: taking them again breaks
    // the protocol, as in `rpc.c++`.
    const again = try vat.bootstrap(io, r.raw.session);
    defer again.release(io);
    ret.set_answer_id(try r.raw.next_bootstrap());
    try r.raw.send_message(io, &msg);
    try r.raw.expect_violation(io, 51);
}

/// A peer passes `echo` a capability in that call's own answer, to which
/// it tail-calls. The capability is broken, as in `rpc.c++`, so the tail
/// call fails and nothing is left held, where it once queued on itself.
fn test_tail_call_to_its_own_pipeline(driver: Driver) !void {
    const io = testing.io;
    for ([_]bool{ false, true }) |field| {
        var r: RawMoreStuff = undefined;
        try r.init(io, driver, Pair.options);
        defer r.deinit(io);
        r.impl.echo_mode = .tail;
        try r.call(io, .{
            .question = 1,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = if (field)
                &.{.{ .receiver_answer_field = .{ .question = 1, .field = 0 } }}
            else
                &.{.{ .receiver_answer = 1 }},
        });
        var m = try r.raw.next_return(1);
        defer m.deinit();
        const ret = try (try m.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.exception, ret.which());
        try testing.expectEqualStrings(
            "pipeline on a call that returned no capabilities or was finished",
            try (try ret.get_exception()).get_reason(),
        );
        try expect_freed_on_disconnect(io, &r);
    }
}

/// A peer must not redirect a tail call back to the call that made it: the
/// two would wait for each other forever, and hold each other.
fn test_take_from_other_question_cannot_close_a_cycle(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    r.impl.echo_mode = .tail;
    // `echo` tail-calls this peer's capability 7, with its results to go
    // where the call's went: back here.
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
        .yourself = true,
    });
    const tail = try r.raw.next_call();
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(tail);
    ret.set_take_from_other_question(1);
    try r.raw.send_message(io, &msg);
    try r.raw.expect_violation(io, 9);
    try expect_freed_on_disconnect(io, &r);
}

/// Review blocker 3: a question that got its `Return` before the connection
/// ended must not name a question of the next connection on that session.
fn test_returned_question_outlives_its_session(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);

    const client = try raw.node.vat.bootstrap(io, raw.session);
    const question = try raw.next_bootstrap();
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    _ = try ret.init_results();
    try raw.send_message(io, &msg);
    // A round trip, so the vat has the return before the connection ends.
    try raw.send_bootstrap(io, 0);
    var probe = try raw.next_return(0);
    probe.deinit();

    // The next connection reuses the session once the first is gone.
    raw.stream.close(io);
    try raw.connect(io);
    // Dropping the promise of the old question must not touch the new
    // session's questions.
    client.release(io);
    try raw.send_bootstrap(io, 0);
    var reply = (try raw.next()) orelse return error.ConnectionClosed;
    defer reply.deinit();
    const root = try reply.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
}

/// Review blocker 4: a `Finish` that arrives before the result still gets a
/// `Return` (`canceled`), and the question id stays taken until then.
fn test_finish_before_return_gets_canceled(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.never_return.id,
    });
    try r.raw.send_finish(io, 1, true);
    _ = try r.raw.sync(io, 1);
    try testing.expect(r.impl.never.?.is_canceled());
    r.impl.never.?.fail(io, .init(.failed, "canceled"));
    r.impl.never = null;
    // The vat applies the failure before it sees the probe.
    _ = try r.raw.sync(io, 0);
    // Its `Return` comes before the reply to a later probe.
    try r.raw.send_bootstrap(io, 9);
    while (true) {
        var m = (try r.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .@"return") continue;
        const ret = try root.get_return();
        if (ret.get_answer_id() == 9) return error.NoCanceledReturn;
        if (ret.get_answer_id() != 1) continue;
        try testing.expectEqual(rpc.wire.Return.Which.canceled, ret.which());
        break;
    }
    // Now the id is free again.
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = t.TestCallOrder.type_id,
        .method_id = t.TestCallOrder.Methods.get_call_sequence.id,
    });
    var again = try r.raw.next_return(1);
    defer again.deinit();
    const ret = try (try again.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
}

/// Review blocker 5: a `Return` the vat rejects must still fail the promise
/// it answered, once the connection ends.
fn test_rejected_return_fails_its_promise(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();

    // The vat bootstraps the hand-driven peer, which hosts export 0.
    const client: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });

    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    const question = try raw.next_call();
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    const results = try ret.init_results();
    // One more capability than a message may carry.
    const caps = try results.init_cap_table(Pair.options.caps_per_message_max + 1);
    for (0..caps.len()) |i| caps.get(@intCast(i)).set_sender_hosted(@intCast(i));
    try raw.send_message(io, &msg);
    try drain(&raw);

    // The question has not returned, so the abort fails the call instead
    // of leaving it waiting forever.
    _ = try raw.sync(io, 0);
    try testing.expect(promise.failure() != null);
    try testing.expectError(error.Disconnected, promise.wait(io));
}

/// P9: the `Release` for an import beyond the vat's table once found no
/// control slot free and aborted the session while the vat still read the
/// `Return` that carried it, whose handler then touched torn-down tables.
/// Records that find no room now abort only after the message is handled.
fn test_return_aborts_its_session_midway(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    // Room for one import, so all but one descriptor need a `Release`.
    options.calls_max = 2;
    options.caps_max = 1;
    options.caps_per_message_max = 64;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    const client = try raw.node.vat.bootstrap(io, raw.session);
    defer client.release(io);
    const question = try raw.next_bootstrap();

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    const caps = try (try ret.init_results()).init_cap_table(options.caps_per_message_max);
    for (0..caps.len()) |i| caps.get(@intCast(i)).set_sender_hosted(@intCast(i));
    try raw.send_message(io, &msg);
    // The vat releases the excess, or aborts once the `Return` is handled,
    // never midway.
    try raw.send_bootstrap(io, 9);
    while (try raw.next()) |m| {
        var reply = m;
        defer reply.deinit();
        const root = try reply.get_root(rpc.wire.Message);
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == 9) break;
    }
    // The vat still serves a new connection.
    raw.stream.close(io);
    try raw.connect(io);
    try raw.send_bootstrap(io, 0);
    var probe = try raw.next_return(0);
    probe.deinit();
}

/// A peer may send an import again after the vat's last client of it was
/// released but before the vat freed that client. Found by the fuzzer.
fn test_import_sent_again_while_released(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    for (0..20) |round| {
        // Question 0 is the bootstrap.
        const base: u32 = @intCast(10 * round + 1);
        // Holding export 4 releases export 3, and the echo sends 3 again
        // right behind it.
        for ([_]u32{ 3, 4 }, 0..) |id, i| {
            try r.call(io, .{
                .question = base + @as(u32, @intCast(i)),
                .target = 0,
                .interface_id = MoreStuff.type_id,
                .method_id = MoreStuff.Methods.hold.id,
                .caps = &.{.{ .sender_hosted = id }},
            });
        }
        try r.call(io, .{
            .question = base + 2,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 3 }},
        });
        var echoed = try r.raw.next_return(base + 2);
        echoed.deinit();
        for (0..3) |i| try r.raw.send_finish(io, base + @as(u32, @intCast(i)), true);
    }
}

/// Review blocker 6: a promise this vat imported and exports to another
/// peer resolves for that peer only when its own peer resolves it.
fn test_reexported_promise_resolves_with_its_import(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    // A gives the vat promise 7, which the vat holds.
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 7 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();

    // B, a second connection, gets the held promise.
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);
    try b.send_call(io, &a.minter, .{
        .question = 1,
        .target = bootstrap_b,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_held.id,
    });
    var reply = try b.next_return(1);
    const promise_id = blk: {
        defer reply.deinit();
        var r = try (try reply.get_root(rpc.wire.Message)).get_return();
        const caps = try (try r.get_results()).get_cap_table();
        try testing.expectEqual(1, caps.len());
        const d = caps.get(0);
        try testing.expectEqual(rpc.wire.CapDescriptor.Which.sender_promise, d.which());
        break :blk d.get_sender_promise();
    };
    // Calls completing must not resolve it for B early.
    try b.send_bootstrap(io, 2);
    while (true) {
        var m = (try b.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        try testing.expect(root.which() != .resolve);
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == 2) break;
    }
    // A resolves it, and B hears of it.
    try a.raw.send_resolve(io, 7, null);
    while (true) {
        var m = (try b.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .resolve) continue;
        var r = try root.get_resolve();
        try testing.expectEqual(promise_id, r.get_promise_id());
        try testing.expectEqual(rpc.wire.Resolve.Which.exception, r.which());
        break;
    }
}

/// A `Finish` for a call the vat forwarded back to the peer cancels the
/// forwarded call: the peer gets `Finish` for it and `Return`, `canceled`.
fn test_finish_cancels_a_forwarded_call(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    // Answer 1 holds the peer's export 7.
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    // A call on it goes back to the peer.
    try r.raw.send_call(io, &r.minter, .{
        .question = 2,
        .target = 0,
        .promised = 1,
        .interface_id = t.TestCallOrder.type_id,
        .method_id = t.TestCallOrder.Methods.get_call_sequence.id,
    });
    const forwarded = try r.raw.next_call();
    try r.raw.send_finish(io, 2, true);
    try r.raw.send_bootstrap(io, 9);
    var finished = false;
    var canceled = false;
    while (true) {
        var m = (try r.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        switch (root.which()) {
            .finish => if ((try root.get_finish()).get_question_id() == forwarded) {
                finished = true;
            },
            .@"return" => {
                const ret = try root.get_return();
                if (ret.get_answer_id() == 9) break;
                if (ret.get_answer_id() == 2) {
                    try testing.expectEqual(rpc.wire.Return.Which.canceled, ret.which());
                    canceled = true;
                }
            },
            else => {},
        }
    }
    // Both went out before the forwarded call returned.
    try testing.expect(finished);
    try testing.expect(canceled);
}

/// A peer must not make a pipeline forward to itself: the call the vat
/// forwarded back returns the pipeline on that same call's answer.
fn test_pipeline_resolved_to_itself(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    try r.raw.send_call(io, &r.minter, .{
        .question = 2,
        .target = 0,
        .promised = 1,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
    });
    const forwarded = try r.raw.next_call();
    // Answer 2 returns its own pipeline.
    try r.raw.send_return_cap(io, &r.minter, forwarded, .{ .receiver_answer = 2 });
    var ret = try r.raw.next_return(2);
    ret.deinit();
    // The connection still works.
    try r.raw.send_bootstrap(io, 9);
    var probe = try r.raw.next_return(9);
    probe.deinit();
}

/// Two pipelines whose results name each other form a cycle that does not
/// contain the pipeline being resolved; calls on them must fail, not loop.
fn test_pipelines_resolved_to_each_other(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    // Calls 2 and 3 both go back to the peer.
    var forwarded: [2]u32 = undefined;
    for ([_]u32{ 2, 3 }, 0..) |question, i| {
        try r.raw.send_call(io, &r.minter, .{
            .question = question,
            .target = 0,
            .promised = 1,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
        });
        forwarded[i] = try r.raw.next_call();
    }
    // Call 2 returns a pipeline on answer 3, which the peer then finishes;
    // that pipeline keeps it waiting for its result.
    try r.raw.send_return_cap(io, &r.minter, forwarded[0], .{ .receiver_answer = 3 });
    try r.raw.send_finish(io, 3, true);
    // Call 3 returns a pipeline on answer 2.
    try r.raw.send_return_cap(io, &r.minter, forwarded[1], .{ .receiver_answer = 2 });
    // A call on answer 2 runs without crashing the vat.
    try r.raw.send_call(io, &r.minter, .{
        .question = 4,
        .target = 0,
        .promised = 2,
        .promised_field = null,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
    });
    var ret = try r.raw.next_return(4);
    defer ret.deinit();
    const root = try (try ret.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.exception, root.which());
    try r.raw.send_bootstrap(io, 9);
    var probe = try r.raw.next_return(9);
    probe.deinit();
}

/// Feeds a vat runs of random messages shaped like `rpc.capnp`. The peer
/// tracks the questions each side asked, so most messages are plausible:
/// returns for the vat's real questions, pipelined calls on its own open
/// ones, finishes, resolves of promises it sent. Some are not: random ids,
/// cap tables over the limit, floods of bootstraps, and stretches where
/// the peer reads nothing, so the vat's tight tables run out mid-message
/// and its unwritten messages pile up. The vat must never panic or hang: after each run it
/// still answers a `Bootstrap`, or it aborted, and once the connection
/// ends it holds nothing for it. Some runs share the vat's slots and
/// answers with a second peer that holds them.
fn test_fuzz(driver: Driver) !void {
    try fuzz(driver, 0, fuzz_runs, false);
    try fuzz(driver, 0, fuzz_hog_runs, true);
}

const fuzz_runs = 200;
const fuzz_hog_runs = 50;

// A peer's `Finish` for a forwarded question that took its results from a
// tail call: sending the calls waiting for a question failed that tail
// call, which completed the question before `handle_finish` did.
test "fuzz: a Finish whose question a waiting call completes" {
    for (drivers) |driver| try fuzz(driver, 2114865358325099852, 1, false);
}

// The same through a free: completing a forwarded question the peer
// finished drops its last reference, its `Finish` sends the calls waiting
// for a question, and the tail call it took its results from fails there.
test "fuzz: a waiting tail call that fails while its question is freed" {
    for (drivers) |driver| try fuzz(driver, 13820561307658911383, 1, false);
}

// The peer resolves the capability `call_held` calls to that call's own
// answer, then leaves: the method's task waits in a local cycle, and an
// earlier call's task starts it while the server's tasks are canceled.
test "fuzz: a call_held on its own answer after its peer left" {
    for (drivers) |driver| try fuzz(driver, 9473328278554642647, 1, false);
}

/// With `hog`, a second peer holds the results of bootstraps it never
/// finishes, with `slots_max` within 3 of the fewest `init` allows.
fn fuzz(driver: Driver, seed_first: u64, runs: u64, hog: bool) !void {
    const io = testing.io;
    const steps_per_run = 64;
    for (seed_first..seed_first + runs) |seed| {
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        // Tight tables, different for each run, so that some messages
        // overflow them. The bootstrap keeps one answer.
        var options = Pair.options;
        options.calls_max = 5 + random.uintLessThan(u16, 3);
        options.caps_max = 1 + random.uintLessThan(u16, 4);
        // Up to 64, so one message can carry many more new imports than
        // the vat's table holds, each of which it releases.
        options.caps_per_message_max = 4 + random.uintLessThan(u16, 61);
        // Drawn after the rest, so runs without it keep their seeds.
        if (hog) options.slots_max = rpc.Vat.slots_min(options) + random.uintLessThan(u32, 4);
        var r: RawMoreStuff = undefined;
        try r.init(io, driver, options);
        defer r.deinit(io);
        r.impl.echo_mode = random.enumValue(@TypeOf(r.impl.echo_mode));
        // The actor reads it after a peer's frame, which orders nothing
        // for the thread sanitizer: the sync does.
        _ = try r.raw.node.vat.sync(io);
        var f: Fuzzer = .{ .r = &r, .io = io, .random = random, .options = options };
        var second: ?*Raw = null;
        defer if (second) |b| r.second_end(io, b);
        if (hog) {
            const b = try r.second(io);
            second = b;
            f.others = 1;
            // Fewer than its calls in flight, so the vat keeps the peer.
            const held = 1 + random.uintLessThan(u32, options.calls_max - 1);
            for (0..held) |q| try b.send_bootstrap(io, @intCast(q));
            // `settle` counts the vat's frames: the second peer's are in.
            const want = r.raw.frames_sent + held;
            for (0..10_000) |_| {
                if ((try r.raw.node.vat.sync(io)).frames_received >= want) break;
                try io.sleep(.fromMilliseconds(1), .awake);
            } else return error.HoldingPeerNotRead;
            r.raw.frames_sent = want;
        }
        for (0..steps_per_run) |_| {
            f.step() catch break;
            if (f.closed) break;
        }
        if (!f.closed) f.sync() catch {};
        if (second) |b| {
            r.second_end(io, b);
            second = null;
        }
        expect_freed_on_disconnect(io, &r) catch |err| {
            std.debug.print("fuzz seed {d} on {t}, hog {}\n", .{ seed, driver, hog });
            return err;
        };
    }
}

const Fuzzer = struct {
    r: *RawMoreStuff,
    io: Io,
    random: std.Random,
    options: rpc.Options,
    /// Sessions of other peers, which outlive this one's.
    others: u32 = 0,
    /// Questions this peer asked and has not finished.
    asked: Ids = .{},
    /// Questions the vat asked this peer that it has not answered.
    vat_asked: Ids = .{},
    /// Promise ids this peer sent the vat.
    promised: Ids = .{},
    /// Calls that echo a capability of this peer back, and calls
    /// pipelined on a question: the vat forwards calls on the first to
    /// this peer, and answers naming the second can form cycles.
    echoes: Ids = .{},
    pipelined: Ids = .{},
    next_question: u32 = 1,
    next_probe: u32 = 10_000,
    /// Steps left without reading the vat's messages.
    deaf: u32 = 0,
    /// `Raw.bytes_sent` when the vat last handled all this peer sent.
    settled_bytes: u64 = 0,
    closed: bool = false,

    const id_max = 8;

    const Ids = struct {
        items: [32]u32 = undefined,
        len: u32 = 0,

        fn add(ids: *Ids, id: u32) void {
            for (ids.items[0..ids.len]) |item| if (item == id) return;
            if (ids.len == ids.items.len) return;
            ids.items[ids.len] = id;
            ids.len += 1;
        }

        fn pick(ids: *const Ids, random: std.Random) ?u32 {
            if (ids.len == 0) return null;
            return ids.items[random.uintLessThan(u32, ids.len)];
        }

        fn remove(ids: *Ids, id: u32) void {
            for (ids.items[0..ids.len], 0..) |item, at| {
                if (item != id) continue;
                ids.len -= 1;
                ids.items[at] = ids.items[ids.len];
                return;
            }
        }

        fn take(ids: *Ids, random: std.Random) ?u32 {
            if (ids.len == 0) return null;
            const at = random.uintLessThan(u32, ids.len);
            const id = ids.items[at];
            ids.len -= 1;
            ids.items[at] = ids.items[ids.len];
            return id;
        }
    };

    fn step(f: *Fuzzer) !void {
        const raw = &f.r.raw;
        const random = f.random;
        // Messages the vat is likely to reject come rarely, so runs go deep.
        switch (random.uintLessThan(u8, 64)) {
            0...23 => try f.call(),
            24...37 => if (f.vat_asked.take(random)) |q| try f.answer(q) else try f.call(),
            38...45 => if (f.asked.take(random)) |q| {
                f.forget(q);
                try raw.send_finish(f.io, q, random.boolean());
            },
            46...51 => if (f.promised.pick(random)) |id| {
                try raw.send_resolve(f.io, id, if (random.boolean()) f.descriptor() else null);
            },
            60 => {
                const id = if (random.boolean())
                    f.r.bootstrap
                else
                    random.uintLessThan(u32, id_max);
                var msg: capnp.MessageBuilder = try .init(testing.allocator);
                defer msg.deinit();
                const release = try (try msg.init_root(rpc.wire.Message)).init_release();
                release.set_id(id);
                release.set_reference_count(1);
                try raw.send_message(f.io, &msg);
            },
            61 => try f.disembargo(),
            52...55 => {
                try f.make_room(1);
                try raw.send_bootstrap(f.io, f.next_question);
                f.asked.add(f.next_question);
                f.next_question += 1;
            },
            56...57 => try f.flood(),
            58...59 => f.deaf = 1 + random.uintLessThan(u32, 16),
            62 => if (random.boolean()) try f.answer_random() else try f.call_random(),
            63 => try f.cross(),
            else => unreachable,
        }
        if (f.deaf > 0 and !f.over_budget()) {
            f.deaf -= 1;
        } else {
            f.deaf = 0;
            try f.sync();
        }
    }

    /// Whether this peer sent so much since the vat last handled all it
    /// sent that a stall could hide its going from `IoDriver`: see
    /// `IoDriver.read_buffer_bytes`. A sync comes first then.
    fn over_budget(f: *const Fuzzer) bool {
        return f.r.raw.bytes_sent - f.settled_bytes > rpc.IoDriver.read_buffer_bytes / 2;
    }

    /// The shape behind the pipeline-cycle bugs, with random choices: the
    /// vat echoes a capability of this peer, two calls pipelined on it go
    /// back to this peer, which answers each with a pipeline on one of the
    /// two (crosswise or on itself), may finish one, and calls the other.
    fn cross(f: *Fuzzer) !void {
        // Its echo and the two calls on it, before its `sync`.
        try f.make_room(3);
        const random = f.random;
        const raw = &f.r.raw;
        const echo = f.next_question;
        const a = echo + 1;
        const b = echo + 2;
        f.next_question += 3;
        try raw.send_call(f.io, &f.r.minter, .{
            .question = echo,
            .target = f.r.bootstrap,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = random.uintLessThan(u32, id_max) }},
        });
        f.asked.add(echo);
        for ([_]u32{ a, b }) |q| {
            try raw.send_call(f.io, &f.r.minter, .{
                .question = q,
                .target = f.r.bootstrap,
                .promised = echo,
                .interface_id = MoreStuff.type_id,
                .method_id = MoreStuff.Methods.echo.id,
            });
            f.asked.add(q);
        }
        const before = f.vat_asked.len;
        try f.sync();
        if (f.closed or f.vat_asked.len < before + 2) return;
        const x = f.vat_asked.items[before];
        const y = f.vat_asked.items[before + 1];
        f.vat_asked.len = before;
        const self = random.uintLessThan(u8, 4) == 0;
        try raw.send_return_cap(f.io, &f.r.minter, x, .{ .receiver_answer = if (self) a else b });
        if (random.boolean()) {
            f.asked.remove(b);
            try raw.send_finish(f.io, b, true);
        }
        // Or with a cap table of new imports, more than the vat holds.
        if (random.uintLessThan(u8, 3) == 0) return f.answer_with_imports(y);
        try raw.send_return_cap(f.io, &f.r.minter, y, .{ .receiver_answer = a });
        const q = f.next_question;
        f.next_question += 1;
        try raw.send_call(f.io, &f.r.minter, .{
            .question = q,
            .target = f.r.bootstrap,
            .promised = a,
            .promised_field = null,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
        });
        f.asked.add(q);
    }

    /// Finishes questions until `count` new ones leave the vat room for
    /// them in flight, so that calls over `calls_max` mostly come from
    /// `flood`: with every call in flight waiting on this peer, the vat
    /// would hold back all it sends, and the run would end there.
    fn make_room(f: *Fuzzer, count: u32) !void {
        // The vat holds the first bootstrap's answer, and the probe of the
        // next `sync` needs one.
        while (f.asked.len > 0 and f.asked.len + count + 2 > f.options.calls_max) {
            const q = f.asked.take(f.random).?;
            f.forget(q);
            try f.r.raw.send_finish(f.io, q, f.random.boolean());
        }
    }

    /// Question `q` is finished: nothing names it any more.
    fn forget(f: *Fuzzer, q: u32) void {
        f.echoes.remove(q);
        f.pipelined.remove(q);
    }

    /// A capability for a message: one of this peer's, one of the vat's,
    /// or a pipeline on one of this peer's questions.
    fn descriptor(f: *Fuzzer) Descriptor {
        const random = f.random;
        return switch (random.uintLessThan(u2, 3)) {
            0 => .{ .sender_hosted = random.uintLessThan(u32, id_max) },
            1 => .{ .receiver_hosted = f.r.bootstrap },
            else => .{ .receiver_answer = f.pipelined.pick(random) orelse
                f.asked.pick(random) orelse 0 },
        };
    }

    fn call(f: *Fuzzer) !void {
        try f.make_room(1);
        const random = f.random;
        const methods = [_]u16{
            MoreStuff.Methods.echo.id,
            MoreStuff.Methods.hold.id,
            MoreStuff.Methods.call_held.id,
            MoreStuff.Methods.get_held.id,
        };
        const promised = switch (random.uintLessThan(u2, 3)) {
            0 => null,
            1 => f.asked.pick(random),
            else => f.echoes.pick(random) orelse f.asked.pick(random),
        };
        const method = if (random.boolean())
            MoreStuff.Methods.echo.id
        else
            methods[random.uintLessThan(usize, methods.len)];
        // Promises take ids of their own, so no id is sent as both.
        const promise = random.uintLessThan(u2, 3) == 0;
        const cap_id = random.uintLessThan(u32, id_max) + @as(u32, if (promise) id_max else 0);
        if (promise) f.promised.add(cap_id);
        const q = f.next_question;
        f.next_question += 1;
        try f.r.raw.send_call(f.io, &f.r.minter, .{
            .question = q,
            .target = f.r.bootstrap,
            .promised = promised,
            .promised_field = if (random.boolean()) 0 else null,
            .interface_id = MoreStuff.type_id,
            .method_id = method,
            .caps = switch (random.uintLessThan(u3, 5)) {
                0 => &.{},
                // A capability in this call's own answer: a tail-calling
                // `echo` then calls a pipeline on the call it ends.
                1 => if (random.boolean())
                    &.{.{ .receiver_answer = q }}
                else
                    &.{.{ .receiver_answer_field = .{ .question = q, .field = 0 } }},
                else => if (promise)
                    &.{.{ .sender_promise = cap_id }}
                else
                    &.{.{ .sender_hosted = cap_id }},
            },
            .yourself = random.uintLessThan(u8, 8) == 0,
        });
        f.asked.add(q);
        if (promised != null) f.pipelined.add(q);
        if (method == MoreStuff.Methods.echo.id) f.echoes.add(q);
    }

    /// A call with random ids, which the vat most likely rejects.
    fn call_random(f: *Fuzzer) !void {
        const random = f.random;
        try f.r.raw.send_call(f.io, &f.r.minter, .{
            .question = random.uintLessThan(u32, id_max),
            .target = random.uintLessThan(u32, id_max),
            .promised = if (random.boolean()) random.uintLessThan(u32, id_max) else null,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
        });
    }

    /// Answers `q` with up to the most caps a message may carry, mostly new
    /// imports, so the vat's import table and its releases overflow.
    fn answer_with_imports(f: *Fuzzer, q: u32) !void {
        const random = f.random;
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(q);
        const count = random.uintAtMost(u32, f.options.caps_per_message_max);
        const caps = try (try ret.init_results()).init_cap_table(count);
        for (0..count) |i| {
            const d = caps.get(@intCast(i));
            const at: u32 = @intCast(100 + i);
            switch (random.uintLessThan(u3, 6)) {
                0 => d.set_sender_promise(at),
                1 => d.set_receiver_hosted(f.r.bootstrap),
                else => d.set_sender_hosted(at),
            }
        }
        try f.r.raw.send_message(f.io, &msg);
    }

    /// A return for a question the vat may not have asked.
    fn answer_random(f: *Fuzzer) !void {
        try f.answer(f.random.uintLessThan(u32, id_max));
    }

    /// Answers the vat's question `q`.
    fn answer(f: *Fuzzer, q: u32) !void {
        const random = f.random;
        const raw = &f.r.raw;
        switch (random.uintLessThan(u2, 3)) {
            0 => return raw.send_return_cap(f.io, &f.r.minter, q, f.descriptor()),
            1 => return f.answer_with_imports(q),
            else => {},
        }
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(q);
        switch (random.uintLessThan(u3, 5)) {
            0 => return f.answer_with_imports(q),
            1 => try (try ret.init_exception()).set_reason("fuzz"),
            2 => ret.set_canceled(),
            3 => ret.set_take_from_other_question(f.asked.pick(random) orelse q),
            4 => ret.set_results_sent_elsewhere(),
            else => unreachable,
        }
        try raw.send_message(f.io, &msg);
    }

    fn disembargo(f: *Fuzzer) !void {
        const random = f.random;
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const d = try (try msg.init_root(rpc.wire.Message)).init_disembargo();
        const target = try d.init_target();
        if (f.asked.pick(random)) |q| {
            (try target.init_promised_answer()).set_question_id(q);
        } else {
            target.set_imported_cap(random.uintLessThan(u32, id_max));
        }
        const id = random.uintLessThan(u32, id_max);
        if (random.boolean()) {
            d.get_context().set_sender_loopback(id);
        } else {
            d.get_context().set_receiver_loopback(id);
        }
        try f.r.raw.send_message(f.io, &msg);
    }

    /// A peer that sends calls without reading, up to many times
    /// `calls_max`, in one of three ways. Half the floods finish each
    /// bootstrap and `echo` at once, mixed with calls whose answers end at
    /// their `Return`. Three in eight leave them open, read the `Return`s,
    /// then finish them, as a client that pipelines does: the vat answers
    /// them all, keeping the returned answers until their `Finish`, and
    /// answers `overloaded` past those. One in eight sends `call_foo`s,
    /// whose answers wait on callbacks to this peer: past `calls_max` the
    /// vat holds back the rest and the callbacks' `Return`s with them, and
    /// only this peer going ends that.
    fn flood(f: *Fuzzer) !void {
        const random = f.random;
        const raw = &f.r.raw;
        const mode = random.uintLessThan(u8, 8);
        const honest = mode >= 4 and mode < 7;
        const stall = mode == 7;
        var open: [16 * 8]u32 = undefined;
        var open_count: u32 = 0;
        {
            // One burst: the vat starts the calls in a row, before the
            // methods they start return, so they fill its table.
            cork(raw.stream, true);
            defer cork(raw.stream, false);
            const count = random.uintAtMost(u32, 16 * @as(u32, f.options.calls_max));
            assert(count <= open.len);
            for (0..count) |_| {
                if (f.over_budget()) break;
                const q = f.next_question;
                f.next_question += 1;
                if (stall) {
                    try f.r.call(f.io, .{
                        .question = q,
                        .target = 0,
                        .interface_id = MoreStuff.type_id,
                        .method_id = MoreStuff.Methods.call_foo.id,
                        .caps = &.{.{ .sender_hosted = random.uintLessThan(u32, id_max) }},
                    });
                    continue;
                }
                switch (random.uintLessThan(u2, 3)) {
                    0 => try raw.send_bootstrap(f.io, q),
                    1 => {
                        try f.r.call(f.io, .{
                            .question = q,
                            .target = 0,
                            .interface_id = t.TestCallOrder.type_id,
                            .method_id = t.TestCallOrder.Methods.get_call_sequence.id,
                        });
                        continue;
                    },
                    else => try f.r.call(f.io, .{
                        .question = q,
                        .target = 0,
                        .interface_id = MoreStuff.type_id,
                        .method_id = MoreStuff.Methods.echo.id,
                        .caps = &.{.{ .sender_hosted = random.uintLessThan(u32, id_max) }},
                    }),
                }
                if (honest) {
                    open[open_count] = q;
                    open_count += 1;
                } else {
                    try raw.send_finish(f.io, q, random.boolean());
                }
            }
        }
        if (open_count == 0) return;
        try f.sync();
        if (f.closed) return;
        // A `Finish` for a call answered `overloaded` is ignored.
        for (open[0..open_count]) |q| try raw.send_finish(f.io, q, random.boolean());
    }

    /// A round trip: reads every message up to the answer to a probe,
    /// noting the questions the vat asked. Sets `closed` once the vat
    /// aborted or closed the connection, or once it holds back this
    /// peer's calls and nothing moves: only this peer going ends that.
    fn sync(f: *Fuzzer) !void {
        const raw = &f.r.raw;
        const probe = f.next_probe;
        f.next_probe += 1;
        try raw.send_bootstrap(f.io, probe);
        // Reading would wait forever on a stalled vat.
        if (!try f.settle()) {
            f.closed = true;
            return;
        }
        while (true) {
            var m = (try raw.next()) orelse {
                f.closed = true;
                return;
            };
            defer m.deinit();
            const root = try m.get_root(rpc.wire.Message);
            switch (root.which()) {
                .abort => {
                    f.closed = true;
                    return;
                },
                .call => f.vat_asked.add((try root.get_call()).get_question_id()),
                // A question the vat finished needs no answer any more.
                .finish => f.vat_asked.remove((try root.get_finish()).get_question_id()),
                .bootstrap => f.vat_asked.add((try root.get_bootstrap()).get_question_id()),
                .@"return" => {
                    const ret = try root.get_return();
                    if (ret.get_answer_id() == probe) {
                        if (ret.get_no_finish_needed()) return;
                        return raw.send_finish(f.io, probe, true);
                    }
                    // A question the vat rejected needs no `Finish`.
                    if (ret.get_no_finish_needed()) {
                        f.asked.remove(ret.get_answer_id());
                        f.forget(ret.get_answer_id());
                    }
                },
                else => {},
            }
        }
    }

    /// Waits until the vat handled every frame this peer sent, or ended
    /// the session. Returns false if it holds frames back and nothing
    /// changes for a while instead. Taking a slow vat for a stalled one
    /// only ends the run early.
    fn settle(f: *Fuzzer) !bool {
        const vat = &f.r.raw.node.vat;
        var last: rpc.Vat.Usage = .{};
        var still: u32 = 0;
        for (0..settle_rounds_max) |_| {
            const u = try vat.sync(f.io);
            if (u.sessions == f.others) return true;
            if (u.parked == 0 and u.frames_received == f.r.raw.frames_sent) {
                f.settled_bytes = f.r.raw.bytes_sent;
                return true;
            }
            still = if (u.parked > 0 and std.meta.eql(u, last)) still + 1 else 0;
            if (still == stall_rounds) return false;
            last = u;
            try settle_pause(f.io);
        }
        return error.NotSettled;
    }

    /// Rounds of `settle` with frames held and nothing moving that count as
    /// a stall: 20 ms at least.
    const stall_rounds = 200;
};

/// P10: two answers the peer returned as pipelines on each other must not
/// keep each other alive once the connection ends.
fn test_pipeline_cycle_freed_on_disconnect(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    var forwarded: [2]u32 = undefined;
    for ([_]u32{ 2, 3 }, 0..) |question, i| {
        try r.raw.send_call(io, &r.minter, .{
            .question = question,
            .target = 0,
            .promised = 1,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
        });
        forwarded[i] = try r.raw.next_call();
    }
    try r.raw.send_return_cap(io, &r.minter, forwarded[0], .{ .receiver_answer = 3 });
    try r.raw.send_finish(io, 3, true);
    try r.raw.send_return_cap(io, &r.minter, forwarded[1], .{ .receiver_answer = 2 });
    // No client, promise, or slot is left.
    try expect_freed_on_disconnect(io, &r);
}

/// A call that targets its own answer would wait on itself forever, and
/// leak with its pipeline once the connection ends. Found by the fuzzer. As
/// in `rpc.c++`, which reads the target before it records the answer, the
/// call finds no answer there and fails, and the connection serves on.
fn test_call_on_its_own_answer(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.raw.send_call(io, &r.minter, .{
        .question = 1,
        .target = 0,
        .promised = 1,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
    });
    {
        var reply = try r.raw.next_return(1);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqualStrings(
            "pipeline on a call that returned no capabilities or was finished",
            try (try ret.get_exception()).get_reason(),
        );
    }
    try r.raw.send_finish(io, 1, false);
    try r.raw.send_bootstrap(io, 2);
    var reply = try r.raw.next_return(2);
    reply.deinit();
    try expect_freed_on_disconnect(io, &r);
}

/// Ends the connection and expects the vat to free everything it held for
/// it, but for the bootstrap capability's client, which lives as long as
/// the vat.
fn expect_freed_on_disconnect(io: Io, r: *RawMoreStuff) !void {
    // The vat may have closed the connection already.
    r.raw.stream.shutdown(io, .both) catch {};
    const vat = &r.raw.node.vat;
    // The driver notices the end on its own time: only this waits, and
    // what is held afterwards does not depend on how long it took.
    while ((try vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);
    // A method the sync runs after starts no task the cancel below misses.
    r.impl.stopping.store(true, .release);
    _ = try vat.sync(io);
    // The peer may have left a method's task waiting in a cycle of local
    // calls, as `call_held` on its own answer, which C++ leaves running
    // too: canceling ends it, as C++ drops a canceled call's promises.
    r.impl.tasks.cancel(io);
    // Nothing waits on the gone peer any more: its questions failed. Read
    // once no task can drop a promise meanwhile.
    _ = try vat.sync(io);
    for (vat.promises) |*p| {
        const state = @atomicLoad(@TypeOf(p.state), &p.state, .acquire);
        if (state == .pending) try testing.expect(p.route != .question);
    }
    // Only its bootstrap may stay, once the server lets go of what `hold`
    // gave it: last, since a `hold` that waited on a deferred call runs
    // once that call finishes.
    r.impl.held.release(io);
    r.impl.held = .{};
    const u = try vat.sync(io);
    const freed: rpc.Vat.Usage = .{
        .clients = 1,
        .frames_sent = u.frames_sent,
        .frames_received = u.frames_received,
    };
    if (std.meta.eql(u, freed)) return;
    std.debug.print("still held after disconnect: {any}\n", .{u});
    return error.Leaked;
}

/// A `Resolve` must not close a cycle through an embargoed promise: A,
/// promised by the first peer, resolves to the second peer's promise P2
/// and is embargoed; P2 then resolves to A.
fn test_resolve_cycle_through_an_embargo(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);

    // The vat holds A, promise 5 of the first peer, and exports it to B.
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 5 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    const a_at_b = try get_held_promise(b, io, &a.minter, bootstrap_b, 1);
    // Then it holds P2, promise 6 of B, and exports it to the first peer.
    try b.send_call(io, &a.minter, .{
        .question = 2,
        .target = bootstrap_b,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 6 }},
    });
    held = try b.next_return(2);
    held.deinit();
    const p2_at_a = try get_held_promise(&a.raw, io, &a.minter, a.bootstrap, 2);
    // B calls A, which the vat forwards to the first peer.
    try b.send_call(io, &a.minter, .{
        .question = 3,
        .target = a_at_b,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    _ = try a.raw.next_call();
    // A resolves to P2, so calls to A wait behind an embargo.
    try a.raw.send_resolve(io, 5, .{ .receiver_hosted = p2_at_a });
    // A round trip, so the vat applied it before B's resolve arrives.
    try a.raw.send_bootstrap(io, 8);
    var probe = try a.raw.next_return(8);
    probe.deinit();
    // P2 resolves to A before the embargo lifts.
    try b.send_resolve(io, 6, .{ .receiver_hosted = a_at_b });
    try b.expect_violation(io, 9);
}

/// `Two-hop embargo` with the far peer held back: the vat forwards A's
/// call to B, and a call A pipelines on it. B answers with A's own
/// capability but returns the pipelined call only after A's next call
/// and disembargoes on the answer reached the vat. The vat must pass
/// those on only after the call came back through it, as `rpc.c++` does:
/// it embargoes on B first.
fn test_forwarded_answer_keeps_e_order(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    const b = try a.second(io);
    defer a.second_end(io, b);

    // The vat holds B's capability 7 and exports it to A.
    const bootstrap_b = try b.bootstrap_export(io);
    try b.send_call(io, &a.minter, .{
        .question = 1,
        .target = bootstrap_b,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var reply = try b.next_return(1);
    reply.deinit();
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_held.id,
    });
    reply = try a.raw.next_return(1);
    const held = blk: {
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        break :blk (try (try ret.get_results()).get_cap_table()).get(0).get_sender_hosted();
    };

    // A calls it with A's capability 3, and pipelines a call on the result.
    try a.raw.send_call(io, &a.minter, .{
        .question = 2,
        .target = held,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 3 }},
    });
    try a.raw.send_call(io, &a.minter, .{
        .question = 3,
        .target = 0,
        .promised = 2,
        .promised_field = null,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    var forwarded = try b.next_kind(.call);
    const question, const a_at_b = blk: {
        defer forwarded.deinit();
        const call = try (try forwarded.get_root(rpc.wire.Message)).get_call();
        const caps = try (try call.get_params()).get_cap_table();
        break :blk .{ call.get_question_id(), caps.get(0).get_sender_hosted() };
    };
    var pipelined = try b.next_kind(.call);
    pipelined.deinit();
    // B answers with A's capability, and A embargoes it.
    try b.send_return_cap(io, &a.minter, question, .{ .receiver_hosted = a_at_b });
    reply = try a.raw.next_return(2);
    reply.deinit();
    // A pipelines another call on the answer, which reaches A's own
    // capability through the vat now, and must wait for the first.
    try a.raw.send_call(io, &a.minter, .{
        .question = 4,
        .target = 0,
        .promised = 2,
        .promised_field = null,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.bar.id,
    });
    // Two of A's pipelines embargo, so two disembargoes come.
    try a.raw.send_disembargo(io, .{ .sender_loopback = .{ .question = 2, .id = 77 } });
    try a.raw.send_disembargo(io, .{ .sender_loopback = .{ .question = 2, .id = 78 } });
    _ = try settle_raw(io, &a.raw.node.vat, a.raw.frames_sent + b.frames_sent, 0);

    // Only now B sends the pipelined call back, to A's capability.
    try b.send_call(io, &a.minter, .{
        .question = 2,
        .target = a_at_b,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    try testing.expectEqual(TestInterface.Methods.foo.id, try next_call_method(&a.raw));
    // The vat's own disembargo to B comes back, and then A's second call
    // and A's disembargoes, in order.
    var embargo = try b.next_kind(.disembargo);
    const id = blk: {
        defer embargo.deinit();
        const d = try (try embargo.get_root(rpc.wire.Message)).get_disembargo();
        break :blk d.get_context().get_sender_loopback();
    };
    try b.send_disembargo(io, .{ .receiver_loopback = .{ .target = a_at_b, .id = id } });
    try testing.expectEqual(TestInterface.Methods.bar.id, try next_call_method(&a.raw));
    for ([_]u32{ 77, 78 }) |expected| {
        var reflected = try a.raw.next_kind(.disembargo);
        defer reflected.deinit();
        const d = try (try reflected.get_root(rpc.wire.Message)).get_disembargo();
        try testing.expectEqual(expected, d.get_context().get_receiver_loopback());
        try testing.expectEqual(3, (try d.get_target()).get_imported_cap());
    }
}

/// A near peer Z cannot use embargoes on a forwarded answer to fill the
/// far peer Y's: one message naming many paths of the answer starts at
/// most Z's share of embargoes on Y, and Y's own still find room.
fn test_forwarded_embargoes_keep_their_own_share(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var z: RawMoreStuff = undefined;
    try z.init(io, driver, options);
    defer z.deinit(io);
    const y = try z.second(io);
    defer z.second_end(io, y);
    const calls_max = Pair.options.calls_max;

    // Z calls Y's capability 7 through the vat, and pipelines on the call.
    const bootstrap_y = try y.bootstrap_export(io);
    try y.send_call(io, &z.minter, .{
        .question = 1,
        .target = bootstrap_y,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var reply = try y.next_return(1);
    reply.deinit();
    try z.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_held.id,
    });
    reply = try z.raw.next_return(1);
    const held = blk: {
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        break :blk (try (try ret.get_results()).get_cap_table()).get(0).get_sender_hosted();
    };
    try z.raw.send_call(io, &z.minter, .{
        .question = 2,
        .target = held,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 3 }},
    });
    try z.raw.send_call(io, &z.minter, .{
        .question = 3,
        .target = 0,
        .promised = 2,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    var forwarded = try y.next_kind(.call);
    const question, const z_at_y = blk: {
        defer forwarded.deinit();
        const call = try (try forwarded.get_root(rpc.wire.Message)).get_call();
        const caps = try (try call.get_params()).get_cap_table();
        break :blk .{ call.get_question_id(), caps.get(0).get_sender_hosted() };
    };
    var pipelined = try y.next_kind(.call);
    pipelined.deinit();
    // Y answers with more paths to Z's capability than Y has embargoes.
    var paths: [calls_max + 1]Descriptor = undefined;
    for (&paths) |*d| d.* = .{ .receiver_hosted = z_at_y };
    try y.send_return_caps(io, &z.minter, question, &paths);
    reply = try z.raw.next_return(2);
    reply.deinit();
    // One message from Z names every path, each a new pipeline.
    var caps: [calls_max + 1]@typeInfo(@FieldType(CallSpec, "caps")).pointer.child = undefined;
    for (&caps, 0..) |*c, i| c.* = .{ .receiver_answer_field = .{
        .question = 2,
        .field = @intCast(i),
    } };
    try z.call(io, .{
        .question = 4,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &caps,
    });
    reply = try z.raw.next_return(4);
    reply.deinit();
    // They start at most Z's share of embargoes on Y.
    try testing.expectEqual(calls_max, try disembargoes_before_return(y, io, 8));

    // Z calls a promise of Y's through the vat, and Y resolves it to the
    // vat's own bootstrap: the vat must embargo it on Y.
    try y.send_call(io, &z.minter, .{
        .question = 2,
        .target = bootstrap_y,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 6 }},
    });
    reply = try y.next_return(2);
    reply.deinit();
    const promise = try get_held_promise(&z.raw, io, &z.minter, z.bootstrap, 5);
    try z.raw.send_call(io, &z.minter, .{
        .question = 6,
        .target = promise,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    _ = try y.next_call();
    try y.send_resolve(io, 6, .{ .receiver_hosted = bootstrap_y });

    // Y is not aborted, and gets the disembargo for its own embargo.
    try testing.expectEqual(1, try disembargoes_before_return(y, io, 9));
}

/// Bootstraps the vat as `question` and counts the disembargoes that come
/// before the answer. The vat must not abort.
fn disembargoes_before_return(raw: *Raw, io: Io, question: u32) !u32 {
    try raw.send_bootstrap(io, question);
    var count: u32 = 0;
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        try testing.expect(root.which() != .abort);
        if (root.which() == .disembargo) count += 1;
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == question) {
            return count;
        }
    }
}

/// The method of the vat's next `Call`, which must come before any
/// `Disembargo`.
fn next_call_method(raw: *Raw) !u16 {
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .call) return (try root.get_call()).get_method_id();
        try testing.expect(root.which() != .disembargo);
    }
}

/// Calls `getHeld` on `bootstrap` as `question` and returns the promise
/// export it gives.
fn get_held_promise(raw: *Raw, io: Io, minter: *Minter, bootstrap: u32, question: u32) !u32 {
    try raw.send_call(io, minter, .{
        .question = question,
        .target = bootstrap,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_held.id,
    });
    var reply = try raw.next_return(question);
    defer reply.deinit();
    var r = try (try reply.get_root(rpc.wire.Message)).get_return();
    const caps = try (try r.get_results()).get_cap_table();
    try testing.expectEqual(1, caps.len());
    const d = caps.get(0);
    try testing.expectEqual(rpc.wire.CapDescriptor.Which.sender_promise, d.which());
    return d.get_sender_promise();
}

/// Results without caps come back marked `noFinishNeeded`, as `rpc.c++`
/// marks them, so a call costs two frames instead of three. The answer
/// ends with its `Return`: a late `Finish` is ignored, its id is free
/// again, and a call pipelined on it reaches a broken capability.
fn test_return_without_caps_needs_no_finish(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    const sequence: CallSpec = .{
        .question = 1,
        .target = 0,
        .interface_id = t.TestCallOrder.type_id,
        .method_id = t.TestCallOrder.Methods.get_call_sequence.id,
    };
    try r.call(io, sequence);
    {
        var reply = try r.raw.next_return(1);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
        try testing.expect(ret.get_no_finish_needed());
    }
    // A pipelined call on it fails, and a late `Finish` is ignored.
    try r.raw.send_call(io, &r.minter, .{
        .question = 2,
        .target = 0,
        .promised = 1,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
    });
    {
        var reply = try r.raw.next_return(2);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
    }
    try r.raw.send_finish(io, 1, false);
    // The id is free again.
    try r.call(io, sequence);
    var again = try r.raw.next_return(1);
    again.deinit();
    // Results with a cap still need their `Finish`.
    try r.call(io, .{
        .question = 3,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(3);
    defer echoed.deinit();
    const ret = try (try echoed.get_root(rpc.wire.Message)).get_return();
    try testing.expect(!ret.get_no_finish_needed());
}

/// A vat with hundreds of frames queued for a peer that stopped reading,
/// and then reset the connection, still shuts down: the io_uring loop
/// returns a failed connection's whole outbox to the vat at once, as no
/// completion may be left to bring it back for the rest.
fn test_shutdown_with_a_full_outbox(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    // Room for the 400 calls below on the one connection.
    options.sessions_max = 1;
    options.calls_max = 400;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: t.TestExtends.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    // 16 MiB of calls, more than the socket buffers hold.
    var promises: [400]rpc.Promise(t.TestExtends.Methods.corge) = undefined;
    for (&promises) |*p| {
        var request = try client.corge(io);
        @memset(try (try request.params()).init_data_field(40 * 1024), 7);
        p.* = try request.send(io);
    }
    // Canceling them queues a `Finish` each. Nothing posts to the vat
    // after the barrier but the shutdown, so nothing else wakes its loop.
    for (&promises) |*p| p.deinit(io);
    _ = try raw.node.vat.sync(io);
    // Closing with unread data resets the connection, so writes fail.
    raw.stream.close(io);
    // `deinit` closes the stream again: give it one to close.
    const spare, const other = try loopback(io);
    other.close(io);
    raw.stream = spare;
}

/// Sends `Bootstrap`s, each finished at once, until the stream fails.
fn send_bootstraps(io: Io, stream: Io.net.Stream) void {
    // Each `Return` is several times the `Bootstrap` it answers, so the
    // replies fill both socket buffers long before the requests do. The
    // two messages are built once and go out in large writes: a write
    // each would cost a packet each, since the stream sends without delay.
    var buffer: [64 * 1024]u8 = undefined;
    var w = stream.writer(io, &buffer);
    var bootstrap_msg: capnp.MessageBuilder = capnp.MessageBuilder.init(testing.allocator) catch return;
    defer bootstrap_msg.deinit();
    var finish_msg: capnp.MessageBuilder = capnp.MessageBuilder.init(testing.allocator) catch return;
    defer finish_msg.deinit();
    const bootstrap = (bootstrap_msg.init_root(rpc.wire.Message) catch return).init_bootstrap() catch return;
    const finish = (finish_msg.init_root(rpc.wire.Message) catch return).init_finish() catch return;
    var sent: u32 = 0;
    while (true) : (sent += 1) {
        bootstrap.set_question_id(sent);
        capnp.write_message(&w.interface, &bootstrap_msg) catch return;
        finish.set_question_id(sent);
        capnp.write_message(&w.interface, &finish_msg) catch return;
    }
}

/// A peer that sends without reading is held back once the vat's replies
/// to it wait for the writer: they hold `calls_max` slots at most, and
/// when the peer hangs up, the vat frees everything it held for it.
fn test_peer_that_stops_reading_is_held_back(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    const before = (try vat.sync(io)).slots;
    var sender = try io.concurrent(send_bootstraps, .{ io, raw.stream });
    defer sender.cancel(io);
    for (0..5000) |_| {
        if ((try vat.sync(io)).parked > 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.NeverHeldBack;
    // Each unwritten reply, and the frames held behind the parked one.
    const u = try vat.sync(io);
    try testing.expect(u.slots <= before + Pair.options.calls_max + rpc.Vat.read_ahead_max(Pair.options) + 1);
    try raw.stream.shutdown(io, .both);
    sender.await(io);
    // Hanging up is closing: a TCP peer that only shuts down, with its
    // window full, holds the vat's writer until it closes. Closing with
    // unread data resets the connection. `deinit` closes the stream again.
    raw.stream.close(io);
    const spare, const other = try loopback(io);
    other.close(io);
    raw.stream = spare;
    while ((try vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);
    const end = try vat.sync(io);
    const freed: rpc.Vat.Usage = .{
        .frames_sent = end.frames_sent,
        .frames_received = end.frames_received,
    };
    try testing.expectEqual(freed, end);
}

/// A peer that sends ten times `calls_max` calls at once is held back, not
/// refused: each call waits until an answer ends, and all are answered in
/// order. Before read-side backpressure the vat answered the calls over the
/// limit with `overloaded`. Stream calls run one at a time and end their
/// answers at `Return`, so nothing waits on the peer.
fn test_calls_over_the_limit_wait(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const cap = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    const count = 10 * Pair.options.calls_max;
    for (1..count + 1) |question| {
        try raw.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = cap,
            .interface_id = Streaming.type_id,
            .method_id = StreamI.id,
        });
    }
    for (1..count + 1) |question| {
        try wait_running(io, &raw.node.vat, &impl);
        impl.fulfill(io);
        var reply = (try raw.next()) orelse return error.ConnectionClosed;
        defer reply.deinit();
        const root = try reply.get_root(rpc.wire.Message);
        try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
        const ret = try root.get_return();
        try testing.expectEqual(question, ret.get_answer_id());
        try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
    }
}

/// Review K1: a peer that pipelines more than `calls_max` calls returning
/// capabilities before it reads a `Return` gets them all answered. The vat
/// counted an answer until its `Finish`, which the peer sends after the
/// call the vat held back, so the connection stalled for good; the
/// bootstrap's answer counted too. An answer now counts until its
/// `Return`, as in C++.
fn test_calls_returning_caps_past_the_limit(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    const count = Pair.options.calls_max + 1;
    for (1..count + 1) |question| {
        try r.call(io, .{
            .question = @intCast(question),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
    }
    for (1..count + 1) |question| {
        var reply = try r.raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
        try testing.expectEqual(1, (try (try ret.get_results()).get_cap_table()).len());
    }
    for (1..count + 1) |question| try r.raw.send_finish(io, @intCast(question), true);
    try r.raw.send_bootstrap(io, 100);
    var probe = try r.raw.next_return(100);
    probe.deinit();
    try expect_freed_on_disconnect(io, &r);
}

/// A connection keeps `calls_max` answers of its own, in flight or returned
/// and waiting for their `Finish`, and may take the whole shared pool. A
/// call past both gets `overloaded`, and the connection stays up: holding
/// the call back would wait for those `Finish`es, which come after it.
/// `answers_shared_max` sizes the pool.
fn test_answers_past_the_table_are_overloaded(driver: Driver, options: rpc.Options) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    // The bootstrap's answer, question 0, is one of them.
    const kept = rpc.Vat.answers_per_session_max(options);
    for (1..kept + 1) |question| {
        try r.call(io, .{
            .question = @intCast(question),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
    }
    for (1..kept + 1) |question| {
        var reply = try r.raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        if (question < kept) {
            try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
        } else {
            try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
            const e = try ret.get_exception();
            try testing.expectEqual(rpc.wire.Exception.Type.overloaded, e.get_type());
        }
    }
    try testing.expectEqual(1, (try r.raw.node.vat.metrics(io)).calls_overloaded);
    // A `Finish` makes room again.
    try r.raw.send_finish(io, 1, true);
    try r.call(io, .{
        .question = kept + 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var again = try r.raw.next_return(kept + 1);
    defer again.deinit();
    const ret = try (try again.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
    try expect_freed_on_disconnect(io, &r);
}

/// A peer that holds the whole shared pool of answers cannot take another
/// connection's own: that connection's bootstrap and its `calls_max` calls
/// in flight are all answered, while the first peer's next call is
/// `overloaded`.
fn test_answers_of_one_peer_leave_others_their_own(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    const calls_max = Pair.options.calls_max;
    // Its bootstrap's answer, question 0, is one of them.
    const kept = rpc.Vat.answers_per_session_max(Pair.options);
    for (1..kept + 1) |question| {
        try r.call(io, .{
            .question = @intCast(question),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        var reply = try r.raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        const expected: rpc.wire.Return.Which = if (question < kept) .results else .exception;
        try testing.expectEqual(expected, ret.which());
    }

    const b = try r.second(io);
    const target = try b.bootstrap_export(io);
    try b.send_finish(io, 0, false);
    for (1..calls_max + 1) |question| {
        try b.send_call(io, &r.minter, .{
            .question = @intCast(question),
            .target = target,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_foo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
    }
    // Every call started: each calls back, and all are in flight at once.
    var callbacks: [calls_max]u32 = undefined;
    for (&callbacks) |*q| q.* = try b.next_call();
    for (callbacks) |q| try b.send_return_caps(io, &r.minter, q, &.{});
    // Their tasks end in any order.
    for (0..calls_max) |_| {
        var reply = try b.next_kind(.@"return");
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expect(ret.get_answer_id() >= 1 and ret.get_answer_id() <= calls_max);
        // The callbacks' results are empty, so `call_foo` fails, but it ran.
        if (ret.which() == .exception) {
            const e = try ret.get_exception();
            try testing.expect(e.get_type() != .overloaded);
        }
    }
    r.second_end(io, b);
    try expect_freed_on_disconnect(io, &r);
}

/// Review K2: a client that starts 40 calls returning capabilities, holds
/// every response, and then calls again gets an answer with the default
/// options, as from C++, which never refuses it. The vat kept only
/// `2 * calls_max` answers per connection, so the call was `overloaded`.
/// Now 40 fit the connection's own `calls_max` and the shared pool.
fn test_fan_out_holding_responses(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, .{});
    defer r.deinit(io);
    const held = 40;
    for (1..held + 2) |question| {
        try r.call(io, .{
            .question = @intCast(question),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        var reply = try r.raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
    }
    try r.raw.send_bootstrap(io, 100);
    var probe = try r.raw.next_return(100);
    defer probe.deinit();
    const ret = try (try probe.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
    try expect_freed_on_disconnect(io, &r);
}

/// The one shape that stalls a held-back peer, as with C++'s flow limit:
/// `calls_max` calls whose answers wait on callbacks to the peer, and the
/// callbacks' `Return`s sent after a call that waits for one of those
/// answers to end: the vat reads nothing behind that call.
fn stall_on_callbacks(io: Io, r: *RawMoreStuff) !void {
    const calls_max = Pair.options.calls_max;
    try r.raw.send_finish(io, 0, false);
    for (1..calls_max + 2) |question| {
        try r.call(io, .{
            .question = @intCast(question),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_foo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
    }
    var callbacks: [calls_max]u32 = undefined;
    for (&callbacks) |*q| q.* = try r.raw.next_call();
    for (callbacks) |q| try r.raw.send_return_caps(io, &r.minter, q, &.{});
    // The vat never reads the `Return`s, so its answers stay deferred.
    const vat = &r.raw.node.vat;
    for (0..100) |_| {
        try testing.expectEqual(calls_max, (try vat.sync(io)).deferred);
        try settle_pause(io);
    }
}

/// The stall ends when the peer hangs up: the driver watches a held-back
/// connection for its end, and the vat frees all it held.
fn test_callback_stall_ends_with_the_peer(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try stall_on_callbacks(io, &r);
    try expect_freed_on_disconnect(io, &r);
}

/// Shutting the vat down ends a held-back connection, whose tasks then
/// finish without being canceled.
fn test_callback_stall_ends_with_shutdown(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try stall_on_callbacks(io, &r);
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&r.raw.node.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => r.raw.node.stop(io),
    }
    try r.raw.actors.await(io);
    try r.raw.connections.await(io);
}

/// A violation among the calls held back aborts the session when its turn
/// comes: the calls behind it are dropped, and the vat frees all it held.
fn test_violation_among_held_calls_aborts(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const cap = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    // Behind the first call held back, which the vat checked as it came.
    const violation = Pair.options.calls_max + 2;
    for (1..violation + 4) |question| {
        try raw.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = cap,
            .interface_id = Streaming.type_id,
            .method_id = StreamI.id,
            .third_party = question == violation,
        });
    }
    // The first answer to end lets the held calls go: the violation
    // aborts the session then, and the calls behind it never run.
    try wait_running(io, &raw.node.vat, &impl);
    impl.fulfill(io);
    var first = (try raw.next()) orelse return error.ConnectionClosed;
    defer first.deinit();
    const ret = try (try first.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(1, ret.get_answer_id());
    try expect_abort(&raw);
    const vat = &raw.node.vat;
    while ((try vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);
    // Only the call running at the abort still holds its server. The calls
    // queued behind it fail without running once it ends, as in C++.
    var ran: u32 = 0;
    while (impl.running()) : (ran += 1) {
        impl.fulfill(io);
        _ = try vat.sync(io);
    }
    try testing.expectEqual(1, ran);
    const u = try vat.sync(io);
    const freed: rpc.Vat.Usage = .{
        .clients = 1,
        .frames_sent = u.frames_sent,
        .frames_received = u.frames_received,
    };
    try testing.expectEqual(freed, u);
}

/// Review follow-up 5: shutting a std.Io vat down ends its connections'
/// writers, so its tasks finish without being canceled.
fn test_shutdown_ends_writers(driver: Driver) !void {
    if (on_uring(driver)) return;
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(TestInterface, &impl));
    const client = try pair.bootstrap(io, TestInterface);
    try expect_foo(io, client);
    client.raw.release(io);
    rpc.IoDriver.shutdown(&pair.server.vat, io);
    rpc.IoDriver.shutdown(&pair.client.vat, io);
    // No writer waits forever.
    try pair.actors.await(io);
    try pair.connections.await(io);
    pair.server.deinit();
    pair.client.deinit();
}

// ---------------------------------------------------------------------------
// Streaming

const Streaming = t.TestStreaming;
const StreamI = Streaming.Methods.do_stream_i;
const StreamJ = Streaming.Methods.do_stream_j;

/// `TestStreamingImpl` in `test-util.h`: each stream call runs until the
/// test finishes it with `fulfill`. With `sum_on_finish`, a call counts
/// only once finished, as in `TestStreamingCancellationBug` in
/// `rpc-twoparty-test.c++`, so a canceled call would show.
const TestStreamingImpl = struct {
    i_sum: u32 = 0,
    j_sum: u32 = 0,
    j_should_throw: bool = false,
    sum_on_finish: bool = false,
    i_pending: u32 = 0,
    /// The stream call running, until `fulfill` finishes it.
    running_i: ?rpc.Deferred(StreamI) = null,
    running_j: ?rpc.Deferred(StreamJ) = null,

    const Self = @This();

    pub fn do_stream_i(self: *Self, call: rpc.Call(StreamI)) rpc.Error!void {
        assert(!self.running());
        const i = (try call.params()).get_i();
        if (self.sum_on_finish) self.i_pending = i else self.i_sum += i;
        self.running_i = call.defer_return();
    }

    pub fn do_stream_j(self: *Self, call: rpc.Call(StreamJ)) rpc.Error!void {
        assert(!self.running());
        self.j_sum += (try call.params()).get_j();
        if (self.j_should_throw) return error.Failed;
        self.running_j = call.defer_return();
    }

    pub fn finish_stream(
        self: *Self,
        call: rpc.Call(Streaming.Methods.finish_stream),
    ) rpc.Error!void {
        const results = try call.results();
        results.set_total_i(self.i_sum);
        results.set_total_j(self.j_sum);
    }

    fn running(self: *const Self) bool {
        return self.running_i != null or self.running_j != null;
    }

    /// Finishes the stream call running. Not on the actor, which starts the
    /// next call only once it has this.
    fn fulfill(self: *Self, io: Io) void {
        if (self.running_i) |d| {
            var deferred = d;
            self.running_i = null;
            if (self.sum_on_finish) self.i_sum += self.i_pending;
            return deferred.finish(io);
        }
        var deferred = self.running_j.?;
        self.running_j = null;
        deferred.finish(io);
    }
};

fn stream_i(io: Io, cap: Streaming.Client, i: u32) !rpc.Promise(StreamI) {
    var request = try cap.do_stream_i(io);
    (try request.params()).set_i(i);
    return request.send(io);
}

fn stream_j(io: Io, cap: Streaming.Client, j: u32) !rpc.Promise(StreamJ) {
    var request = try cap.do_stream_j(io);
    (try request.params()).set_j(j);
    return request.send(io);
}

/// Whether a promise's call is done, as of the last `sync` of its vat.
fn is_done(promise: anytype) bool {
    const vat = promise.raw.vat;
    return vat.promises[promise.raw.handle.index].event.isSet();
}

/// Streams `do_stream_i(1)`, `do_stream_i(2)`, and on, up to `limit`, from
/// a task, with `send_stream`: `sent` counts the sends the window let go on.
const StreamSender = struct {
    cap: Streaming.Client,
    limit: u32 = std.math.maxInt(u32),
    sent: Counter = .init(0),
    failure: ?rpc.Error = null,

    fn run(self: *StreamSender, io: Io) Io.Cancelable!void {
        while (self.sent.load(.monotonic) < self.limit) {
            const i = self.sent.load(.monotonic) + 1;
            var request = self.cap.do_stream_i(io) catch |err| return self.fail(err);
            const params = request.params() catch |err| {
                request.deinit(io);
                return self.fail(err);
            };
            params.set_i(i);
            request.send_stream(io) catch |err| return self.fail(err);
            _ = self.sent.fetchAdd(1, .release);
        }
    }

    fn fail(self: *StreamSender, err: rpc.Error) Io.Cancelable!void {
        if (err == error.Canceled) return error.Canceled;
        self.failure = err;
    }

    /// Waits until `count` sends went on.
    fn wait_sent(self: *StreamSender, io: Io, count: u32) !void {
        for (0..settle_rounds_max) |_| {
            if (self.failure) |err| return err;
            if (self.sent.load(.acquire) >= count) return;
            try settle_pause(io);
        }
        return error.NotSettled;
    }
};

/// "Streaming calls block subsequent calls" in `capability-test.c++`: a
/// local server runs one stream call at a time, and later calls, stream or
/// not, wait behind it.
fn test_streaming_blocks_later_calls(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var impl: TestStreamingImpl = .{};
    const cap = try rpc.local(Streaming, vat, io, &impl);
    defer cap.raw.release(io);

    var p1 = try stream_i(io, cap, 123);
    defer p1.deinit(io);
    var p2 = try stream_j(io, cap, 321);
    defer p2.deinit(io);
    var p3 = try stream_i(io, cap, 456);
    defer p3.deinit(io);
    var p4 = try send_now(try cap.finish_stream(io), io);
    defer p4.deinit(io);
    _ = try vat.sync(io);
    try testing.expect(!is_done(&p1) and !is_done(&p2) and !is_done(&p3) and !is_done(&p4));
    try testing.expectEqual(123, impl.i_sum);
    try testing.expectEqual(0, impl.j_sum);

    impl.fulfill(io);
    _ = try vat.sync(io);
    try testing.expect(is_done(&p1) and !is_done(&p2) and !is_done(&p3) and !is_done(&p4));
    try testing.expectEqual(123, impl.i_sum);
    try testing.expectEqual(321, impl.j_sum);

    impl.fulfill(io);
    _ = try vat.sync(io);
    try testing.expect(is_done(&p2) and !is_done(&p3) and !is_done(&p4));
    try testing.expectEqual(579, impl.i_sum);

    impl.fulfill(io);
    const response = try p4.wait(io);
    const results = try response.results();
    try testing.expectEqual(579, results.get_total_i());
    try testing.expectEqual(321, results.get_total_j());
    _ = try p3.wait(io);
}

/// "Streaming calls can be canceled" in `capability-test.c++`: a stream
/// call dropped while it waits behind another never runs.
fn test_streaming_can_be_canceled(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var impl: TestStreamingImpl = .{};
    const cap = try rpc.local(Streaming, vat, io, &impl);
    defer cap.raw.release(io);
    const before = try vat.sync(io);

    var p1 = try stream_i(io, cap, 123);
    defer p1.deinit(io);
    var p2 = try stream_j(io, cap, 321);
    var p3 = try stream_i(io, cap, 456);
    defer p3.deinit(io);
    var p4 = try send_now(try cap.finish_stream(io), io);
    defer p4.deinit(io);
    p2.deinit(io);
    _ = try vat.sync(io);
    try testing.expect(!is_done(&p4));
    try testing.expectEqual(123, impl.i_sum);
    try testing.expectEqual(0, impl.j_sum);

    impl.fulfill(io);
    _ = try vat.sync(io);
    try testing.expect(!is_done(&p4));
    // The canceled `do_stream_j` never ran, so `do_stream_i` runs at once.
    try testing.expectEqual(579, impl.i_sum);
    try testing.expectEqual(0, impl.j_sum);

    impl.fulfill(io);
    const response = try p4.wait(io);
    const results = try response.results();
    try testing.expectEqual(579, results.get_total_i());
    try testing.expectEqual(0, results.get_total_j());
    _ = before;
}

/// "Streaming call throwing cascades to following calls" in
/// `capability-test.c++`: once a stream call fails, every later call to
/// the server fails the same way.
fn test_streaming_failure_cascades(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var impl: TestStreamingImpl = .{ .j_should_throw = true };
    const cap = try rpc.local(Streaming, vat, io, &impl);
    defer cap.raw.release(io);

    var p1 = try stream_i(io, cap, 123);
    defer p1.deinit(io);
    var p2 = try stream_j(io, cap, 321);
    defer p2.deinit(io);
    var p3 = try stream_i(io, cap, 456);
    defer p3.deinit(io);
    var p4 = try send_now(try cap.finish_stream(io), io);
    defer p4.deinit(io);
    _ = try vat.sync(io);
    try testing.expect(!is_done(&p1) and !is_done(&p2) and !is_done(&p3) and !is_done(&p4));
    try testing.expectEqual(123, impl.i_sum);
    try testing.expectEqual(0, impl.j_sum);

    impl.fulfill(io);
    _ = try vat.sync(io);
    try testing.expect(is_done(&p1) and is_done(&p2) and is_done(&p3) and is_done(&p4));
    try testing.expectEqual(123, impl.i_sum);
    try testing.expectEqual(321, impl.j_sum);
    _ = try p1.wait(io);
    try testing.expectError(error.Failed, p2.wait(io));
    try testing.expectError(error.Failed, p3.wait(io));
    try testing.expectError(error.Failed, p4.wait(io));
    try testing.expectError(error.Failed, expect_finish(io, cap));
}

/// Unwraps `cap` to its local server from a task: see `Client.local_server`.
const Unwrap = struct {
    cap: rpc.Client,
    server: ?rpc.Server = null,
    done: std.atomic.Value(bool) = .init(false),

    fn run(self: *Unwrap, io: Io) Io.Cancelable!void {
        self.server = self.cap.local_server(io) catch |err| switch (err) {
            error.Canceled => return error.Canceled,
            else => null,
        };
        self.done.store(true, .release);
    }
};

/// Barriers on `vat` until `impl` runs a stream call.
fn wait_running(io: Io, vat: *rpc.Vat, impl: *const TestStreamingImpl) !void {
    for (0..settle_rounds_max) |_| {
        _ = try vat.sync(io);
        if (impl.running()) return;
        try settle_pause(io);
    }
    return error.NotSettled;
}

/// "Streaming over a chain of local and remote RPC calls" in
/// `rpc-twoparty-test.c++`: stream calls on a local promise wait for it,
/// and once it resolves to a remote capability, they go there under its
/// window. The remote server is a promise too, resolved last.
fn test_streaming_over_a_chain(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const client = try chain.add(io, driver, null);
    const server = try chain.add(io, driver, null);
    const remote = try server.promise_client();
    server.set_bootstrap(remote);
    defer remote.release(io);
    const promise = try rpc.new_promise(Streaming.Client, client);
    defer promise.client.raw.release(io);
    const window = Pair.options.calls_max / 2;
    var sender: StreamSender = .{ .cap = promise.client, .limit = window - 1 };
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    try tasks.concurrent(io, StreamSender.run, .{ &sender, io });

    // The first call waits on the promise, and so does its sender.
    for (0..10) |_| {
        _ = try client.sync(io);
        try settle_pause(io);
    }
    try testing.expectEqual(0, sender.sent.load(.acquire));
    const client_session, _ = try chain.connect(io, 0, 1);
    const cap = try client.bootstrap(io, client_session);
    promise.resolver.resolve(io, .{ .raw = cap });
    cap.release(io);
    // The last call goes out from here, after the sender's, so it surely
    // comes before `finish_stream`.
    try sender.wait_sent(io, window - 1);
    var last = try stream_i(io, promise.client, window);
    defer last.deinit(io);
    var finish = try send_now(try promise.client.finish_stream(io), io);
    defer finish.deinit(io);

    var impl: TestStreamingImpl = .{};
    const local = try server.local_client(io, rpc.Server.of(Streaming, &impl));
    server.promise_resolve(io, remote, local);
    for (0..window) |n| {
        try wait_running(io, server, &impl);
        try testing.expectEqual(@as(u32, @intCast(n + 1)), impl.i_sum);
        impl.i_sum = 0;
        _ = try client.sync(io);
        try testing.expect(!is_done(&finish));
        impl.fulfill(io);
    }
    _ = try finish.wait(io);
}

/// "Streaming over RPC then unwrap with CapabilitySet" in
/// `rpc-twoparty-test.c++`: stream calls on a promise that loops back to a
/// local server run there one at a time, and unwrapping the capability
/// waits behind them all.
fn test_streaming_then_unwrap(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    var impl: TestStreamingImpl = .{};
    const client = try chain.add(io, driver, rpc.Server.of(Streaming, &impl));
    const server = try chain.add(io, driver, null);
    const promise = try server.promise_client();
    server.set_bootstrap(promise);
    defer promise.release(io);
    const client_session, const server_session = try chain.connect(io, 0, 1);
    const cap: Streaming.Client = .{ .raw = try client.bootstrap(io, client_session) };
    defer cap.raw.release(io);
    const window = Pair.options.calls_max / 2;
    var sender: StreamSender = .{ .cap = cap, .limit = window - 1 };
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    try tasks.concurrent(io, StreamSender.run, .{ &sender, io });
    // The last call goes out from here, after the sender's, so it surely
    // comes before the unwrap.
    try sender.wait_sent(io, window - 1);
    var last = try stream_i(io, cap, window);
    defer last.deinit(io);

    var unwrap: Unwrap = .{ .cap = cap.raw };
    try tasks.concurrent(io, Unwrap.run, .{ &unwrap, io });
    _ = try client.sync(io);
    try testing.expect(!unwrap.done.load(.acquire));
    server.promise_resolve(io, promise, try server.bootstrap(io, server_session));
    for (0..window) |n| {
        try wait_running(io, client, &impl);
        try testing.expectEqual(@as(u32, @intCast(n + 1)), impl.i_sum);
        impl.i_sum = 0;
        _ = try client.sync(io);
        // Calls are queued at the server, and the unwrap behind them.
        try testing.expect(!unwrap.done.load(.acquire));
        impl.fulfill(io);
    }
    for (0..settle_rounds_max) |_| {
        if (unwrap.done.load(.acquire)) break;
        try settle_pause(io);
    } else return error.NotSettled;
    try testing.expect(unwrap.server.?.ptr == @as(*anyopaque, @ptrCast(&impl)));
}

/// A stream call sent on a pipeline, which resolves to a promise that
/// resolves to a local server: the second resolution embargoes the call,
/// and its `Return` may come while the embargo holds. Its window moved with
/// the resolutions, past the embargo, and gets the room back there.
fn test_stream_return_under_an_embargo(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const local = try raw.bootstrap_export(io);
    const cap: Streaming.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer cap.raw.release(io);
    const bootstrap = try raw.next_bootstrap();

    var first = try cap.do_stream_i(io);
    (try first.params()).set_i(1);
    try first.send_stream(io);
    const question = try raw.next_call();
    try raw.send_return_cap(io, &minter, bootstrap, .{ .sender_promise = 5 });
    try raw.send_resolve(io, 5, .{ .receiver_hosted = local });
    // A probe: the embargo's `Disembargo` comes before its answer.
    try raw.send_bootstrap(io, 1);
    var id: ?u32 = null;
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .disembargo) {
            id = (try root.get_disembargo()).get_context().get_sender_loopback();
        }
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == 1) break;
    }
    try raw.send_return_caps(io, &minter, question, &.{});
    _ = try raw.sync(io, 0);
    const embargo = id orelse return error.NotEmbargoed;
    try raw.send_disembargo(io, .{ .receiver_loopback = .{ .target = local, .id = embargo } });

    // Later calls run on the local server.
    var second = try stream_i(io, cap, 2);
    defer second.deinit(io);
    try wait_running(io, &raw.node.vat, &impl);
    try testing.expectEqual(2, impl.i_sum);
    impl.fulfill(io);
    _ = try second.wait(io);
    try expect_finish(io, cap);
}

fn expect_finish(io: Io, cap: Streaming.Client) !void {
    var promise = try send_now(try cap.finish_stream(io), io);
    defer promise.deinit(io);
    _ = try promise.wait(io);
}

/// "Streaming over RPC" in `rpc-twoparty-test.c++`: the sender goes on
/// while the stream calls in flight fit the window, here half the
/// connection's questions, and one more each time the server finishes one.
/// The call that fills the window goes out, and its sender waits.
fn test_streaming_over_rpc(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer pair.deinit(io);
    const cap = try pair.bootstrap(io, Streaming);
    defer cap.raw.release(io);
    var sender: StreamSender = .{ .cap = cap };
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    try tasks.concurrent(io, StreamSender.run, .{ &sender, io });

    const window = Pair.options.calls_max / 2;
    try sender.wait_sent(io, window - 1);
    try settle(io, &pair, 1);
    // The call that filled the window went out, and its sender waits.
    try testing.expectEqual(window - 1, sender.sent.load(.acquire));
    for (0..50) |n| {
        const i: u32 = @intCast(n);
        try testing.expectEqual(i + 1, impl.i_sum);
        impl.i_sum = 0;
        impl.fulfill(io);
        try sender.wait_sent(io, window + i);
        try settle(io, &pair, 1);
        try testing.expectEqual(window + i, sender.sent.load(.acquire));
    }
    // A canceled sender leaves its call to run.
    tasks.cancel(io);
    for (0..window) |_| {
        try settle(io, &pair, 1);
        impl.fulfill(io);
    }
    try settle(io, &pair, 0);
    try testing.expect(sender.failure == null);
}

/// "Streaming over RPC no premature cancellation when client dropped" in
/// `rpc-twoparty-test.c++`: releasing the capability leaves its stream
/// calls running.
fn test_streaming_survives_dropped_client(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{ .sum_on_finish = true };
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer pair.deinit(io);
    const cap = try pair.bootstrap(io, Streaming);

    for ([_]u32{ 123, 456 }) |i| {
        var request = try cap.do_stream_i(io);
        (try request.params()).set_i(i);
        try request.send_stream(io);
    }
    var finish = try send_now(try cap.finish_stream(io), io);
    defer finish.deinit(io);
    try testing.expectEqual(0, impl.i_sum);
    cap.raw.release(io);

    for (0..2) |_| {
        try settle(io, &pair, 1);
        try testing.expect(!impl.running_i.?.is_canceled());
        impl.fulfill(io);
    }
    const response = try finish.wait(io);
    try testing.expectEqual(579, (try response.results()).get_total_i());
    try settle(io, &pair, 0);
}

// A record's frame is as large as `Record.frame_bytes` says, for every
// kind and variant.
test "a record's frame size is known without building it" {
    const Vat = rpc.Vat;
    var ops: Vat.Ops = .{};
    ops.push(3);
    ops.push(1);
    const reasons = [_]Vat.Failure{ .init(.failed, "seven b"), .init(.failed, "eight by") };
    const failures = [_]Vat.RecordFailure{
        .{ .kind = .failed, .reason = 0 },
        .{ .kind = .failed, .reason = 1 },
        .{ .kind = .unimplemented },
    };
    var records: std.ArrayList(Vat.Record) = .empty;
    defer records.deinit(testing.allocator);
    const a = testing.allocator;
    try records.appendSlice(a, &.{
        .{ .bootstrap = 4 },
        .{ .finish = .{ .question = 4, .release = true } },
        .{ .release = .{ .id = 4, .count = 9 } },
        .{ .@"return" = .{ .id = 4, .result = .empty } },
        .{ .@"return" = .{ .id = 4, .result = .sent_elsewhere } },
        .{ .@"return" = .{ .id = 4, .result = .canceled } },
        .{ .@"return" = .{ .id = 4, .result = .{ .take_from_other = 5 } } },
        .{ .resolve = .{ .id = 4, .to = .{ .cap = .none } } },
        .{ .resolve = .{ .id = 4, .to = .{ .cap = .{ .sender_hosted = 2 } } } },
        .{ .resolve = .{ .id = 4, .to = .{ .cap = .{ .receiver_answer = .{
            .question = 9,
            .ops = .{},
        } } } } },
        .{ .resolve = .{ .id = 4, .to = .{ .cap = .{ .receiver_answer = .{
            .question = 9,
            .ops = ops,
        } } } } },
        .{ .disembargo = .{ .target = .{ .imported = 2 }, .context = .{ .sender_loopback = 1 } } },
        .{ .disembargo = .{
            .target = .{ .promised = .{ .question = 9, .ops = ops } },
            .context = .{ .receiver_loopback = 3 },
        } },
    });
    for (failures) |f| try records.appendSlice(a, &.{
        .{ .@"return" = .{ .id = 4, .result = .{ .failure = f } } },
        .{ .resolve = .{ .id = 4, .to = .{ .failure = f } } },
        .{ .abort = f },
    });
    for (records.items) |*record| {
        var buffer: Vat.RecordBuffer = .{};
        const frame = Vat.encode_record(record, &reasons, &buffer);
        try testing.expectEqual(frame.len, record.frame_bytes(&reasons));
    }
}

// Every record at its largest builds into a record buffer, and reads back.
test "records fit their buffer" {
    const Vat = rpc.Vat;
    var ops: Vat.Ops = .{};
    for (0..Vat.pipeline_ops_max) |i| ops.push(@intCast(1000 + i));
    // A longer reason, which the vat cuts.
    const long: [rpc.Vat.reason_bytes_max + 3]u8 = @splat('r');
    const reason = long[0..rpc.Vat.reason_bytes_max];
    const reasons = [_]Vat.Failure{.init(.overloaded, &long)};
    const failure: Vat.RecordFailure = .{ .kind = .overloaded, .reason = 0 };
    const largest = [_]Vat.Record{
        .{ .@"return" = .{ .id = 0xffff_fffe, .result = .{ .failure = failure } } },
        .{ .resolve = .{ .id = 7, .to = .{ .failure = failure } } },
        .{ .resolve = .{ .id = 7, .to = .{ .cap = .{ .receiver_answer = .{
            .question = 9,
            .ops = ops,
        } } } } },
        .{ .disembargo = .{
            .target = .{ .promised = .{ .question = 9, .ops = ops } },
            .context = .{ .receiver_loopback = 3 },
        } },
        .{ .abort = failure },
    };
    for (&largest) |*record| {
        var buffer: Vat.RecordBuffer = .{};
        const frame = Vat.encode_record(record, &reasons, &buffer);
        var r: Io.Reader = .fixed(frame);
        var m = try capnp.read_message(testing.allocator, &r, .{});
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        switch (record.*) {
            .@"return" => |ret| {
                const e = try (try root.get_return()).get_exception();
                try testing.expectEqual(ret.id, (try root.get_return()).get_answer_id());
                try testing.expectEqualStrings(reason, try e.get_reason());
            },
            .resolve => |res| switch (res.to) {
                .failure => try testing.expectEqualStrings(
                    reason,
                    try (try (try root.get_resolve()).get_exception()).get_reason(),
                ),
                .cap => {
                    const d = try (try root.get_resolve()).get_cap();
                    const t2 = try (try d.get_receiver_answer()).get_transform();
                    try testing.expectEqual(Vat.pipeline_ops_max, t2.len());
                    const last = Vat.pipeline_ops_max - 1;
                    try testing.expectEqual(1000 + last, t2.get(last).get_get_pointer_field());
                },
            },
            .disembargo => {
                const d = try root.get_disembargo();
                try testing.expectEqual(3, d.get_context().get_receiver_loopback());
                const pa = try (try d.get_target()).get_promised_answer();
                try testing.expectEqual(Vat.pipeline_ops_max, (try pa.get_transform()).len());
            },
            .abort => try testing.expectEqualStrings(reason, try (try root.get_abort()).get_reason()),
            else => unreachable,
        }
    }
    // A record whose session had no reason free sends its kind's name.
    var buffer: Vat.RecordBuffer = .{};
    const bare: Vat.Record = .{ .abort = .{ .kind = .disconnected } };
    var r: Io.Reader = .fixed(Vat.encode_record(&bare, &reasons, &buffer));
    var m = try capnp.read_message(testing.allocator, &r, .{});
    defer m.deinit();
    const abort = try (try m.get_root(rpc.wire.Message)).get_abort();
    try testing.expectEqual(rpc.wire.Exception.Type.disconnected, abort.get_type());
    try testing.expectEqualStrings("disconnected", try abort.get_reason());
}

test "Basic" {
    for (drivers) |driver| try test_basic(driver);
}

test "Pipelining" {
    for (drivers) |driver| try test_pipelining(driver);
}

test "Release" {
    for (drivers) |driver| try test_release(driver);
}

test "RetainAndRelease" {
    for (drivers) |driver| try test_retainandrelease(driver);
}

test "Embargo" {
    for (drivers) |driver| try test_embargo(driver);
}

test "PromiseResolve" {
    for (drivers) |driver| try test_promise_resolve(driver);
}

test "CallBrokenPromise" {
    for (drivers) |driver| try test_call_broken_promise(driver);
}

test "EmbargoUnwrap" {
    for (drivers) |driver| try test_embargo_unwrap(driver);
}

test "CapabilityServerSet" {
    for (drivers) |driver| try test_capability_server_set(driver);
}

test "unwraps take no slot" {
    for (drivers) |driver| try test_unwraps_take_no_slot(driver);
}

test "promise resolved to its own call breaks" {
    for (drivers) |driver| try test_promise_resolved_to_its_own_call(driver);
}

test "tail call on a promise resolved to its own pipeline" {
    for (drivers) |driver| try test_tail_call_on_a_promise_resolved_to_its_own_pipeline(driver);
}

test "resolver used twice" {
    for (drivers) |driver| try test_resolver_used_twice(driver);
}

test "ReleaseOnCancel" {
    for (drivers) |driver| try test_release_on_cancel(driver);
}

test "SendTwice" {
    for (drivers) |driver| try test_send_twice(driver);
}

test "EmbargoError" {
    for (drivers) |driver| try test_embargo_error(driver);
}

test "EmbargoNull" {
    for (drivers) |driver| try test_embargo_null(driver);
}

test "promise cap resolves between starting request and sending it" {
    for (drivers) |driver| try test_promise_resolves_before_send(driver);
}

test "Dropping capability during call doesn't destroy server" {
    for (drivers) |driver| try test_dropping_capability_during_call(driver);
}

test "forwarded embargoes keep their own share" {
    for (drivers) |driver| try test_forwarded_embargoes_keep_their_own_share(driver);
}

test "a forwarded answer keeps E-order" {
    for (drivers) |driver| try test_forwarded_answer_keeps_e_order(driver);
}

test "Two-hop embargo" {
    for (drivers) |driver| try test_two_hop_embargo(driver);
}

test "local: Capability.Basic" {
    for (drivers) |driver| try test_local_basic(driver);
}

test "local: Capability.Inheritance" {
    for (drivers) |driver| try test_local_inheritance(driver);
}

test "local: Capability.Pipelining" {
    for (drivers) |driver| try test_local_pipelining(driver, false);
}

test "local: use pipeline after dropping response" {
    for (drivers) |driver| try test_local_pipelining(driver, true);
}

test "Cancel" {
    for (drivers) |driver| try test_cancel(driver);
}

test "local: context.setPipeline" {
    for (drivers) |driver| try test_set_pipeline(driver, false, false);
}

test "RPC context.setPipeline" {
    for (drivers) |driver| try test_set_pipeline(driver, true, false);
}

test "pipeline built and never set" {
    for (drivers) |driver| try test_pipeline_never_set(driver);
}

test "context.setPipeline from a deferred call" {
    for (drivers) |driver| try test_set_pipeline(driver, true, true);
}

test "TailCall" {
    for (drivers) |driver| try test_tail_call(driver, .remote);
}

test "local: Capability.TailCall" {
    for (drivers) |driver| try test_tail_call(driver, .local);
}

test "tail call to a third vat" {
    for (drivers) |driver| try test_tail_call(driver, .third);
}

test "tail call to a broken capability" {
    for (drivers) |driver| try test_tail_call_to_a_broken_capability(driver);
}

test "TailCallCancel" {
    for (drivers) |driver| try test_tail_call_cancel(driver);
}

test "local: TailCallCancel" {
    for (drivers) |driver| try test_tail_call_cancel_local(driver);
}

test "dropping a call to a local server cancels it" {
    for (drivers) |driver| for ([_]bool{ false, true }) |pipelined| try test_call_cancel_local(driver, pipelined);
}

test "TailCallCancelRace" {
    for (drivers) |driver| try test_tail_call_cancel_race(driver);
}

test "tail call redirects to the caller" {
    for (drivers) |driver| try test_tail_call_redirects_to_the_caller(driver);
}

test "resultsSentElsewhere needs a tail call" {
    for (drivers) |driver| try test_results_sent_elsewhere_needs_a_tail_call(driver);
}

test "a false canceled Return breaks the protocol" {
    for (drivers) |driver| try test_false_canceled_return(driver);
}

test "settle waits for deferred calls" {
    for (drivers) |driver| try test_settle_waits_for_deferred_calls(driver);
}

test "method throws exception" {
    for (drivers) |driver| try test_method_throws_exception(driver);
}

test "call unimplemented method" {
    for (drivers) |driver| try test_call_unimplemented_method(driver);
}

test "Abort" {
    for (drivers) |driver| try test_abort(driver);
}

test "untrusted peer: too many segments" {
    for (drivers) |driver| try test_untrusted_peer_too_many_segments(driver);
}

test "untrusted peer: frame larger than a slot" {
    for (drivers) |driver| try test_untrusted_peer_frame_larger_than_a_slot(driver);
}

test "untrusted peer: call to an unknown import" {
    for (drivers) |driver| try test_untrusted_peer_call_to_an_unknown_import(driver);
}

test "untrusted peer: release of an unknown export" {
    for (drivers) |driver| try test_untrusted_peer_release_of_an_unknown_export(driver);
}

test "release races a revive" {
    for (drivers) |driver| try test_release_races_a_revive(driver);
}

test "peer cannot take the node pool" {
    for (drivers) |driver| try test_peer_cannot_take_the_node_pool(driver);
}

test "orphaned nodes count against peers" {
    for (drivers) |driver| try test_orphaned_nodes_count_against_peers(driver);
}

test "Finish releases result caps" {
    for (drivers) |driver| try test_finish_releases_result_caps(driver);
}

test "Resolve to itself or of a non-promise" {
    for (drivers) |driver| try test_resolve_to_itself_or_of_a_non_promise(driver);
}

test "takeFromOtherQuestion names an untaken redirect" {
    for (drivers) |driver| try test_take_from_other_question_names_an_untaken_redirect(driver);
}

test "calls refused overloaded fail what depends on them, as calls that failed" {
    for (drivers) |driver| try test_refused_calls_fail_what_depends_on_them(driver, false);
}

test "takeFromOtherQuestion naming a refused call not redirected breaks the protocol" {
    for (drivers) |driver| try test_refused_calls_fail_what_depends_on_them(driver, true);
}

/// Calls `echo` as question `q`, pipelined on question `on`, and expects it
/// to fail with `reason`.
fn pipeline_fails(io: Io, r: *RawMoreStuff, q: u32, on: u32, reason: []const u8) !void {
    try echo_call(io, r, q, on, null);
    var reply = try r.raw.next_return(q);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.exception, ret.which());
    try testing.expectEqualStrings(reason, try (try ret.get_exception()).get_reason());
    try r.raw.send_finish(io, q, false);
}

/// A session remembers its last eight refusals, and forgets one whose id
/// is finished or used again.
fn test_refusal_ring(driver: Driver) !void {
    const io = testing.io;
    const gone = "pipeline on a call that returned no capabilities or was finished";
    const refused = "too many answers kept";
    var options = Pair.options;
    options.answers_shared_max = 3;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    const kept = rpc.Vat.answers_per_session_max(options);
    for (1..kept) |q| try echo_call(io, &r, @intCast(q), null, 7);
    for (1..kept) |q| {
        var reply = try r.raw.next_return(@intCast(q));
        reply.deinit();
    }
    const first: u32 = kept;
    for (0..9) |k| {
        const q = first + @as(u32, @intCast(k));
        try echo_call(io, &r, q, null, 7);
        var reply = try r.raw.next_return(q);
        reply.deinit();
    }
    // Room for one call at a time, each finished before the next.
    try r.raw.send_finish(io, 1, true);
    try pipeline_fails(io, &r, 1000, first, gone);
    try pipeline_fails(io, &r, 1001, first + 1, refused);
    try pipeline_fails(io, &r, 1002, first + 8, refused);
    try r.raw.send_finish(io, first + 1, false);
    try pipeline_fails(io, &r, 1003, first + 1, gone);
    try echo_call(io, &r, first + 2, null, 7);
    {
        var reply = try r.raw.next_return(first + 2);
        reply.deinit();
    }
    try r.raw.send_finish(io, first + 2, true);
    try pipeline_fails(io, &r, 1004, first + 2, gone);
    try testing.expectEqual(1, (try r.raw.node.vat.sync(io)).sessions);
}

test "a session forgets refusals past its last eight, and finished or reused ones" {
    for (drivers) |driver| try test_refusal_ring(driver);
}

test "tail call to its own pipeline" {
    for (drivers) |driver| try test_tail_call_to_its_own_pipeline(driver);
}

test "takeFromOtherQuestion cannot close a cycle" {
    for (drivers) |driver| try test_take_from_other_question_cannot_close_a_cycle(driver);
}

test "returned question outlives its session" {
    for (drivers) |driver| try test_returned_question_outlives_its_session(driver);
}

test "Finish before Return gets canceled" {
    for (drivers) |driver| try test_finish_before_return_gets_canceled(driver);
}

test "rejected Return fails its promise" {
    for (drivers) |driver| try test_rejected_return_fails_its_promise(driver);
}

test "Return aborts its session midway" {
    for (drivers) |driver| try test_return_aborts_its_session_midway(driver);
}

test "import sent again while released" {
    for (drivers) |driver| try test_import_sent_again_while_released(driver);
}

test "re-exported promise resolves with its import" {
    for (drivers) |driver| try test_reexported_promise_resolves_with_its_import(driver);
}

test "Finish cancels a forwarded call" {
    for (drivers) |driver| try test_finish_cancels_a_forwarded_call(driver);
}

test "pipeline resolved to itself" {
    for (drivers) |driver| try test_pipeline_resolved_to_itself(driver);
}

test "pipelines resolved to each other" {
    for (drivers) |driver| try test_pipelines_resolved_to_each_other(driver);
}

test "call on its own answer" {
    for (drivers) |driver| try test_call_on_its_own_answer(driver);
}

test "pipeline cycle freed on disconnect" {
    for (drivers) |driver| try test_pipeline_cycle_freed_on_disconnect(driver);
}

test "Resolve cycle through an embargo" {
    for (drivers) |driver| try test_resolve_cycle_through_an_embargo(driver);
}

test "fuzz: random rpc.capnp messages" {
    for (drivers) |driver| try test_fuzz(driver);
}

test "Return without caps needs no Finish" {
    for (drivers) |driver| try test_return_without_caps_needs_no_finish(driver);
}

test "shutdown with a full outbox" {
    for (drivers) |driver| try test_shutdown_with_a_full_outbox(driver);
}

test "peer that stops reading is held back" {
    for (drivers) |driver| try test_peer_that_stops_reading_is_held_back(driver);
}

test "calls over the limit wait" {
    for (drivers) |driver| try test_calls_over_the_limit_wait(driver);
}

test "calls returning caps past the limit" {
    for (drivers) |driver| try test_calls_returning_caps_past_the_limit(driver);
}

test "fan-out holding responses" {
    for (drivers) |driver| try test_fan_out_holding_responses(driver);
}

test "answers of one peer leave others their own" {
    for (drivers) |driver| try test_answers_of_one_peer_leave_others_their_own(driver);
}

/// Whether the `Return` for `answer` carries results, or else an
/// `overloaded` exception.
fn next_return_has_results(raw: *Raw, answer: u32) !bool {
    var reply = try raw.next_return(answer);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    if (ret.which() == .results) return true;
    try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
    const e = try ret.get_exception();
    try testing.expectEqual(rpc.wire.Exception.Type.overloaded, e.get_type());
    return false;
}

/// With the shared slots held by one peer's results, another peer's calls
/// are answered `overloaded`, its reader still reads its `Finish`es with
/// the slot it keeps, and neither session aborts.
fn test_starved_peer_reads_and_is_refused(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    // Results stay until their `Finish`, each in a slot.
    const tries = 3 * options.calls_max;
    var question: u32 = 1;
    while (question <= tries) : (question += 1) {
        try r.call(io, .{
            .question = question,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        if (!try next_return_has_results(&r.raw, question)) break;
    }
    try testing.expect(question <= tries);
    // The first peer's frames took the shared slot left: hold it, so only
    // its results' do.
    const vat = &r.raw.node.vat;
    _ = try vat.sync(io);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    defer for (taken.items) |s| vat.slots_free.put(io, s);
    const b = try r.second(io);
    defer r.second_end(io, b);
    for (0..3) |i| {
        const id: u32 = @intCast(i);
        try b.send_bootstrap(io, id);
        try testing.expect(!try next_return_has_results(b, id));
        try b.send_finish(io, id, true);
    }
    try testing.expectEqual(2, (try vat.sync(io)).sessions);
    // Two `Finish`es free two slots of the first peer's results: the
    // `Bootstrap` takes one and leaves one.
    try r.raw.send_finish(io, 1, true);
    try r.raw.send_finish(io, 2, true);
    try b.send_bootstrap(io, 3);
    try testing.expect(try next_return_has_results(b, 3));
    try testing.expectEqual(2, (try vat.sync(io)).sessions);
}

test "a starved peer still reads, and its calls are refused, not its session" {
    for (drivers) |driver| try test_starved_peer_reads_and_is_refused(driver);
}

/// With no shared slot free, frames that come in one read after a refused
/// `Bootstrap` are read from the session's own slot once the `Bootstrap` is
/// done with it: the io_uring driver would otherwise wait for a slot to
/// move them to, which only their `Finish` could free.
fn test_frames_after_one_read_with_no_slot(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    const vat = &r.raw.node.vat;
    _ = try vat.sync(io);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    defer for (taken.items) |s| vat.slots_free.put(io, s);
    const b = try r.second(io);
    defer r.second_end(io, b);
    var buffer: [4096]u8 = undefined;
    var w = b.stream.writer(io, &buffer);
    for ([_]u32{ 0, 1 }) |id| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(id);
        try capnp.write_message(&w.interface, &msg);
        if (id == 1) break;
        var finish: capnp.MessageBuilder = try .init(testing.allocator);
        defer finish.deinit();
        const f = try (try finish.init_root(rpc.wire.Message)).init_finish();
        f.set_question_id(id);
        try capnp.write_message(&w.interface, &finish);
    }
    try w.interface.flush();
    try testing.expect(!try next_return_has_results(b, 0));
    try testing.expect(!try next_return_has_results(b, 1));
}

test "frames read together after a refused call go with no slot free" {
    for (drivers) |driver| try test_frames_after_one_read_with_no_slot(driver);
}

/// A reader whose session's own slot holds a frame takes a shared slot only
/// once its peer sends: one idle on the connection holds none.
fn test_idle_reader_holds_no_shared_slot(driver: Driver) !void {
    const io = testing.io;
    var impl: DeferFoo = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const target = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    try send_foo(&raw, io, &minter, 1, target);
    const vat = &raw.node.vat;
    while ((try vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
    try io.sleep(.fromMilliseconds(20), .awake);
    // Shared slots: those in use hold messages, and none is a reader's.
    _ = try vat.sync(io);
    const shared = vat.slots.len - vat.options.sessions_max;
    var in_use: usize = 0;
    for (vat.slots) |*slot| {
        in_use += @intFromBool(slot.reserve_of == std.math.maxInt(u16) and slot.state != .free);
    }
    var reserves: usize = 0;
    for (vat.sessions) |*s| reserves += @intFromBool(s.reserve.load(.acquire) != std.math.maxInt(u32));
    try testing.expectEqual(shared - in_use, try free_slots(io, vat) - reserves);
    impl.hold = false;
    _ = try impl.finish_all(io);
    var reply = try raw.next_return(1);
    reply.deinit();
}

test "a reader idle on its connection holds no shared slot" {
    for (drivers) |driver| try test_idle_reader_holds_no_shared_slot(driver);
}

test "answers past the table are overloaded" {
    var small = Pair.options;
    small.answers_shared_max = 3;
    // A pool larger than a session's share.
    const wide = comptime blk: {
        var o = Pair.options;
        o.sessions_max = 8;
        break :blk o;
    };
    const pool = wide.calls_max * (wide.sessions_max + 1);
    comptime assert(rpc.Vat.answers_per_session_max(wide) < pool);
    for (drivers) |driver| {
        try test_answers_past_the_table_are_overloaded(driver, Pair.options);
        try test_answers_past_the_table_are_overloaded(driver, small);
        try test_answers_past_the_table_are_overloaded(driver, wide);
    }
}

test "callback stall ends with the peer" {
    for (drivers) |driver| try test_callback_stall_ends_with_the_peer(driver);
}

test "callback stall ends with shutdown" {
    for (drivers) |driver| try test_callback_stall_ends_with_shutdown(driver);
}

test "violation among held calls aborts" {
    for (drivers) |driver| try test_violation_among_held_calls_aborts(driver);
}

test "shutdown ends writers" {
    for (drivers) |driver| try test_shutdown_ends_writers(driver);
}

test "Streaming calls block subsequent calls" {
    for (drivers) |driver| try test_streaming_blocks_later_calls(driver);
}

test "Streaming calls can be canceled" {
    for (drivers) |driver| try test_streaming_can_be_canceled(driver);
}

test "Streaming call throwing cascades to following calls" {
    for (drivers) |driver| try test_streaming_failure_cascades(driver);
}

test "Streaming over RPC" {
    for (drivers) |driver| try test_streaming_over_rpc(driver);
}

test "Streaming over RPC no premature cancellation when client dropped" {
    for (drivers) |driver| try test_streaming_survives_dropped_client(driver);
}

test "Streaming over a chain of local and remote RPC calls" {
    for (drivers) |driver| try test_streaming_over_a_chain(driver);
}

test "A stream call returns under an embargo" {
    for (drivers) |driver| try test_stream_return_under_an_embargo(driver);
}

test "Streaming over RPC then unwrap with CapabilitySet" {
    for (drivers) |driver| try test_streaming_then_unwrap(driver);
}

/// Sends call `question` on `promisedAnswer(on).field0`, an `echo` whose
/// params hold `copies` capability pointers that all name cap table entry
/// 0, a senderHosted `cap`. Copying it adds one table entry per pointer.
fn send_call_repeated_cap(r: *RawMoreStuff, io: Io, question: u32, on: u32, cap: u32, copies: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const c = try (try msg.init_root(rpc.wire.Message)).init_call();
    c.set_question_id(question);
    c.set_interface_id(MoreStuff.type_id);
    c.set_method_id(MoreStuff.Methods.echo.id);
    const pa = try (try c.init_target()).init_promised_answer();
    pa.set_question_id(on);
    (try pa.init_transform(1)).get(0).set_get_pointer_field(0);
    const params = try c.init_params();
    var buffer: [1]rpc.Client = undefined;
    var table: capnp.CapTable = .{ .clients = &buffer };
    msg.set_cap_table(&table);
    const list = try params.get_content().init_list(.pointer, copies);
    for (0..copies) |i| {
        for (table.items()) |cl| cl.release(io);
        table.count = 0;
        try list.get_pointer(@intCast(i)).set_capability(r.minter.client);
    }
    for (table.items()) |cl| cl.release(io);
    (try params.init_cap_table(1)).get(0).set_sender_hosted(cap);
    try r.raw.send_message(io, &msg);
}

fn test_forwarded_cap_table_overflow(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    // The vat echoes capability 7 of this peer: its answer holds import 7.
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    // A call on it comes back here, so the vat copies its params, one cap
    // table entry per pointer: one more than the table holds.
    try send_call_repeated_cap(&r, io, 2, 1, 8, Pair.options.caps_per_message_max + 1);
    var ret = try r.raw.next_return(2);
    ret.deinit();
    try expect_freed_on_disconnect(io, &r);
}

test "a forwarded message with more cap pointers than its cap table frees everything" {
    for (drivers) |driver| try test_forwarded_cap_table_overflow(driver);
}

/// A `Call` (question 6, on `promisedAnswer(2)`) whose params struct
/// pointer claims 16 data words that run past the end of its segment.
const call_with_bad_params = "00000000150000000000000001000100020000000000000000000000030003000600000006000000cf334178f90bc7dd0000000000000000080000000100010014000000100002000000000000000000000000000100000000000000010001000200000000000000000000000000000004000000000001000500000017000000030000000000000004000000010001000400000000000000000000000100010006000000000000000000000000000000";

fn test_call_with_bad_params(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    var frame: [call_with_bad_params.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&frame, call_with_bad_params);
    try r.raw.send(io, &frame);
    try expect_abort(&r.raw);
    try expect_freed_on_disconnect(io, &r);
}

test "a call with a malformed params pointer frees its answer" {
    for (drivers) |driver| try test_call_with_bad_params(driver);
}

/// A `Call` (question 1, on `promisedAnswer(0)`) whose params cap table
/// list pointer runs past the end of its segment.
const call_with_bad_cap_table = "00000000120000000000000001000100020000000000000000000000030003000100000000000000cf334178f90bc7dd0000000000000000080000000100010014000000000002000000000000000000000000000100000000000000010001000000000000000000000000000000000000000000000000000140000017000000040000000100010001000000070000000000000000000000";

/// As in `rpc.c++`, a malformed cap table in a call breaks the protocol,
/// as it does in a return.
fn test_call_with_bad_cap_table(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    var frame: [call_with_bad_cap_table.len / 2]u8 = undefined;
    _ = try std.fmt.hexToBytes(&frame, call_with_bad_cap_table);
    try r.raw.send(io, &frame);
    try expect_abort(&r.raw);
    try expect_freed_on_disconnect(io, &r);
}

test "a call with a malformed cap table aborts" {
    for (drivers) |driver| try test_call_with_bad_cap_table(driver);
}

/// The vat fills its questions to the raw peer, pipelines a call on the
/// first one's results, which waits for a free question, and drops the
/// first promise: the waiting call holds the question's last reference.
/// The peer then returns it with no caps and `noFinishNeeded`, as
/// `rpc.c++` does for results without capabilities, or echoes the call
/// back as `unimplemented`.
fn test_return_frees_held_question(driver: Driver, unimplemented: bool) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: t.TestMoreStuff.Client = .{
        .raw = try raw.node.vat.bootstrap(io, raw.session),
    };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    _ = try raw.sync(io, 0);
    var finish = try raw.next_kind(.finish);
    finish.deinit();

    var promises: [Pair.options.calls_max]rpc.Promise(t.TestMoreStuff.Methods.get_held) = undefined;
    var questions: [Pair.options.calls_max]u32 = undefined;
    for (&promises, &questions) |*p, *q| {
        p.* = try send_now(try client.get_held(io), io);
        q.* = try raw.next_call();
    }
    defer for (promises[1..]) |*p| p.deinit(io);
    const cap = try promises[0].pipeline().get_cap(io);
    var foo = try send_now(try cap.foo(io), io);
    defer foo.deinit(io);
    cap.raw.release(io);
    _ = try raw.sync(io, 0);
    promises[0].deinit(io);
    _ = try raw.sync(io, 0);

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const root = try msg.init_root(rpc.wire.Message);
    if (unimplemented) {
        const c = try (try root.init_unimplemented()).init_call();
        c.set_question_id(questions[0]);
        _ = try c.init_target();
    } else {
        const ret = try root.init_return();
        ret.set_answer_id(questions[0]);
        ret.set_no_finish_needed(true);
        _ = try ret.init_results();
    }
    try raw.send_message(io, &msg);
    _ = try raw.sync(io, 0);
    // The question's turn ended, so the waiting call went out.
    _ = try raw.next_call();
}

test "a Return for a question only a waiting call holds" {
    for (drivers) |driver| try test_return_frees_held_question(driver, false);
}

test "an unimplemented echo of a question only a waiting call holds" {
    for (drivers) |driver| try test_return_frees_held_question(driver, true);
}

/// As above, with two calls waiting on the first question's results and a
/// `Return` that needs a `Finish`. The `Return` settles the question once
/// its `Finish` is queued; the `Finish` names the question the waiting
/// calls target, so it goes behind both of them, though they go out only
/// once the frame is handled, and the second only once the peer returns
/// another question.
fn test_finish_behind_calls_naming_it(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: t.TestMoreStuff.Client = .{
        .raw = try raw.node.vat.bootstrap(io, raw.session),
    };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    _ = try raw.sync(io, 0);
    var finish = try raw.next_kind(.finish);
    finish.deinit();

    var promises: [Pair.options.calls_max]rpc.Promise(t.TestMoreStuff.Methods.get_held) = undefined;
    var questions: [Pair.options.calls_max]u32 = undefined;
    for (&promises, &questions) |*p, *q| {
        p.* = try send_now(try client.get_held(io), io);
        q.* = try raw.next_call();
    }
    defer for (promises[1..]) |*p| p.deinit(io);
    const cap = try promises[0].pipeline().get_cap(io);
    var foos: [2]rpc.Promise(TestInterface.Methods.foo) = undefined;
    for (&foos) |*f| f.* = try send_now(try cap.foo(io), io);
    defer for (&foos) |*f| f.deinit(io);
    cap.raw.release(io);
    _ = try raw.sync(io, 0);
    promises[0].deinit(io);
    _ = try raw.sync(io, 0);

    try raw.send_return_caps(io, &minter, questions[0], &.{});
    _ = try raw.sync(io, 0);
    var calls: u32 = 0;
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        switch (root.which()) {
            .call => {
                const target = try (try root.get_call()).get_target();
                try testing.expectEqual(.promised_answer, target.which());
                const pa = try target.get_promised_answer();
                try testing.expectEqual(questions[0], pa.get_question_id());
                calls += 1;
                // The first took the freed question; the second waits for
                // another, and the `Finish` behind it.
                if (calls == 1) {
                    var msg: capnp.MessageBuilder = try .init(testing.allocator);
                    defer msg.deinit();
                    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
                    ret.set_answer_id(questions[1]);
                    ret.set_no_finish_needed(true);
                    _ = try ret.init_results();
                    try raw.send_message(io, &msg);
                }
            },
            .finish => {
                if ((try root.get_finish()).get_question_id() != questions[0]) continue;
                try testing.expectEqual(2, calls);
                return;
            },
            else => {},
        }
    }
}

test "a returned question's Finish goes behind the waiting calls naming it" {
    for (drivers) |driver| try test_finish_behind_calls_naming_it(driver);
}

/// Peer A gives the vat a promise, which peer B gets from it. When A goes
/// away, B hears that the promise broke, as when A resolves it to an
/// exception, and as `rpc.c++` rejects each import's promise.
fn test_reexported_promise_on_disconnect(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 7 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);
    try b.send_call(io, &a.minter, .{
        .question = 1,
        .target = bootstrap_b,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_held.id,
    });
    var reply = try b.next_return(1);
    const promise_id = blk: {
        defer reply.deinit();
        var r = try (try reply.get_root(rpc.wire.Message)).get_return();
        const caps = try (try r.get_results()).get_cap_table();
        break :blk caps.get(0).get_sender_promise();
    };
    a.raw.stream.shutdown(io, .both) catch {};
    const vat = &a.raw.node.vat;
    while ((try vat.sync(io)).sessions > 1) try io.sleep(.fromMilliseconds(1), .awake);
    // The `Resolve` goes out before the answer to a later bootstrap.
    try b.send_bootstrap(io, 2);
    var broken = false;
    while (true) {
        var m = (try b.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .resolve) {
            var r = try root.get_resolve();
            try testing.expectEqual(promise_id, r.get_promise_id());
            broken = r.which() == .exception;
        }
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == 2) break;
    }
    try testing.expect(broken);
}

test "a promise passed on breaks for its holder when its exporter goes away" {
    for (drivers) |driver| try test_reexported_promise_on_disconnect(driver);
}

/// A chain of promises the peer resolves each to the next. Dropping its
/// head frees every link, which must not take a stack frame per link: at
/// this length, recursion overflows a Debug build's stack.
fn test_long_forward_chain(driver: Driver) !void {
    const io = testing.io;
    const links = 20_000;
    var options = Pair.options;
    options.sessions_max = 1;
    options.caps_max = links + 8;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 1 }},
    });
    var ret = try r.raw.next_return(1);
    ret.deinit();
    for (1..links) |i| {
        try r.raw.send_resolve(io, @intCast(i), .{ .sender_promise = @intCast(i + 1) });
        if (i % 512 == 0) _ = try r.raw.sync(io, 0);
    }
    try testing.expect((try r.raw.sync(io, 0)).clients > links);
    try expect_freed_on_disconnect(io, &r);
}

test "a long chain of resolved promises frees without recursion" {
    for (drivers) |driver| try test_long_forward_chain(driver);
}

test "a local pipeline path past the limit fails" {
    // Recursive structs make pipeline paths of any length.
    var pipeline: t.TestAllTypes.Pipeline = .{ .raw = .{ .vat = undefined, .promise = .{} } };
    for (0..rpc.Vat.pipeline_ops_max) |_| pipeline = pipeline.get_struct_field();
    try testing.expectEqual(rpc.Vat.pipeline_ops_max, pipeline.raw.ops.count);
    pipeline = pipeline.get_struct_field();
    try testing.expectError(error.Overloaded, pipeline.raw.client(testing.io));
}

test "the io_uring driver opens more connections at once than its ring holds" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    const n = 300;
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, .{
        .sessions_max = n,
        .calls_max = 1,
        .message_bytes_max = 16 * 1024,
        .caps_max = 4,
        .caps_per_message_max = 4,
    });
    defer vat.deinit();
    var driver: rpc.UringDriver = undefined;
    try driver.init(&vat, testing.allocator);
    defer driver.deinit();
    var peers: [n]Io.net.Stream = undefined;
    // One listener: one per connection leaves hundreds of ports in
    // TIME_WAIT each run, and later runs then fail with AddressInUse.
    var address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    for (&peers) |*peer| {
        peer.* = try listener.socket.address.connect(io, .{ .mode = .stream });
        _ = try driver.attach(io, try listener.accept(io));
    }
    defer for (peers) |peer| peer.close(io);
    // Every `.open` waits in the inbox: the loop's first turn queues a read
    // on each connection.
    var loop = try io.concurrent(rpc.UringDriver.run, .{&driver});
    _ = try vat.sync(io);
    driver.shutdown(io);
    try loop.await(io);
}

fn sync_task(vat: *rpc.Vat, io: Io) rpc.Error!rpc.Vat.Usage {
    return vat.sync(io);
}

/// An actor that starts late: applies the first commands posted.
fn late_actor(vat: *rpc.Vat, io: Io) void {
    io.sleep(.fromMilliseconds(50), .awake) catch {};
    var buffer: [4]rpc.Vat.Command = undefined;
    const n = vat.inbox.getUncancelable(io, &buffer, 1) catch return;
    for (buffer[0..n]) |command| vat.apply(command);
}

test "a canceled sync returns only after the actor applied its barrier" {
    const io = testing.io;
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, Pair.options);
    defer vat.deinit();
    var actor = try io.concurrent(late_actor, .{ &vat, io });
    defer actor.await(io);
    var task = try io.concurrent(sync_task, .{ &vat, io });
    while (!vat.inbox_pending()) try io.sleep(.fromMicroseconds(100), .awake);
    // The actor writes the barrier's usage into the task's frame.
    try testing.expectError(error.Canceled, task.cancel(io));
    try testing.expect(!vat.inbox_pending());
}

fn attach_task(node: *Node, io: Io, group: *Io.Group, stream: Io.net.Stream) rpc.Error!u16 {
    return node.attach(io, group, stream);
}

/// `attach` waits to post `.open` while no actor empties a full inbox, and
/// is canceled: the session is free again.
fn test_canceled_attach(driver: Driver) !void {
    const io = testing.io;
    var node: Node = .{ .vat = undefined, .driver = driver };
    try node.vat.init(testing.allocator, io, Pair.options);
    defer node.vat.deinit();
    if (builtin.os.tag == .linux and driver == .uring) try node.uring.init(&node.vat, testing.allocator);
    defer if (builtin.os.tag == .linux and driver == .uring) node.uring.deinit();
    while ((try node.vat.inbox.putUncancelable(io, &.{.dropped}, 0)) == 1) {}
    const a, const b = try loopback(io);
    defer a.close(io);
    var group: Io.Group = .init;
    defer group.cancel(io);
    var task = try io.concurrent(attach_task, .{ &node, io, &group, b });
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expectError(error.Canceled, task.cancel(io));
    b.close(io);
    var free: [Pair.options.sessions_max]u16 = undefined;
    const n = try node.vat.session_free.getUncancelable(io, &free, 0);
    try testing.expectEqual(Pair.options.sessions_max, n);
}

test "a canceled attach frees its session" {
    for (drivers) |driver| try test_canceled_attach(driver);
}

test "a bootstrap client released before the actor applies its bootstrap" {
    const io = testing.io;
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, Pair.options);
    defer vat.deinit();
    const session = try vat.session_take(io);
    vat.apply(.{ .open = .{ .session = session } });
    const client = try vat.bootstrap(io, session);
    client.release(io);
    // The actor's batch, which the bootstrap came after, ends: it frees
    // the client and its promise. The next batch holds the bootstrap.
    vat.drain_dropped();
    var batch: [8]rpc.Vat.Command = undefined;
    const n = try vat.inbox.getUncancelable(io, &batch, 0);
    for (batch[0..n]) |command| vat.apply(command);
    vat.flush_wakes();
    // No question was asked for the freed promise.
    const s = &vat.sessions[session];
    try testing.expectEqual(0, s.questions);
    var out: [8]u32 = undefined;
    _ = try s.outbox.getUncancelable(io, &out, 0);
}

/// A call returns a capability of the caller's own, and more clients than
/// `calls_max` were pipelined on that result path and called meanwhile, as
/// tasks that each take their own client do. One embargo orders them all.
fn test_embargoes_on_one_path(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);
    var order: TestCallOrderImpl = .{};
    const local = try pair.client.vat.local_client(io, rpc.Server.of(t.TestCallOrder, &order));
    defer local.release(io);
    var request = try client.echo(io);
    try (try request.params()).set_cap(.{ .raw = local });
    var promise = try request.send(io);
    defer promise.deinit(io);
    const n = Pair.options.calls_max + 1;
    var pipelines: [n]t.TestCallOrder.Client = undefined;
    var sequences: [n]CallSequence = undefined;
    for (&pipelines, &sequences) |*p, *s| {
        p.* = try promise.pipeline().get_cap(io);
        s.* = try call_sequence(io, p.*, 0);
    }
    defer for (pipelines) |p| p.raw.release(io);
    for (&sequences) |*s| _ = try sequence_of(io, s);
}

test "more pipelined clients on one path than calls_max share one embargo" {
    for (drivers) |driver| try test_embargoes_on_one_path(driver);
}

/// The server holds a call that waits on a promise of the client's, and
/// shuts down: the call's wait fails, as the session ends with the vat.
fn test_shutdown_ends_waits(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);
    const resolver = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    defer resolver.client.raw.release(io);
    var request = try client.call_foo_when_resolved(io);
    try (try request.params()).set_cap(resolver.client);
    var promise = try request.send(io);
    defer promise.deinit(io);
    while ((try pair.server.vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&pair.server.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) pair.server.uring.shutdown(io) else unreachable,
    }
    var done: std.atomic.Value(bool) = .init(false);
    var watcher = try io.concurrent(await_group, .{ io, &impl.tasks, &done });
    defer watcher.cancel(io) catch {};
    if (!try done_soon(io, &done)) return error.ServerCallWaits;
    try testing.expectError(error.Disconnected, promise.wait(io));
}

test "a vat that shuts down fails the calls that wait on its peers" {
    for (drivers) |driver| try test_shutdown_ends_waits(driver);
}

/// A call sent after its vat shut down fails, instead of waiting for an
/// actor that no longer runs.
fn test_send_after_shutdown(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&pair.client.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) pair.client.uring.shutdown(io) else unreachable,
    }
    // Until the actor applied it.
    while (true) {
        _ = pair.client.vat.sync(io) catch |err| {
            try testing.expectEqual(error.Closed, err);
            break;
        };
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    // Each use fails at once and keeps nothing, so none waits for an entry
    // that nothing frees any more: more of them than the vat has.
    var done: std.atomic.Value(bool) = .init(false);
    var uses = try io.concurrent(use_after_shutdown, .{ io, client.raw, &done });
    defer uses.cancel(io) catch {};
    if (!try done_soon(io, &done)) return error.UseWaits;
    try uses.await(io);
}

fn use_after_shutdown(io: Io, c: rpc.Client, done: *std.atomic.Value(bool)) !void {
    defer done.store(true, .release);
    const vat = c.vat.?;
    for (0..vat.promises.len + vat.slots.len) |_| {
        const client: t.TestMoreStuff.Client = .{ .raw = c };
        try testing.expectError(error.Closed, client.get_call_sequence(io));
        try testing.expectError(error.Closed, vat.bootstrap(io, 0));
        try testing.expectError(error.Closed, vat.local_server(io, c));
    }
}

test "a call sent after shutdown fails" {
    for (drivers) |driver| try test_send_after_shutdown(driver);
}

/// The peer returns a call with `releaseParamCaps`, true by default and
/// what a Level 0 peer sends: the vat releases the export the params added,
/// as `rpc.c++` releases `paramExports`, so the peer's own `Release` of it
/// is then a violation.
fn test_release_param_caps(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: MoreStuff.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const local = try raw.node.vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    var request = try client.call_foo(io);
    try (try request.params()).set_cap(.{ .raw = local });
    local.release(io);
    var promise = try request.send(io);
    defer promise.deinit(io);
    var call_message = try raw.next_kind(.call);
    const question, const exported = blk: {
        defer call_message.deinit();
        const call = try (try call_message.get_root(rpc.wire.Message)).get_call();
        const caps = try (try call.get_params()).get_cap_table();
        try testing.expectEqual(1, caps.len());
        break :blk .{ call.get_question_id(), caps.get(0).get_sender_hosted() };
    };
    {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(question);
        _ = try (try ret.init_results()).get_content().init_struct(0, 0);
        try testing.expect(ret.get_release_param_caps());
        try raw.send_message(io, &msg);
    }
    _ = try promise.wait(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const release = try (try msg.init_root(rpc.wire.Message)).init_release();
    release.set_id(exported);
    release.set_reference_count(1);
    try raw.send_message(io, &msg);
    try raw.expect_violation(io, 9);
}

test "a Return with releaseParamCaps releases the params' exports" {
    for (drivers) |driver| try test_release_param_caps(driver);
}

/// Echoes `m` back to the vat as `unimplemented`, as a Level 0 peer does.
fn echo_unimplemented(raw: *Raw, io: Io, m: *capnp.Message) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    try (try msg.init_root(rpc.wire.Message)).set_unimplemented(try m.get_root(rpc.wire.Message));
    try raw.send_message(io, &msg);
}

/// A peer that echoes `Bootstrap` fails the bootstrap, as it fails an
/// echoed call, instead of leaving it waiting.
fn test_echoed_bootstrap(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    const client: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    var bootstrap = try raw.next_kind(.bootstrap);
    defer bootstrap.deinit();
    try echo_unimplemented(&raw, io, &bootstrap);
    _ = try raw.sync(io, 0);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    _ = try raw.sync(io, 0);
    try testing.expect(promise.failure() != null);
}

test "an echoed Bootstrap fails the bootstrap" {
    for (drivers) |driver| try test_echoed_bootstrap(driver);
}

/// A peer that echoes a `Resolve` never took the export it carried: the
/// vat releases it, as `rpc.c++` does, so the peer's own `Release` of it
/// is then a violation.
fn test_echoed_resolve(driver: Driver) !void {
    const io = testing.io;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, Pair.options);
    defer a.deinit(io);
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 7 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);
    _ = try get_held_promise(b, io, &a.minter, bootstrap_b, 1);
    // A resolves its promise to its capability 8: B hears of it.
    try a.raw.send_resolve(io, 7, .{ .sender_hosted = 8 });
    var resolve = try b.next_kind(.resolve);
    defer resolve.deinit();
    const cap = try (try (try resolve.get_root(rpc.wire.Message)).get_resolve()).get_cap();
    try testing.expectEqual(rpc.wire.CapDescriptor.Which.sender_hosted, cap.which());
    try echo_unimplemented(b, io, &resolve);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const release = try (try msg.init_root(rpc.wire.Message)).init_release();
    release.set_id(cap.get_sender_hosted());
    release.set_reference_count(1);
    try b.send_message(io, &msg);
    try b.expect_violation(io, 9);
}

test "an echoed Resolve releases its export" {
    for (drivers) |driver| try test_echoed_resolve(driver);
}

/// A message of many small objects fills its slot: no room is stranded at
/// the end of a segment the builder moved past.
fn test_many_small_objects_fill_a_slot(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    var pair: Pair = undefined;
    const client = try more_stuff(&pair, io, driver, &impl);
    defer pair.deinit(io);
    defer impl.deinit();
    defer client.raw.release(io);
    // Only built, never sent.
    const extends: t.TestExtends.Client = .{ .raw = client.raw };
    var request = try extends.corge(io);
    defer request.deinit(io);
    // About 48 KiB of 64 KiB: 1500 texts of three words and their pointers.
    comptime assert(Pair.options.message_bytes_max == 64 * 1024);
    const list = try (try request.params()).init_text_list(1500);
    for (0..list.len()) |i| try list.set(@intCast(i), "0123456789abcdef");
}

test "a message of many small objects fills its slot" {
    for (drivers) |driver| try test_many_small_objects_fill_a_slot(driver);
}

/// A frame one word over `message_bytes_max` is refused; the slot
/// holds exactly `message_bytes_max` bytes.
fn test_frame_one_word_over(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    const body_bytes = Pair.options.message_bytes_max;
    var header: [8]u8 = @splat(0);
    std.mem.writeInt(u32, header[4..8], body_bytes / 8, .little);
    try raw.send(io, &header);
    const body = try testing.allocator.alloc(u8, body_bytes);
    defer testing.allocator.free(body);
    @memset(body, 0);
    raw.send(io, body) catch {};
    try drain(&raw);
}

test "a frame one word over message_bytes_max is refused" {
    for (drivers) |driver| try test_frame_one_word_over(driver);
}

/// Releasing more references than were exported breaks the protocol.
fn test_over_release(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    const id = try raw.bootstrap_export(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const rel = try (try msg.init_root(rpc.wire.Message)).init_release();
    rel.set_id(id);
    rel.set_reference_count(2);
    try raw.send_message(io, &msg);
    try raw.expect_violation(io, 1);
}

test "a release of more references than exported aborts" {
    for (drivers) |driver| try test_over_release(driver);
}

/// A promised answer with more ops than `pipeline_ops_max`.
fn test_pipeline_path_too_long(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const boot = try raw.bootstrap_export(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const call = try (try msg.init_root(rpc.wire.Message)).init_call();
    call.set_question_id(1);
    call.set_interface_id(TestInterface.type_id);
    const pa = try (try call.init_target()).init_promised_answer();
    pa.set_question_id(0);
    const ops = try pa.init_transform(rpc.Vat.pipeline_ops_max + 1);
    for (0..ops.len()) |i| ops.get(@intCast(i)).set_get_pointer_field(0);
    _ = try call.init_params();
    try raw.send_message(io, &msg);
    // As `rpc.c++`, which follows any path: the call fails, the session
    // stays.
    var ret = try raw.next_return(1);
    defer ret.deinit();
    const root = try ret.get_root(rpc.wire.Message);
    try testing.expectEqual(.exception, (try root.get_return()).which());
    try raw.send_finish(io, 1, false);
    try raw.send_call(io, &minter, .{
        .question = 2,
        .target = boot,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    var next = try raw.next_return(2);
    next.deinit();
}

test "a promised answer past pipeline_ops_max fails the call, as C++" {
    for (drivers) |driver| try test_pipeline_path_too_long(driver);
}

/// More sender-loopback disembargoes waiting than `calls_max`.
fn test_too_many_disembargoes(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.never_return.id,
    });
    _ = try r.raw.sync(io, 1);
    for (0..Pair.options.calls_max + 1) |i| {
        try r.raw.send_disembargo(io, .{ .sender_loopback = .{ .question = 1, .id = @intCast(i) } });
    }
    try r.raw.expect_violation(io, 9);
    if (r.impl.never) |*d| d.fail(io, .init(.failed, "test over"));
    r.impl.never = null;
}

test "more disembargoes waiting than calls_max abort" {
    for (drivers) |driver| try test_too_many_disembargoes(driver);
}

/// A second `Finish` for one question breaks the protocol.
fn test_finish_twice(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.never_return.id,
    });
    _ = try r.raw.sync(io, 1);
    try r.raw.send_finish(io, 1, false);
    try r.raw.send_finish(io, 1, false);
    // Ignored, as by `rpc.c++`: the call still gets its `Return`.
    if (r.impl.never) |*d| d.fail(io, .init(.failed, "test over"));
    r.impl.never = null;
    var ret = try r.raw.next_return(1);
    ret.deinit();
}

test "a second Finish for a call still running is ignored, as C++" {
    for (drivers) |driver| try test_finish_twice(driver);
}

/// A peer may lift only its own embargoes. The vat embargoes a
/// promise of the first peer; the second peer names that embargo.
fn test_foreign_receiver_loopback(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 5 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    const a_at_b = try get_held_promise(b, io, &a.minter, bootstrap_b, 1);
    try b.send_call(io, &a.minter, .{
        .question = 2,
        .target = bootstrap_b,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 6 }},
    });
    held = try b.next_return(2);
    held.deinit();
    const p2_at_a = try get_held_promise(&a.raw, io, &a.minter, a.bootstrap, 2);
    // B calls A, which the vat forwards to the first peer.
    try b.send_call(io, &a.minter, .{
        .question = 3,
        .target = a_at_b,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    _ = try a.raw.next_call();
    // A resolves to B's capability: the vat embargoes A on the first peer.
    try a.raw.send_resolve(io, 5, .{ .receiver_hosted = p2_at_a });
    var d = try a.raw.next_kind(.disembargo);
    const id = blk: {
        defer d.deinit();
        const dis = try (try d.get_root(rpc.wire.Message)).get_disembargo();
        break :blk dis.get_context().get_sender_loopback();
    };
    // B names the first peer's embargo.
    try b.send_disembargo(io, .{ .receiver_loopback = .{ .target = a_at_b, .id = id } });
    try b.expect_violation(io, 9);
}

test "a peer cannot lift another peer's embargo" {
    for (drivers) |driver| try test_foreign_receiver_loopback(driver);
}

/// Free slots: on the free stack, in the actor's cache, and the sessions'
/// own read slots. `Usage.slots` cannot see a slot a driver took from the
/// free stack and never put back. The vat must be idle.
fn free_slots(io: Io, vat: *rpc.Vat) !usize {
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    var free = taken.items.len + vat.slots_cached;
    for (taken.items) |s| vat.slots_free.put(io, s);
    for (vat.sessions) |*s| free += @intFromBool(s.reserve.load(.acquire) != std.math.maxInt(u32));
    return free;
}

/// D02 and the fuzzer's leak check: every slot is free once a connection
/// that sent a refused frame is gone. `Usage.slots` cannot see a slot a
/// driver took from the free stack and never put back.
fn test_refused_frame_frees_its_slot(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    var header: [8]u8 = @splat(0);
    std.mem.writeInt(u32, header[4..8], Pair.options.message_bytes_max / 8 + 1, .little);
    try raw.send(io, &header);
    try drain(&raw);
    const vat = &raw.node.vat;
    while ((try vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);
    const u = try vat.sync(io);
    try testing.expectEqual(0, u.slots);
    try testing.expectEqual(vat.slots.len, try free_slots(io, vat));
}

test "a refused frame's slot goes back" {
    for (drivers) |driver| try test_refused_frame_frees_its_slot(driver);
}

/// A message the vat does not implement comes back as `unimplemented`.
fn test_unimplemented_echo(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    const id = try raw.bootstrap_export(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const provide = try (try msg.init_root(rpc.wire.Message)).init_provide();
    provide.set_question_id(3);
    (try provide.init_target()).set_imported_cap(id);
    try raw.send_message(io, &msg);
    var echo = try raw.next_kind(.unimplemented);
    defer echo.deinit();
    const inner = try (try echo.get_root(rpc.wire.Message)).get_unimplemented();
    try testing.expectEqual(rpc.wire.Message.Which.provide, inner.which());
    try testing.expectEqual(3, (try inner.get_provide()).get_question_id());
}

test "a message the vat does not implement is echoed" {
    for (drivers) |driver| try test_unimplemented_echo(driver);
}

/// A message the vat does not implement, with no slot free to echo it
/// from, waits for one with the frames after it, and the peer stays.
fn test_unimplemented_waits_for_slot(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    const id = try raw.bootstrap_export(io);
    const vat = &raw.node.vat;
    // The actor hands its cached slots back after each batch.
    _ = try vat.sync(io);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const provide = try (try msg.init_root(rpc.wire.Message)).init_provide();
    provide.set_question_id(3);
    (try provide.init_target()).set_imported_cap(id);
    try raw.send_message(io, &msg);
    try raw.send_bootstrap(io, 5);
    while ((try vat.sync(io)).parked == 0) try io.sleep(.fromMilliseconds(1), .awake);
    try testing.expectEqual(1, (try vat.sync(io)).sessions);
    for (taken.items) |s| vat.slots_free.put(io, s);
    // Any command retries it.
    _ = try vat.sync(io);
    var echo = try raw.next();
    defer if (echo) |*m| m.deinit();
    const root = try echo.?.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.unimplemented, root.which());
    try testing.expectEqual(rpc.wire.Message.Which.provide, (try root.get_unimplemented()).which());
    try testing.expectEqual(id, try raw.return_export(5));
}

test "an unimplemented message waits for a slot to echo it from" {
    for (drivers) |driver| try test_unimplemented_waits_for_slot(driver);
}

/// Many sessions' unimplemented messages wait for a slot to echo them
/// from, and one is given back: each echo frees its slot once written for
/// the next, and the sessions are retried in turn, never all at once for
/// each freed slot, which cost the actor a parse of each parked frame.
fn test_sessions_parked_for_a_slot_drain_in_turn(driver: Driver) !void {
    const io = testing.io;
    const parked = 16;
    var options = Pair.options;
    options.sessions_max = parked + 1;
    options.calls_max = 2;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var streams: [parked]Io.net.Stream = undefined;
    for (&streams) |*a| {
        const peer_end, const vat_end = try loopback(io);
        rpc.no_delay(peer_end);
        a.* = peer_end;
        _ = try raw.node.attach(io, &raw.connections, vat_end);
    }
    defer for (streams) |a| a.close(io);
    _ = try vat.sync(io);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    defer for (taken.items) |slot| vat.slots_free.put(io, slot);
    while (vat.slots_free.try_take()) |slot| try taken.append(testing.allocator, slot);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const provide = try (try msg.init_root(rpc.wire.Message)).init_provide();
    provide.set_question_id(3);
    (try provide.init_target()).set_imported_cap(0);
    var frame: [256]u8 = undefined;
    var fw: Io.Writer = .fixed(&frame);
    try capnp.write_message(&fw, &msg);
    for (streams) |a| {
        var buffer: [256]u8 = undefined;
        var w = a.writer(io, &buffer);
        try w.interface.writeAll(fw.buffered());
        try w.interface.flush();
    }
    while ((try vat.sync(io)).parked < parked) try io.sleep(.fromMilliseconds(1), .awake);
    const before = rpc.Vat.test_slot_parks.load(.monotonic);
    vat.slots_free.put(io, taken.pop().?);
    while ((try vat.sync(io)).parked > 0) try io.sleep(.fromMilliseconds(1), .awake);
    // A task may take a slot the actor saw free, so allow a few; retrying
    // all for each freed slot parks again 120 times.
    try testing.expect(rpc.Vat.test_slot_parks.load(.monotonic) - before < parked);
}

test "sessions parked for a slot are retried in turn" {
    for (drivers) |driver| try test_sessions_parked_for_a_slot_drain_in_turn(driver);
}

/// A call the peer answers with `unimplemented` fails as
/// unimplemented.
fn test_unimplemented_call(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    try r.raw.send_call(io, &r.minter, .{
        .question = 2,
        .target = 0,
        .promised = 1,
        .interface_id = t.TestCallOrder.type_id,
        .method_id = t.TestCallOrder.Methods.get_call_sequence.id,
    });
    const forwarded = try r.raw.next_call();
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const inner = try (try msg.init_root(rpc.wire.Message)).init_unimplemented();
    const call = try inner.init_call();
    call.set_question_id(forwarded);
    try r.raw.send_message(io, &msg);
    var ret = try r.raw.next_return(2);
    defer ret.deinit();
    const root = try (try ret.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.exception, root.which());
    try testing.expectEqual(
        rpc.wire.Exception.Type.unimplemented,
        (try root.get_exception()).get_type(),
    );
}

test "a call the peer does not implement fails as unimplemented" {
    for (drivers) |driver| try test_unimplemented_call(driver);
}

/// Frames whose write failed go back to the vat. A peer resets the
/// connection with hundreds of large frames queued for it; once the
/// session ends every slot is free.
fn test_failed_write_frees_slots(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 400;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: t.TestExtends.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    var promises: [400]rpc.Promise(t.TestExtends.Methods.corge) = undefined;
    for (&promises) |*p| {
        var request = try client.corge(io);
        @memset(try (try request.params()).init_data_field(40 * 1024), 7);
        p.* = try request.send(io);
    }
    _ = try raw.node.vat.sync(io);
    // Closing with unread data resets the connection, so writes fail.
    raw.stream.close(io);
    const spare, const other = try loopback(io);
    other.close(io);
    raw.stream = spare;
    const vat = &raw.node.vat;
    while ((try vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);
    for (&promises) |*p| p.deinit(io);
    client.raw.release(io);
    const u = try vat.sync(io);
    try testing.expectEqual(0, u.slots);
    try testing.expectEqual(vat.slots.len, try free_slots(io, vat));
}

test "failed writes give their slots back" {
    for (drivers) |driver| try test_failed_write_frees_slots(driver);
}

/// Holds its first `echo` call and answers each later one with the
/// capability it was given, or with itself, so calls pipelined on the first
/// form a chain that runs once it returns.
const ChainServer = struct {
    vat: *rpc.Vat,
    io: Io,
    held: ?rpc.Deferred(t.TestMoreStuff.Methods.echo) = null,
    calls: u32 = 0,
    frame_first: usize = 0,
    frame_min: usize = std.math.maxInt(usize),

    pub const partial = true;

    pub fn echo(self: *ChainServer, call: rpc.Call(t.TestMoreStuff.Methods.echo)) rpc.Error!void {
        self.calls += 1;
        if (self.calls == 1) {
            self.held = call.defer_return();
            return;
        }
        const frame = @frameAddress();
        if (self.calls == 2) self.frame_first = frame;
        self.frame_min = @min(self.frame_min, frame);
        const given = try (try call.params()).get_cap();
        if (!given.raw.is_null()) return (try call.results()).set_cap(given);
        const client = try self.vat.local_client(self.io, rpc.Server.of(t.TestMoreStuff, self));
        defer client.release(self.io);
        try (try call.results()).set_cap(.{ .raw = client });
    }

    /// Ends the held call with a capability to the server itself.
    fn finish_held(self: *ChainServer, vat: *rpc.Vat) !void {
        var pending = self.held.?;
        self.held = null;
        const client = try vat.local_client(self.io, rpc.Server.of(t.TestMoreStuff, self));
        try (try pending.results(self.io)).set_cap(.{ .raw = client });
        client.release(self.io);
        pending.finish(self.io);
    }
};

/// Starts a pair whose server vat serves `server`, which `calls_max` calls
/// in flight may reach.
fn chain_pair(io: Io, pair: *Pair, server: *ChainServer, calls_max: u16) !void {
    const options: rpc.Options = .{
        .sessions_max = 1,
        .calls_max = calls_max,
        .message_bytes_max = 16 * 1024,
        .caps_max = 32,
    };
    server.vat = &pair.server.vat;
    pair.actors = .init;
    pair.connections = .init;
    var server_options = options;
    server_options.bootstrap = rpc.Server.of(t.TestMoreStuff, server);
    try pair.server.start(io, .io, server_options, &pair.actors);
    try pair.client.start(io, .io, options, &pair.actors);
    const a, const b = try loopback(io);
    pair.server_session = try pair.server.attach(io, &pair.connections, b);
    pair.client_session = try pair.client.attach(io, &pair.connections, a);
}

// A peer pipelines a chain of calls on a held call. When it returns, each
// call's return delivers the next: the actor's stack must not grow with
// the chain.
test "a long chain of pipelined calls runs in bounded stack" {
    const io = testing.io;
    const n = 1024;
    var server: ChainServer = .{ .vat = undefined, .io = io };
    var pair: Pair = undefined;
    try chain_pair(io, &pair, &server, n);
    defer pair.deinit(io);

    const root = try pair.bootstrap(io, t.TestMoreStuff);
    defer root.raw.release(io);
    const promises = try testing.allocator.alloc(rpc.Promise(t.TestMoreStuff.Methods.echo), n);
    defer testing.allocator.free(promises);
    promises[0] = try send_now(try root.echo(io), io);
    var cap = try promises[0].pipeline().get_cap(io);
    for (1..n) |i| {
        const target: t.TestMoreStuff.Client = .{ .raw = cap.raw };
        promises[i] = try send_now(try target.echo(io), io);
        cap.raw.release(io);
        cap = try promises[i].pipeline().get_cap(io);
    }
    cap.raw.release(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, server.calls);

    try server.finish_held(&pair.server.vat);
    try settle(io, &pair, 0);
    try testing.expectEqual(n, server.calls);
    // Unbounded, the chain took over 1.5 KiB of stack per call.
    try testing.expect(server.frame_first - server.frame_min < 256 * 1024);
    for (promises) |*p| p.deinit(io);
}

// Calls that a long chain's return delivers past the nesting bound wait in
// the vat's ready list. A call pipelined on another that waits there must
// see it as not yet routed: call 1 is held, calls 2 to 17 chain on it, X
// waits on 17, Z on 16 passes X's pipeline, and W waits on Z.
test "a call pipelined on one waiting to be redelivered runs" {
    const io = testing.io;
    const chain = 17;
    var server: ChainServer = .{ .vat = undefined, .io = io };
    var pair: Pair = undefined;
    try chain_pair(io, &pair, &server, 32);
    defer pair.deinit(io);
    const root = try pair.bootstrap(io, t.TestMoreStuff);
    defer root.raw.release(io);
    const Promise = rpc.Promise(t.TestMoreStuff.Methods.echo);
    var promises: [chain + 3]Promise = undefined;
    var caps: [chain + 3]t.TestCallOrder.Client = undefined;
    promises[0] = try send_now(try root.echo(io), io);
    caps[0] = try promises[0].pipeline().get_cap(io);
    for (1..chain) |i| {
        const target: t.TestMoreStuff.Client = .{ .raw = caps[i - 1].raw };
        promises[i] = try send_now(try target.echo(io), io);
        caps[i] = try promises[i].pipeline().get_cap(io);
    }
    // X on the last call of the chain.
    const x = chain;
    promises[x] = try send_now(try (t.TestMoreStuff.Client{ .raw = caps[chain - 1].raw }).echo(io), io);
    caps[x] = try promises[x].pipeline().get_cap(io);
    // Z on the one before, given X's pipeline.
    const z = chain + 1;
    var z_request = try (t.TestMoreStuff.Client{ .raw = caps[chain - 2].raw }).echo(io);
    try (try z_request.params()).set_cap(.{ .raw = caps[x].raw.dup() });
    promises[z] = try z_request.send(io);
    caps[z] = try promises[z].pipeline().get_cap(io);
    // W on Z.
    const w = chain + 2;
    promises[w] = try send_now(try (t.TestMoreStuff.Client{ .raw = caps[z].raw }).echo(io), io);
    caps[w] = try promises[w].pipeline().get_cap(io);
    try settle(io, &pair, 1);
    try server.finish_held(&pair.server.vat);
    for (&promises) |*p| _ = try p.wait(io);
    try testing.expectEqual(chain + 3, server.calls);
    for (&caps) |c| c.raw.release(io);
    for (&promises) |*p| p.deinit(io);
}

fn wait_flag(
    io: Io,
    promise: *rpc.Promise(t.TestMoreStuff.Methods.call_foo_when_resolved),
    failed: *std.atomic.Value(bool),
) Io.Cancelable!void {
    if (promise.wait(io)) |_| {} else |err| {
        if (err == error.Canceled) return error.Canceled;
        failed.store(true, .release);
    }
}

/// A call to a local server that deferred its return fails when the vat
/// shuts down, and the server finishing it later changes nothing.
fn test_shutdown_fails_deferred_local_call(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var pair: Pair = undefined;
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count, .vat = &pair.client.vat };
    try pair.init(io, driver, null);
    defer pair.deinit(io);
    defer impl.deinit();
    const local = try pair.client.vat.local_client(io, rpc.Server.of(t.TestMoreStuff, &impl));
    defer local.release(io);
    const resolver = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    defer resolver.client.raw.release(io);
    var request = try (t.TestMoreStuff.Client{ .raw = local }).call_foo_when_resolved(io);
    try (try request.params()).set_cap(resolver.client);
    var promise = try request.send(io);
    defer promise.deinit(io);
    while ((try pair.client.vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&pair.client.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) pair.client.uring.shutdown(io) else unreachable,
    }
    var failed: std.atomic.Value(bool) = .init(false);
    var waiter = try io.concurrent(wait_flag, .{ io, &promise, &failed });
    defer waiter.cancel(io) catch {};
    for (0..5000) |_| {
        if (failed.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.LocalCallWaits;
    // The server's task now fails the call it holds, after the vat failed it.
    impl.tasks.cancel(io);
}

test "a vat that shuts down fails a deferred local call" {
    for (drivers) |driver| try test_shutdown_fails_deferred_local_call(driver);
}

test "a response moved after results still reads" {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    try pair.init(io, .io, rpc.Server.of(TestInterface, &impl));
    defer pair.deinit(io);
    const client = try pair.bootstrap(io, TestInterface);
    defer client.raw.release(io);
    var request = try client.foo(io);
    const params = try request.params();
    params.set_i(123);
    params.set_j(true);
    var promise = try request.send(io);
    defer promise.deinit(io);
    var first = try promise.wait(io);
    const results = try first.results();
    // Moved, and its old place reused: readers must not point into it.
    const moved = first;
    @memset(std.mem.asBytes(&first), 0);
    _ = moved;
    try testing.expectEqualStrings("foo", try results.get_x());
}

/// A stack too small for one frame per link or call, as a check that the
/// actor loops; ThreadSanitizer's frames take four times as much.
const small_stack_bytes: usize = if (builtin.sanitize_thread) 1024 * 1024 else 256 * 1024;

/// A peer chains tail links with `takeFromOtherQuestion` on calls the vat
/// forwards back to it, then frees the chain from its head.
fn test_take_chain_frees(driver: Driver) !void {
    // The vat's actor runs with a small stack, which one frame per link
    // would overflow.
    var threaded: std.Io.Threaded = .init(testing.allocator, .{ .stack_size = small_stack_bytes });
    defer threaded.deinit();
    const io = threaded.io();
    const n = 2000;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = @intCast(n + 2);
    options.message_bytes_max = 16 * 1024;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    // Question 1: echo returns the peer's capability 7, an import in the vat.
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var echoed = try r.raw.next_return(1);
    echoed.deinit();
    // Calls b_k on that capability, results to stay in the vat: the vat
    // forwards each back here as its question q_k.
    const qs = try testing.allocator.alloc(u32, n);
    defer testing.allocator.free(qs);
    for (0..n) |k| {
        try r.call(io, .{
            .question = @intCast(100 + k),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .promised = 1,
            .promised_field = 0,
            .yourself = true,
        });
        qs[k] = try r.raw.next_call();
    }
    // q_k takes its results from b_{k+1}: promise b_k's tail is b_{k+1}.
    for (0..n - 1) |k| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(qs[k]);
        ret.set_release_param_caps(false);
        ret.set_take_from_other_question(@intCast(100 + k + 1));
        try r.raw.send_message(io, &msg);
    }
    // The last returns: the whole chain completes, in a loop.
    {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(qs[n - 1]);
        ret.set_release_param_caps(false);
        _ = try ret.init_results();
        try r.raw.send_message(io, &msg);
    }
    _ = try r.raw.sync(io, 0);
    // Finish every answer but the head: each is then held by its link only.
    var k: u32 = n;
    while (k > 1) {
        k -= 1;
        try r.raw.send_finish(io, 100 + k, false);
    }
    const before = try r.raw.sync(io, 0);
    try testing.expect(before.promises > n);
    try r.raw.send_finish(io, 100, false);
    const after = try r.raw.sync(io, 0);
    try testing.expect(after.promises < 4);
}

test "a peer's chain of takeFromOtherQuestion links frees in a loop" {
    for (drivers) |driver| try test_take_chain_frees(driver);
}

/// The vat holds promise 7 imported from A and has calls on it waiting
/// for a free question (calls_max to A in flight). A resolves 7 to its
/// export 8. rpc.c++ requires every message that names import 7 to come
/// before the `Release` of 7: once the export's refcount reaches zero,
/// `getMessageTarget` fails with "Message target is not a current export ID"
/// and the connection aborts.
fn test_release_after_waiting_calls(driver: Driver, local: bool) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    // A gives the vat promise 7, which the vat holds.
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 7 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    // B makes calls_max calls of `callHeld`: calls_max `foo` calls to A on 7.
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);
    for (0..options.calls_max) |i| {
        try b.send_call(io, &a.minter, .{
            .question = @intCast(10 + i),
            .target = bootstrap_b,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_held.id,
        });
    }
    var questions: [64]u32 = undefined;
    var n: usize = 0;
    while (n < options.calls_max) : (n += 1) questions[n] = try a.raw.next_call();
    const before = try settle_raw(io, &a.raw.node.vat, a.raw.frames_sent + b.frames_sent, options.calls_max);
    // One more from A itself: it waits for a question.
    try a.call(io, .{
        .question = 2,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.call_held.id,
    });
    // Its task's `foo` call is queued: one promise for the answer, one for
    // foo. The task makes foo's promise before it posts the call, so wait
    // for the call too, or the Resolve below could reach the vat first.
    const vat = &a.raw.node.vat;
    while ((try settle_raw(io, vat, a.raw.frames_sent + b.frames_sent, options.calls_max + 1)).promises < before.promises + 2 or
        vat.sessions[a.raw.session].waiting.head == std.math.maxInt(u32)) try settle_pause(io);
    // A resolves 7 to its own export 8.
    try a.raw.send_resolve(io, 7, if (local) .{ .receiver_hosted = a.bootstrap } else .{ .sender_hosted = 8 });
    _ = try settle_raw(io, &a.raw.node.vat, a.raw.frames_sent + b.frames_sent, options.calls_max + 1);
    // A answers one foo call, which frees a question for the waiting call.
    try a.raw.send_return_caps(io, &a.minter, questions[0], &.{});
    var released_7 = false;
    while (true) {
        var m = (try a.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        switch (root.which()) {
            .release => {
                var r = try root.get_release();
                if (r.get_id() == 7) released_7 = true;
            },
            .call => {
                const c = try root.get_call();
                const target = try c.get_target();
                if (target.which() == .imported_cap) {
                    if (target.get_imported_cap() == 7 and released_7) return error.ReleaseOvertookCall;
                    return;
                }
            },
            .disembargo => {
                const d = try root.get_disembargo();
                const target = try d.get_target();
                if (target.which() == .imported_cap and target.get_imported_cap() == 7 and released_7) return error.ReleaseOvertookDisembargo;
            },
            else => {},
        }
    }
}

test "a resolved import's Release waits behind calls that name it" {
    for (drivers) |driver| {
        try test_release_after_waiting_calls(driver, false);
        try test_release_after_waiting_calls(driver, true);
    }
}

/// A peer that returns a call only after its `Finish`, as `rpc.c++` may for
/// a call still running when the caller cancels it. With every question
/// taken and another call waiting for one, the `Finish` of a canceled call
/// must not wait behind that call: only the `Return` it brings frees one.
fn test_finish_before_waiting_calls(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 2;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    var promises: [3]rpc.Promise(TestInterface.Methods.foo) = undefined;
    var questions: [2]u32 = undefined;
    for (&promises, 0..) |*p, i| {
        var request = try client.foo(io);
        p.* = try request.send(io);
        if (i < 2) questions[i] = try raw.next_call();
    }
    // The third waits for a question. The caller cancels the first two.
    _ = try raw.node.vat.sync(io);
    promises[0].deinit(io);
    promises[1].deinit(io);
    var finished: u32 = 0;
    while (finished < 2) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .finish) finished += 1;
    }
    for (questions) |q| try raw.send_return_caps(io, &minter, q, &.{});
    try raw.send_return_caps(io, &minter, try raw.next_call(), &.{});
    _ = try promises[2].wait(io);
    promises[2].deinit(io);
}

test "a canceled call's Finish goes before calls waiting for a question" {
    for (drivers) |driver| try test_finish_before_waiting_calls(driver);
}

/// `calls_max` calls that get a capability, then a call on each result,
/// keeping only the second calls' promises, as pipelining code does: each
/// second call waits for a question, on the results of one that holds one.
fn test_fanout_pipelined(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var chained: Counter = .init(0);
    var pair: Pair = undefined;
    var impl: TestPipelineImpl = .{
        .io = io,
        .call_count = &count,
        .extends = .{ .call_count = &count },
        .vat = &pair.server.vat,
    };
    try pair.init(io, driver, rpc.Server.of(t.TestPipeline, &impl));
    defer pair.deinit(io);
    defer impl.tasks.cancel(io);
    const client = try pair.bootstrap(io, t.TestPipeline);
    defer client.raw.release(io);
    var in_impl: TestInterfaceImpl = .{ .call_count = &chained };
    const in_cap = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &in_impl));
    defer in_cap.release(io);
    try settle(io, &pair, 0);
    // The calls take every question; the calls on their results wait.
    const n = Pair.options.calls_max;
    var promises: [n]rpc.Promise(t.TestPipeline.Methods.get_cap) = undefined;
    for (&promises) |*p| {
        var request = try client.get_cap(io);
        const params = try request.params();
        params.set_n(234);
        try params.set_in_cap(.{ .raw = in_cap.dup() });
        p.* = try request.send(io);
    }
    var graults: [n]rpc.Promise(t.TestExtends.Methods.grault) = undefined;
    for (&graults, &promises) |*g, *p| {
        const out_cap = try p.pipeline().get_out_box().get_cap(io);
        const extends: t.TestExtends.Client = .{ .raw = out_cap.raw };
        g.* = try send_now(try extends.grault(io), io);
        out_cap.raw.release(io);
        p.deinit(io);
    }
    for (&graults) |*g| {
        _ = try g.wait(io);
        g.deinit(io);
    }
}

test "calls pipelined on as many calls as calls_max all return" {
    for (drivers) |driver| try test_fanout_pipelined(driver);
}

/// Calls `foo` until told to stop.
const Churn = struct {
    io: Io,
    cap: TestInterface.Client,
    stop: std.atomic.Value(bool) = .init(false),
    failures: Counter = .init(0),

    fn run(self: *Churn) Io.Cancelable!void {
        while (!self.stop.load(.monotonic)) {
            expect_foo(self.io, self.cap) catch {
                _ = self.failures.fetchAdd(1, .monotonic);
            };
        }
    }
};

/// Tasks start calls, taking promise entries, while sessions the actor
/// tears down come and go: the teardown scans every entry.
fn test_teardown_races_new_requests(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer pair.deinit(io);
    const cap = try pair.bootstrap(io, TestInterface);
    defer cap.raw.release(io);
    var churn: Churn = .{ .io = io, .cap = cap };
    var tasks: Io.Group = .init;
    defer tasks.cancel(io);
    for (0..16) |_| try tasks.concurrent(io, Churn.run, .{&churn});
    // Unix sockets: thousands of TCP connections a second would leave the
    // machine's ports in TIME_WAIT.
    var path_buffer: [64]u8 = undefined;
    const pid = std.os.linux.getpid();
    const path = try std.fmt.bufPrint(&path_buffer, "/tmp/zcapnp-teardown-{d}.sock", .{pid});
    Io.Dir.cwd().deleteFile(io, path) catch {};
    const address = try Io.net.UnixAddress.init(path);
    var listener = try address.listen(io, .{});
    defer listener.deinit(io);
    defer Io.Dir.cwd().deleteFile(io, path) catch {};
    const end = Io.Clock.awake.now(io).nanoseconds + std.time.ns_per_s;
    while (Io.Clock.awake.now(io).nanoseconds < end) {
        const a = try address.connect(io);
        _ = try pair.client.attach(io, &pair.connections, try listener.accept(io));
        a.close(io);
    }
    churn.stop.store(true, .monotonic);
    try tasks.await(io);
    try testing.expectEqual(0, churn.failures.load(.monotonic));
}

test "a session's teardown fails no call another task is starting" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for (drivers) |driver| try test_teardown_races_new_requests(driver);
}

/// Asks whether a local client's server is local after its vat shut down:
/// nothing would answer the probe.
fn test_local_server_after_shutdown(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    try pair.init(io, driver, null);
    defer pair.deinit(io);
    const local = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    defer local.release(io);
    pair.client.stop(io);
    if (driver == .io) rpc.IoDriver.shutdown(&pair.client.vat, io);
    // Until the actor applied it.
    while (true) {
        _ = pair.client.vat.sync(io) catch break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try testing.expectError(error.Closed, pair.client.vat.local_server(io, local));
}

test "local_server after shutdown fails" {
    for (drivers) |driver| try test_local_server_after_shutdown(driver);
}

/// A call waits on a local promise when its vat shuts down: nothing would
/// resolve the promise after that, so the call fails.
fn test_local_promise_call_at_shutdown(driver: Driver) !void {
    const io = testing.io;
    var pair: Pair = undefined;
    try pair.init(io, driver, null);
    defer pair.deinit(io);
    const p = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    defer p.client.raw.release(io);
    var request = try p.client.foo(io);
    (try request.params()).set_i(123);
    var promise = try request.send(io);
    defer promise.deinit(io);
    try settle(io, &pair, 0);
    pair.client.stop(io);
    if (driver == .io) rpc.IoDriver.shutdown(&pair.client.vat, io);
    try testing.expectError(error.Disconnected, promise.wait(io));
    p.resolver.reject(io, .init(.failed, "late"));
}

test "a call on a local promise fails at shutdown" {
    for (drivers) |driver| try test_local_promise_call_at_shutdown(driver);
}

fn send_results_sent_elsewhere(raw: *Raw, io: Io, question: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    ret.set_results_sent_elsewhere();
    try raw.send_message(io, &msg);
}

/// A call waiting for a free question carries the last reference to a
/// pipeline on a redirected question. Writing its cap table frees that
/// question, whose Finish settles it, and the calls behind it must not take
/// the freed question and more before the call itself starts its question.
fn test_waiting_call_frees_a_question(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 4;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    r.impl.echo_mode = .tail;
    // Four echoes, each a tail call back to this peer with
    // `sendResultsTo.yourself`: questions R1 to R4, which this peer
    // answers `resultsSentElsewhere`. They fill the vat's questions.
    for (1..5) |q| {
        try r.call(io, .{
            .question = @intCast(q),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 5 }},
        });
        const tail = try r.raw.next_call();
        try send_results_sent_elsewhere(&r.raw, io, tail);
    }
    _ = try r.raw.sync(io, 0);
    // X, pipelined on echo 1 so forwarded to R1, carries a pipeline on
    // echo 2, which is R2. It waits for a question, and so do B and D.
    try r.call(io, .{
        .question = 10,
        .target = 0,
        .promised = 1,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .receiver_answer_field = .{ .question = 2, .field = 0 } }},
    });
    for ([_]u32{ 11, 12 }) |q| try r.call(io, .{
        .question = q,
        .target = 0,
        .promised = 1,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
    });
    // Echo 2 goes, so X's capability is all that holds R2.
    try r.raw.send_finish(io, 2, false);
    _ = try r.raw.sync(io, 0);
    // Echo 3 goes, which frees R3 and settles it: X takes its question.
    try r.raw.send_finish(io, 3, false);
    _ = try r.raw.sync(io, 0);
    // X was waiting first, so it goes first.
    while (true) {
        var m = (try r.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .call) continue;
        const caps = try (try (try root.get_call()).get_params()).get_cap_table();
        try testing.expectEqual(1, caps.len());
        break;
    }
    try expect_freed_on_disconnect(io, &r);
}

test "a waiting call that frees a question goes first" {
    for (drivers) |driver| try test_waiting_call_frees_a_question(driver);
}

fn send_return_exception(raw: *Raw, io: Io, question: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    try (try ret.init_exception()).set_reason("no");
    try raw.send_message(io, &msg);
}

/// Tearing down a session releases each of its answers. Releasing one can
/// settle a question on another session, which sends a call that waited
/// there; that call fails, and it is a finished answer of the same session,
/// which `answer_end` removes from the map: each answer is released once.
fn test_teardown_answers_swap_remove(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 2;
    options.caps_max = 2;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    const a = &r.raw;
    const b = try r.second(io);
    defer r.second_end(io, b);
    const boot_b = try b.bootstrap_export(io);
    // B: the vat holds B's capability 7, and B's exports fill with a handle.
    try b.send_call(io, &r.minter, .{ .question = 1, .target = boot_b, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.hold.id, .caps = &.{.{ .sender_hosted = 7 }} });
    var m = try b.next_return(1);
    m.deinit();
    try b.send_finish(io, 1, false);
    try b.send_call(io, &r.minter, .{ .question = 2, .target = boot_b, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.get_handle.id });
    m = try b.next_return(2);
    m.deinit();
    try b.send_finish(io, 2, false);
    // A gets B's capability 7 as export `held`.
    try r.call(io, .{ .question = 1, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.get_held.id });
    const held = try a.return_export(1);
    try a.send_finish(io, 1, false);
    // A1 goes to B as question QB1, which B returns; A keeps the answer.
    try a.send_call(io, &r.minter, .{ .question = 10, .target = held, .interface_id = TestInterface.type_id, .method_id = TestInterface.Methods.foo.id });
    const qb1 = try b.next_call();
    try send_return_exception(b, io, qb1);
    m = try a.next_return(10);
    m.deinit();
    // B's own `call_held` makes the vat call B's capability 7: the second
    // and last question on B, which B leaves open.
    try b.send_call(io, &r.minter, .{ .question = 3, .target = boot_b, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.call_held.id });
    _ = try b.next_call();
    // W waits for a question on B, carrying a capability B's full exports
    // cannot take; A finishes it.
    try a.send_call(io, &r.minter, .{ .question = 12, .target = held, .interface_id = TestInterface.type_id, .method_id = TestInterface.Methods.foo.id, .caps = &.{.{ .sender_hosted = 9 }} });
    try a.send_finish(io, 12, false);
    // L: the last answer in A's map.
    try a.send_bootstrap(io, 13);
    m = try a.next_return(13);
    m.deinit();
    _ = try settle_raw(io, &r.raw.node.vat, a.frames_sent + b.frames_sent, 1);
    // A goes away.
    a.stream.shutdown(io, .both) catch {};
    const vat = &r.raw.node.vat;
    for (0..5000) |_| {
        const u = try vat.sync(io);
        if (u.sessions == 1) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.SessionStays;
    // B goes too; the server's task fails its call to B.
    b.stream.shutdown(io, .both) catch {};
    for (0..5000) |_| {
        const u = try vat.sync(io);
        if (u.sessions == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.SessionStays;
    try r.impl.tasks.await(io);
    r.impl.held.release(io);
    r.impl.held = .{};
    const u = try vat.sync(io);
    try testing.expectEqual(1, u.clients);
    try testing.expectEqual(0, u.promises);
    try testing.expectEqual(0, u.slots);
}

test "a teardown releases each answer once" {
    for (drivers) |driver| try test_teardown_answers_swap_remove(driver);
}

/// A Return with takeFromOtherQuestion marks the named answer
/// taken, then settles its own question, which sends the calls waiting for
/// one. When the named answer is such a call and fails to go out, it ends
/// and is freed there, and the Return must not link its question to the
/// freed promise.
fn test_take_from_a_freed_answer(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 3;
    options.caps_max = 1;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    r.impl.echo_mode = .tail;
    const p = &r.raw;
    // Echo 1 tail-calls this peer as R1, which it answers resultsSentElsewhere.
    try r.call(io, .{ .question = 1, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.echo.id, .caps = &.{.{ .sender_hosted = 5 }} });
    const r1 = try p.next_call();
    try send_results_sent_elsewhere(p, io, r1);
    // callFoo makes the vat call this peer's capability: question F.
    try r.call(io, .{ .question = 2, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.call_foo.id, .caps = &.{.{ .sender_hosted = 5 }} });
    _ = try p.next_call();
    // Echo 3 tail-calls this peer as R2: the vat's last question.
    try r.call(io, .{ .question = 3, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.echo.id, .caps = &.{.{ .sender_hosted = 5 }} });
    const r2 = try p.next_call();
    // O, results to `yourself`, pipelined on echo 1 so it goes to this
    // peer, waits for a question. It carries a pipeline on callFoo, which
    // needs an export this peer's full table cannot take.
    try r.call(io, .{ .question = 4, .target = 0, .promised = 1, .yourself = true, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.echo.id, .caps = &.{.{ .receiver_answer = 2 }} });
    try p.send_finish(io, 4, false);
    // R2 takes O's results, and needs no Finish.
    {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
        ret.set_answer_id(r2);
        ret.set_no_finish_needed(true);
        ret.set_take_from_other_question(4);
        try p.send_message(io, &msg);
    }
    _ = try p.sync(io, 1);
    p.stream.shutdown(io, .both) catch {};
    const vat = &p.node.vat;
    for (0..3000) |_| {
        if ((try vat.sync(io)).sessions == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else {
        return error.SessionStays;
    }
    try expect_freed_on_disconnect(io, &r);
}

test "takeFromOtherQuestion of an answer freed meanwhile fails" {
    for (drivers) |driver| try test_take_from_a_freed_answer(driver);
}

/// A peer sends two Bootstraps, then shuts its write side and reads to
/// the end: as C++ and the std.Io driver do, the vat writes what it queued,
/// then its `Abort`, before it hangs up.
fn test_half_closed_peer(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    try raw.send_bootstrap(io, 0);
    try raw.send_bootstrap(io, 1);
    try raw.stream.shutdown(io, .send);
    var returns: u32 = 0;
    var aborts: u32 = 0;
    while (try raw.next()) |m| {
        var reply = m;
        defer reply.deinit();
        switch ((try reply.get_root(rpc.wire.Message)).which()) {
            .@"return" => returns += 1,
            .abort => aborts += 1,
            else => {},
        }
    }
    try testing.expectEqual(2, returns);
    try testing.expectEqual(1, aborts);
}

test "a half-closed peer gets every answer, then the Abort" {
    for (0..10) |_| for (drivers) |driver| try test_half_closed_peer(driver);
}

fn await_group(io: Io, group: *Io.Group, done: *std.atomic.Value(bool)) Io.Cancelable!void {
    try group.await(io);
    done.store(true, .release);
}

fn cancel_group(io: Io, group: *Io.Group, done: *std.atomic.Value(bool)) Io.Cancelable!void {
    group.cancel(io);
    done.store(true, .release);
}

/// Whether `done` is set within three seconds.
fn done_soon(io: Io, done: *std.atomic.Value(bool)) !bool {
    for (0..3000) |_| {
        if (done.load(.acquire)) return true;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return false;
}

/// Starts calls until one waits for a free promise, or builds requests
/// until one waits for a free slot, and stores how that one ended.
fn wait_for_pool(
    io: Io,
    client: TestInterface.Client,
    pool: Pool,
    held: *std.ArrayList(rpc.Promise(TestInterface.Methods.foo)),
    requests: *std.ArrayList(rpc.Request(TestInterface.Methods.foo)),
    result: *?rpc.Error,
    done: *std.atomic.Value(bool),
) void {
    defer done.store(true, .release);
    while (true) {
        var request = client.foo(io) catch |err| {
            result.* = err;
            return;
        };
        if (pool == .slots) {
            requests.appendAssumeCapacity(request);
            continue;
        }
        defer request.deinit(io);
        held.appendAssumeCapacity(request.send(io) catch |err| {
            result.* = err;
            return;
        });
    }
}

const Pool = enum { promises, slots };

/// A task waiting for a free promise or slot when the vat shuts down fails
/// `Closed`, as one that asks after the shutdown does: nothing would free
/// one to it.
fn test_pool_wait_at_shutdown(driver: Driver) !void {
    try pool_wait_at_shutdown(driver, .promises);
    try pool_wait_at_shutdown(driver, .slots);
}

fn pool_wait_at_shutdown(driver: Driver, pool: Pool) !void {
    const io = testing.io;
    var impl: DeferFoo = .{ .hold = false };
    var pair: Pair = undefined;
    try pair.init(io, driver, null);
    defer pair.deinit(io);
    const vat = &pair.client.vat;
    const client: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var held: std.ArrayList(rpc.Promise(TestInterface.Methods.foo)) = try .initCapacity(testing.allocator, vat.promises.len);
    defer held.deinit(testing.allocator);
    var requests: std.ArrayList(rpc.Request(TestInterface.Methods.foo)) = try .initCapacity(testing.allocator, vat.slots.len);
    defer requests.deinit(testing.allocator);
    var result: ?rpc.Error = null;
    var done: std.atomic.Value(bool) = .init(false);
    var task = try io.concurrent(wait_for_pool, .{ io, client, pool, &held, &requests, &result, &done });
    defer task.cancel(io);
    // The task waits once its pool is empty, so what it holds stops growing.
    var used: u32 = 0;
    while (true) {
        try io.sleep(.fromMilliseconds(50), .awake);
        const usage = try vat.sync(io);
        const now = if (pool == .promises) usage.promises else usage.slots;
        if (now == used and used > 0) break;
        used = now;
    }
    try testing.expect(used > 0 and !done.load(.acquire));
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => pair.client.stop(io),
    }
    try testing.expect(try done_soon(io, &done));
    try testing.expectEqual(error.Closed, result.?);
    for (held.items) |*p| p.deinit(io);
    for (requests.items) |*r| r.deinit(io);
}

test "a task waiting for a free promise or slot fails Closed at shutdown" {
    for (drivers) |driver| try test_pool_wait_at_shutdown(driver);
}

/// Sleeps in `foo`, a cancelation point of the task it runs on, and
/// swallows a cancelation it meets there.
const SleepFoo = struct {
    io: Io,
    started: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn foo(self: *SleepFoo, _: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.started.store(true, .release);
        self.io.sleep(.fromMilliseconds(100), .awake) catch {};
    }
};

fn cancel_actor(io: Io, actor: *Io.Future(Io.Cancelable!void), done: *std.atomic.Value(bool)) void {
    actor.cancel(io) catch {};
    done.store(true, .release);
}

// Canceling the std.Io actor stops it even when a method was running: the
// method does not spend the actor's cancelation.
test "canceling the std.Io actor during a method stops it" {
    const io = testing.io;
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, Pair.options);
    defer vat.deinit();
    var actor = try io.concurrent(rpc.IoDriver.run, .{&vat});
    var impl: SleepFoo = .{ .io = io };
    const client: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    var promise = try send_now(try client.foo(io), io);
    while (!impl.started.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    var done: std.atomic.Value(bool) = .init(false);
    const thread = try std.Thread.spawn(.{}, cancel_actor, .{ io, &actor, &done });
    const stopped = try done_soon(io, &done);
    // Otherwise only a shutdown ends the actor.
    if (!stopped) rpc.IoDriver.shutdown(&vat, io);
    thread.join();
    promise.deinit(io);
    client.raw.release(io);
    try testing.expect(stopped);
}

/// Defers `foo` and keeps the handle.
const KeepFoo = struct {
    held: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *KeepFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.held = call.defer_return();
    }
};

/// Counts the allocations not yet freed, from an arena that frees them all.
const LiveCount = struct {
    arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator),
    live: usize = 0,

    fn allocator(self: *LiveCount) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = std.mem.Allocator.noResize,
            .remap = std.mem.Allocator.noRemap,
            .free = free,
        } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *LiveCount = @ptrCast(@alignCast(ctx));
        const ptr = self.arena.allocator().rawAlloc(len, alignment, ra) orelse return null;
        self.live += 1;
        return ptr;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *LiveCount = @ptrCast(@alignCast(ctx));
        self.arena.allocator().rawFree(memory, alignment, ra);
        self.live -= 1;
    }
};

// A handle must be ended: one dropped could still read its params, so the
// vat keeps its memory at deinit, a leak a testing allocator reports.
test "a vat with a deferred handle never ended leaks at deinit" {
    const io = testing.io;
    for ([_]bool{ true, false }) |end| {
        var counted: LiveCount = .{};
        defer counted.arena.deinit();
        var vat: rpc.Vat = undefined;
        try vat.init(counted.allocator(), io, Pair.options);
        var actor = try io.concurrent(rpc.IoDriver.run, .{&vat});
        var impl: KeepFoo = .{};
        const client = try rpc.local(TestInterface, &vat, io, &impl);
        var promise = try send_now(try client.foo(io), io);
        try testing.expectEqual(1, (try vat.sync(io)).handles);
        if (end) impl.held.?.fail(io, .init(.failed, "ended"));
        promise.deinit(io);
        client.raw.release(io);
        rpc.IoDriver.shutdown(&vat, io);
        actor.await(io) catch {};
        vat.deinit();
        try testing.expectEqual(end, counted.live == 0);
    }
}

// A connection's step can hand the vat frames, such as the rest of a burst
// past the frame budget of a turn, and the vat can then queue a frame for a
// connection stepped earlier in the turn. The io_uring loop slept with it
// queued, until something else woke it.
test "a frame queued for a connection stepped earlier in the turn goes out" {
    for (drivers) |driver| {
        const ms = try forward_after_burst(driver, Pair.options.calls_max);
        try testing.expect(ms < 2000);
    }
}

/// Forwards every call to `target`, with a tail call.
const ForwardAll = struct {
    target: rpc.Client = .{},

    fn server(self: *ForwardAll) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *ForwardAll = @ptrCast(@alignCast(ptr));
        ctx.tail_call(try ctx.tail_request(self.target, 1, 0));
    }
};

/// Counts the calls it gets.
const CountCalls = struct {
    calls: std.atomic.Value(u32) = .init(0),
    fn server(self: *CountCalls) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }
    fn dispatch(ptr: *anyopaque, _: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *CountCalls = @ptrCast(@alignCast(ptr));
        _ = self.calls.fetchAdd(1, .release);
    }
};

fn forward_after_burst(driver: Driver, finishes: u32) !u64 {
    const io = testing.io;
    var far_impl: CountCalls = .{};
    var far: Node = undefined;
    var far_actors: Io.Group = .init;
    var far_connections: Io.Group = .init;
    var o = Pair.options;
    o.bootstrap = far_impl.server();
    try far.start(io, .io, o, &far_actors);
    defer {
        far.stop(io);
        far_connections.cancel(io);
        far_actors.cancel(io);
        far.deinit();
    }
    var proxy: ForwardAll = .{};
    var raw: Raw = undefined;
    raw.actors = .init;
    raw.connections = .init;
    raw.frames_sent = 0;
    raw.bytes_sent = 0;
    var vo = Pair.options;
    vo.bootstrap = proxy.server();
    try raw.node.start(io, driver, vo, &raw.actors);
    // The far peer first: session 0, stepped before the raw peer's.
    const x, const y = try loopback(io);
    const s_far = try raw.node.attach(io, &raw.connections, y);
    try testing.expectEqual(0, s_far);
    _ = try far.attach(io, &far_connections, x);
    proxy.target = try raw.node.vat.bootstrap(io, s_far);
    try raw.connect(io);
    try testing.expectEqual(1, raw.session);
    defer {
        proxy.target.release(io);
        raw.deinit(io);
    }
    const boot = try raw.bootstrap_export(io);
    // Settled: the proxy's bootstrap of the far peer and the raw peer's.
    try io.sleep(.fromMilliseconds(100), .awake);
    _ = try raw.node.vat.sync(io);
    _ = try far.vat.sync(io);
    try io.sleep(.fromMilliseconds(100), .awake);
    // One write: `finishes` Finish frames for unknown questions, which the
    // vat ignores without a reply, then a call the proxy forwards.
    var out: Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    for (0..finishes) |k| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const finish = try (try msg.init_root(rpc.wire.Message)).init_finish();
        finish.set_question_id(@intCast(100 + k));
        try capnp.write_message(&out.writer, &msg);
    }
    {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const c = try (try msg.init_root(rpc.wire.Message)).init_call();
        c.set_question_id(1);
        c.set_interface_id(1);
        c.set_method_id(0);
        (try c.init_target()).set_imported_cap(boot);
        const params = try c.init_params();
        _ = try params.get_content().init_struct(0, 0);
        try capnp.write_message(&out.writer, &msg);
    }
    const start = Io.Clock.awake.now(io).nanoseconds;
    try raw.send(io, out.written());
    // Only the far vat is looked at: a barrier on the proxy would wake it.
    var ms: u64 = 0;
    while (ms < 2000) {
        if (far_impl.calls.load(.acquire) == 1) break;
        try io.sleep(.fromMilliseconds(1), .awake);
        const ns = Io.Clock.awake.now(io).nanoseconds - start;
        ms = @intCast(@divTrunc(ns, std.time.ns_per_ms));
    }
    // Any command wakes the proxy's loop, so the call ends either way.
    _ = try raw.node.vat.sync(io);
    for (0..1000) |_| {
        if (far_impl.calls.load(.acquire) == 1) break;
        try io.sleep(.fromMilliseconds(5), .awake);
    }
    return ms;
}

/// The vat has megabytes queued for a peer that stopped reading but did
/// not hang up, so its writer blocks. Ending the vat's connections, by
/// shutting the vat down or canceling them, must not wait for the peer.
fn test_blocked_writer_ends(driver: Driver, how: enum { shutdown, cancel }) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 400;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: t.TestExtends.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    var promises: [100]rpc.Promise(t.TestExtends.Methods.corge) = undefined;
    for (&promises) |*p| {
        var request = try client.corge(io);
        @memset(try (try request.params()).init_data_field(40 * 1024), 7);
        p.* = try request.send(io);
    }
    _ = try raw.node.vat.sync(io);
    var done: std.atomic.Value(bool) = .init(false);
    var ended = false;
    switch (how) {
        .shutdown => {
            if (driver == .io) rpc.IoDriver.shutdown(&raw.node.vat, io);
            raw.node.stop(io);
            var waiter = try io.concurrent(await_group, .{ io, &raw.connections, &done });
            ended = try done_soon(io, &done);
            raw.stream.close(io);
            _ = try done_soon(io, &done);
            waiter.cancel(io) catch {};
        },
        .cancel => {
            var canceler = try io.concurrent(cancel_group, .{ io, &raw.connections, &done });
            ended = try done_soon(io, &done);
            raw.stream.close(io);
            _ = try done_soon(io, &done);
            canceler.cancel(io) catch {};
            raw.node.stop(io);
        },
    }
    for (&promises) |*p| p.deinit(io);
    client.raw.release(io);
    raw.connections.cancel(io);
    raw.actors.cancel(io);
    raw.node.deinit();
    try testing.expect(ended);
}

test "canceling connections ends a writer blocked on its peer" {
    // The io_uring driver's connections are not in a group.
    try test_blocked_writer_ends(.io, .cancel);
}

test "shutdown ends a writer blocked on its peer" {
    for (drivers) |driver| try test_blocked_writer_ends(driver, .shutdown);
}

/// Resident memory, from /proc/self/statm.
fn resident_bytes(io: Io) !usize {
    var buffer: [128]u8 = undefined;
    const statm = try std.Io.Dir.cwd().readFile(io, "/proc/self/statm", &buffer);
    var fields = std.mem.tokenizeScalar(u8, statm, ' ');
    _ = fields.next();
    return try std.fmt.parseInt(usize, fields.next().?, 10) * std.heap.pageSize();
}

test "a vat's message slots are not resident until used" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    var vat: rpc.Vat = undefined;
    const before = try resident_bytes(io);
    try vat.init(testing.allocator, io, .{});
    defer vat.deinit();
    const grown = try resident_bytes(io) -| before;
    try testing.expect(grown < vat.bytes_buffer.len / 2);
}

test "a cut exception reason stays valid UTF-8" {
    // The cut would land inside the two bytes of "é".
    const text = @as([rpc.Vat.reason_bytes_max - 1]u8, @splat('a')) ++ "é";
    const f: rpc.Failure = .init(.failed, text);
    try testing.expect(std.unicode.utf8ValidateSlice(f.reason()));
    try testing.expectEqual(rpc.Vat.reason_bytes_max - 1, f.reason().len);
}

/// A peer's message of many segments, which no message a vat builds has.
fn test_multi_segment_frame(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer raw.deinit(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    msg.arena.next_size = 1;
    msg.arena.grow = false;
    (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try testing.expect(msg.segment_count() > 1);
    try raw.send_message(io, &msg);
    var reply = try raw.next_return(0);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(1, (try (try ret.get_results()).get_cap_table()).len());
}

test "a vat reads a frame of many segments" {
    for (drivers) |driver| try test_multi_segment_frame(driver);
}

/// Defers its return, then fails anyway: the vat must forget the deferral.
const DeferThenFail = struct {
    calls: u32 = 0,
    held: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *DeferThenFail, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.calls += 1;
        self.held = call.defer_return();
        return error.Failed;
    }
};

// A method that deferred and then failed leaves nothing for shutdown
// to fail a second time.
fn test_defer_then_fail(driver: Driver) !void {
    const io = testing.io;
    var impl: DeferThenFail = .{};
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer pair.deinit(io);
    const client = try pair.bootstrap(io, TestInterface);
    defer client.raw.release(io);
    var request = try client.foo(io);
    const params = try request.params();
    params.set_i(123);
    params.set_j(true);
    var promise = try request.send(io);
    defer promise.deinit(io);
    try testing.expectError(error.Failed, promise.wait(io));
    try testing.expectEqual(0, (try pair.server.vat.sync(io)).deferred);
    // The server vat shuts down while the client still holds the promise.
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&pair.server.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) pair.server.uring.shutdown(io) else unreachable,
    }
    try testing.expectEqual(1, impl.calls);
    // Its handle still ends, after the shutdown.
    impl.held.?.fail(io, .init(.failed, "late"));
}

test "a method that defers and then fails survives shutdown" {
    for (drivers) |driver| try test_defer_then_fail(driver);
}

// A capability written over a struct zeroes the struct, as C++
// setCapabilityPointer does, so the old bytes never reach the peer.
test "set_capability zeroes what it replaces" {
    const io = testing.io;
    var count: Counter = .init(0);
    var pair: Pair = undefined;
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    try pair.init(io, .io, null);
    defer pair.deinit(io);
    const local = try pair.client.vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    defer local.release(io);
    var clients: [1]rpc.Client = undefined;
    var table: capnp.CapTable = .{ .clients = &clients };
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    mb.set_cap_table(&table);
    const root = try mb.root_pointer();
    const sb = try root.init_struct(0, 1);
    const p = sb.get_pointer(0);
    const inner = try p.init_struct(1, 0);
    @memset(inner.data(), 0xaa);
    try p.set_capability(local);
    defer for (table.items()) |c| c.release(io);
    for (mb.segment(0)) |b| try testing.expect(b != 0xaa);
}

fn send_take_from_other(raw: *Raw, io: Io, question: u32, other: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const ret = try (try msg.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(question);
    ret.set_take_from_other_question(other);
    try raw.send_message(io, &msg);
}

fn test_linked_question_reused(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 3;
    // 3 per question, answers 3 + 3, local 6: 15 promises.
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    r.impl.echo_mode = .tail;
    const p = &r.raw;
    const vat = &p.node.vat;
    // O: results sent to `yourself`, deferred; its results hold the bootstrap.
    try r.call(io, .{ .question = 1, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.never_return.id, .caps = &.{.{ .receiver_hosted = r.bootstrap }}, .yourself = true });
    _ = try p.sync(io, 1);
    // A: echo of this peer's capability 5, a tail call to it: question Q.
    try r.call(io, .{ .question = 2, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.echo.id, .caps = &.{.{ .sender_hosted = 5 }}, .yourself = true });
    const q = try p.next_call();
    // Fill the promises: each echo's tail call stays, as a finished
    // question this peer never answers, or as a call waiting for one.
    for (0..8) |j| {
        const id: u32 = @intCast(10 + j);
        try r.call(io, .{ .question = id, .target = 0, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.echo.id, .caps = &.{.{ .sender_hosted = 5 }}, .yourself = true });
        _ = try p.sync(io, 1);
        try p.send_finish(io, id, false);
        _ = try p.sync(io, 1);
    }
    for ([_]u32{ 40, 41 }) |id| {
        try p.send_bootstrap(io, id);
        _ = try p.sync(io, 1);
    }
    // W1, queued on O: its capability is a pipeline on A, which is Q.
    try r.call(io, .{ .question = 30, .target = 0, .promised = 1, .interface_id = t.TestCallOrder.type_id, .method_id = t.TestCallOrder.Methods.get_call_sequence.id, .caps = &.{.{ .receiver_answer = 2 }} });
    _ = try p.sync(io, 1);
    // A goes: W1's capability is all that holds Q.
    try p.send_finish(io, 2, false);
    _ = try p.sync(io, 1);
    // W2, queued on O behind W1: an echo of the bootstrap, a tail call.
    try r.call(io, .{ .question = 31, .target = 0, .promised = 1, .interface_id = MoreStuff.type_id, .method_id = MoreStuff.Methods.echo.id, .caps = &.{.{ .receiver_hosted = r.bootstrap }} });
    _ = try p.sync(io, 1);
    // Q takes O's results: Q's tail is O.
    try send_take_from_other(p, io, q, 1);
    // A frame read while a `Return` waits for its writer parks until the
    // write is reported: the barrier counts it received, not applied.
    var u = try p.sync(io, 1);
    for (0..5000) |_| {
        if (u.parked == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
        u = try p.sync(io, 1);
    } else return error.NeverUnparked;
    try testing.expectEqual(vat.promises.len, u.promises);
    // O ends: W1 runs and frees Q, W2's tail call takes Q's index.
    r.impl.never.?.finish(io);
    r.impl.never = null;
    _ = try p.sync(io, 0);
    // W2's echo tail-calls the bootstrap's echo with no capability, which
    // fails: W2 must return an exception, not O's results.
    var w2 = try p.next_return(31);
    defer w2.deinit();
    const w2_ret = try (try w2.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.exception, w2_ret.which());
    p.stream.shutdown(io, .both) catch {};
    for (0..5000) |_| {
        if ((try vat.sync(io)).sessions == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.SessionStays;
    try r.impl.tasks.await(io);
    const end = try vat.sync(io);
    try testing.expectEqual(0, end.promises);
}

// A question that `takeFromOtherQuestion` linked to an answer is held only
// by pipelines on it. Completing the answer redelivers calls that can drop
// them, and a later call's tail call can take the question's index: that
// new promise must not get the answer's results.
test "completing a linked answer does not complete a promise reusing its question" {
    for (drivers) |driver| try test_linked_question_reused(driver);
}

/// Calls wait for a free question, and sending each one frees the question
/// the next one takes: the actor sends them in one loop, not one nested in
/// the other.
fn test_waiting_calls_free_in_a_loop(driver: Driver) !void {
    // The vat's actor runs with a small stack, which one frame per waiting
    // call would overflow.
    var threaded: std.Io.Threaded = .init(testing.allocator, .{ .stack_size = small_stack_bytes });
    defer threaded.deinit();
    const io = threaded.io();
    const n = 500;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = n + 2;
    options.message_bytes_max = 16 * 1024;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    r.impl.echo_mode = .tail;
    // Echoes 1 .. n+2, each a tail call back here as question R_q, which
    // returns resultsSentElsewhere: they hold every question of the vat.
    for (1..n + 3) |q| {
        try r.call(io, .{
            .question = @intCast(q),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 5 }},
        });
        try send_results_sent_elsewhere(&r.raw, io, try r.raw.next_call());
    }
    _ = try r.raw.sync(io, 0);
    // W_k, on echo 1 and so on R_1, carries a pipeline on echo k+1, so on
    // R_{k+1}. Each waits for a question.
    for (1..n + 1) |k| {
        try r.call(io, .{
            .question = @intCast(100000 + k),
            .target = 0,
            .promised = 1,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .receiver_answer_field = .{ .question = @intCast(k + 1), .field = 0 } }},
        });
    }
    // Echoes 2 .. n+1 go: W_k's capability is all that holds R_{k+1}.
    for (2..n + 2) |q| try r.raw.send_finish(io, @intCast(q), false);
    _ = try r.raw.sync(io, 0);
    // Echo n+2 goes and frees R_{n+2}: W_1 takes it, and sending W_1
    // frees R_2 for W_2, and so on.
    try r.raw.send_finish(io, n + 2, false);
    _ = try r.raw.sync(io, 0);
    // Every W_k reaches this peer.
    for (0..n) |_| _ = try r.raw.next_call();
}

test "waiting calls that each free the next one's question go in a loop" {
    for (drivers) |driver| try test_waiting_calls_free_in_a_loop(driver);
}

/// Defers every `foo` call it gets while `hold`, and answers it otherwise.
const DeferFoo = struct {
    hold: bool = true,
    held: [64]rpc.Deferred(TestInterface.Methods.foo) = undefined,
    count: u32 = 0,
    mutex: Io.Mutex = .init,

    pub const partial = true;

    pub fn foo(self: *DeferFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if (!self.hold) return (try call.results()).set_x("foo");
        self.mutex.lockUncancelable(testing.io);
        defer self.mutex.unlock(testing.io);
        self.held[self.count] = call.defer_return();
        self.count += 1;
    }

    /// Returns how many calls it finished: the actor may hold another
    /// since the caller last read `count`.
    fn finish_all(self: *DeferFoo, io: Io) !u32 {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.held[0..self.count]) |*d| {
            try (try d.results(io)).set_x("late");
            d.finish(io);
        }
        const finished = self.count;
        self.count = 0;
        return finished;
    }
};

/// A call to a local server that the vat applies after its shutdown, as a
/// call a task posted just before it is, fails: nothing would apply the
/// server's end of it.
fn test_local_call_after_shutdown(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    node.driver = driver;
    try node.vat.init(testing.allocator, io, Pair.options);
    if (driver == .uring) if (builtin.os.tag == .linux) try node.uring.init(&node.vat, testing.allocator) else unreachable;
    defer node.deinit();
    var impl: DeferFoo = .{};
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    // The actor has not started: it applies the shutdown, then the call.
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&node.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.shutdown(io) else unreachable,
    }
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    var actors: Io.Group = .init;
    switch (driver) {
        .io, .websocket, .tls, .wss => try actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) try actors.concurrent(io, Node.run_uring, .{&node.uring}) else unreachable,
    }
    try actors.await(io);
    try testing.expectEqual(0, impl.count);
    try testing.expectError(error.Disconnected, promise.wait(io));
}

test "a local call applied after shutdown fails" {
    for (drivers) |driver| try test_local_call_after_shutdown(driver);
}

/// Gemini H7: a connection attached as the vat shuts down, before its
/// actor applied the shutdown, opened after it: nothing ended the session,
/// so its bootstrap and the calls on it waited forever.
fn test_attach_racing_shutdown(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    node.driver = driver;
    try node.vat.init(testing.allocator, io, Pair.options);
    if (driver == .uring) if (builtin.os.tag == .linux) try node.uring.init(&node.vat, testing.allocator) else unreachable;
    defer node.deinit();
    const a, const b = try loopback(io);
    defer a.close(io);
    var connections: Io.Group = .init;
    defer connections.cancel(io);
    // The actor has not started: it applies the shutdown, then the open.
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&node.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.shutdown(io) else unreachable,
    }
    const session = node.attach(io, &connections, b) catch |err| {
        // A driver that opens on the actor may refuse it at once.
        b.close(io);
        return testing.expectEqual(error.Closed, err);
    };
    const client: TestInterface.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    var actors: Io.Group = .init;
    switch (driver) {
        .io, .websocket, .tls, .wss => try actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) try actors.concurrent(io, Node.run_uring, .{&node.uring}) else unreachable,
    }
    try actors.await(io);
    try wait_bounded(io, &promise);
    try testing.expectError(error.Disconnected, promise.wait(io));
}

// Gemini H12: an io_uring write that failed only shut the socket, for its
// reader to see the end. With every slot held, no read runs, so the
// session stayed open for good. The failed write now ends it.
test "a failed io_uring write ends its session with every slot held" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    const options: rpc.Options = .{ .sessions_max = 1, .calls_max = 2, .message_bytes_max = 16 * 1024 };
    try node.start(io, .uring, options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const local = try vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    defer local.release(io);
    var held: std.ArrayList(rpc.Vat.RawRequest) = .empty;
    defer {
        for (held.items) |r| r.discard(io);
        held.deinit(testing.allocator);
    }
    // Requests not sent hold their slots: the driver can arm no read.
    while (vat.slots_free.try_take()) |slot| {
        vat.slots_free.put(io, slot);
        try held.append(testing.allocator, try vat.request_start(io, local, 0, 0));
    }
    // The peer resets the connection as it closes, so the first write
    // fails, however late it runs.
    const peer, const stream = try loopback(io);
    const reset: std.os.linux.linger = .{ .onoff = 1, .linger = 0 };
    try std.posix.setsockopt(peer.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.LINGER, std.mem.asBytes(&reset));
    peer.close(io);
    var connections: Io.Group = .init;
    defer connections.cancel(io);
    const session = try node.attach(io, &connections, stream);
    const bootstrap = try vat.bootstrap(io, session);
    defer bootstrap.release(io);
    for (0..500) |_| {
        if ((try vat.sync(io)).sessions == 0) break;
        try io.sleep(.fromMilliseconds(10), .awake);
    } else return error.SessionStuckOpen;
}

test "a peer's reset raises no SIGPIPE on io_uring" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    const posix = std.posix;
    // At its default action the signal ends the process, and the run.
    const default: posix.Sigaction = .{
        .handler = .{ .handler = posix.SIG.DFL },
        .mask = posix.sigemptyset(),
        .flags = 0,
    };
    var old: posix.Sigaction = undefined;
    posix.sigaction(.PIPE, &default, &old);
    defer posix.sigaction(.PIPE, &old, null);
    var node: Node = undefined;
    var actors: Io.Group = .init;
    const options: rpc.Options = .{ .sessions_max = 1, .calls_max = 2, .message_bytes_max = 16 * 1024 };
    try node.start(io, .uring, options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    const peer, const stream = try loopback(io);
    var connections: Io.Group = .init;
    defer connections.cancel(io);
    const session = try node.attach(io, &connections, stream);
    const bootstrap = try vat.bootstrap(io, session);
    defer bootstrap.release(io);
    // Once the `Bootstrap` arrived, the peer resets: the vat reads the
    // reset, then writes its `Abort` to the socket the peer reset.
    var buffer: [64]u8 = undefined;
    var reader = peer.reader(io, &buffer);
    _ = try reader.interface.take(8);
    const reset: std.os.linux.linger = .{ .onoff = 1, .linger = 0 };
    try posix.setsockopt(peer.socket.handle, posix.SOL.SOCKET, posix.SO.LINGER, std.mem.asBytes(&reset));
    peer.close(io);
    for (0..500) |_| {
        if ((try vat.sync(io)).sessions == 0) break;
        try io.sleep(.fromMilliseconds(10), .awake);
    } else return error.SessionStuckOpen;
}

test "a connection attached as the vat shuts down fails its calls" {
    for (drivers) |driver| try test_attach_racing_shutdown(driver);
}

/// A local promise made after a shutdown is posted, and called before the
/// actor applies it, is broken with the vat, and the closed vat makes no
/// more: nothing would resolve them.
fn test_local_promise_call_after_shutdown(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    node.driver = driver;
    try node.vat.init(testing.allocator, io, Pair.options);
    if (driver == .uring) if (builtin.os.tag == .linux) try node.uring.init(&node.vat, testing.allocator) else unreachable;
    defer node.deinit();
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&node.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.shutdown(io) else unreachable,
    }
    const p = try rpc.new_promise(TestInterface.Client, &node.vat);
    defer p.client.raw.release(io);
    var promise = try send_now(try p.client.foo(io), io);
    defer promise.deinit(io);
    var actors: Io.Group = .init;
    switch (driver) {
        .io, .websocket, .tls, .wss => try actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) try actors.concurrent(io, Node.run_uring, .{&node.uring}) else unreachable,
    }
    try actors.await(io);
    try testing.expectError(error.Disconnected, promise.wait(io));
    try testing.expectError(error.Closed, rpc.new_promise(TestInterface.Client, &node.vat));
}

test "a call on a local promise made after shutdown is posted fails" {
    for (drivers) |driver| try test_local_promise_call_after_shutdown(driver);
}

const ShutdownRacer = struct {
    promises: [8]rpc.Promise(TestInterface.Methods.foo) = undefined,
    sent: usize = 0,
    go: std.atomic.Value(bool) = .init(false),

    /// Makes local promises and calls them while the vat shuts down.
    fn run(racer: *ShutdownRacer, vat: *rpc.Vat, io: Io) void {
        while (!racer.go.load(.acquire)) std.atomic.spinLoopHint();
        for (&racer.promises) |*promise| {
            const p = rpc.new_promise(TestInterface.Client, vat) catch return;
            defer p.client.raw.release(io);
            var request = p.client.foo(io) catch return;
            promise.* = request.send(io) catch return;
            racer.sent += 1;
        }
    }
};

// A local promise a task makes while the vat applies its shutdown is
// broken too: a call on it fails, where nothing would ever resolve it.
test "a call on a local promise made during shutdown fails" {
    const io = testing.io;
    var prng: std.Random.DefaultPrng = .init(testing.random_seed);
    for (0..1000) |_| {
        var vat: rpc.Vat = undefined;
        try vat.init(testing.allocator, io, Pair.options);
        defer vat.deinit();
        var actor = try io.concurrent(rpc.IoDriver.run, .{&vat});
        var racer: ShutdownRacer = .{};
        var task = try io.concurrent(ShutdownRacer.run, .{ &racer, &vat, io });
        racer.go.store(true, .release);
        for (0..prng.random().uintLessThan(u32, 4000)) |_| std.atomic.spinLoopHint();
        rpc.IoDriver.shutdown(&vat, io);
        task.await(io);
        actor.await(io) catch {};
        // The actor is gone: a call still pending would never end.
        for (racer.promises[0..racer.sent]) |*promise| {
            const entry = &vat.promises[promise.raw.handle.index];
            try testing.expectEqual(.done, @atomicLoad(@TypeOf(entry.state), &entry.state, .acquire));
            promise.deinit(io);
        }
    }
}

/// The vat refuses a frame read in one piece with a bootstrap before it,
/// or sees its peer hang up while one of its calls is held: either way,
/// the bootstrap's `Return` and the `Abort` reach the peer before the
/// connection closes.
fn test_refused_frame_after_bootstrap(driver: Driver, too_many_segments: bool) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    var buffer: [4096]u8 = undefined;
    var w = raw.stream.writer(io, &buffer);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try capnp.write_message(&w.interface, &msg);
    var header: [8]u8 = @splat(0);
    if (too_many_segments) {
        std.mem.writeInt(u32, header[0..4], 999, .little);
    } else {
        std.mem.writeInt(u32, header[4..8], Pair.options.message_bytes_max / 8 + 1, .little);
    }
    try w.interface.writeAll(&header);
    try w.interface.flush();
    // As rpc.c++ does, the `Abort` says the message was refused.
    try expect_return_then_abort(&raw, 1, .failed);
}

fn expect_return_then_abort(
    raw: *Raw,
    returns_expected: u32,
    abort_type: rpc.wire.Exception.Type,
) !void {
    var returns: u32 = 0;
    var aborts: u32 = 0;
    while (try raw.next()) |m| {
        var reply = m;
        defer reply.deinit();
        const root = try reply.get_root(rpc.wire.Message);
        switch (root.which()) {
            .@"return" => returns += 1,
            .abort => {
                aborts += 1;
                try testing.expectEqual(abort_type, (try root.get_abort()).get_type());
            },
            else => {},
        }
    }
    try testing.expectEqual(returns_expected, returns);
    try testing.expectEqual(1, aborts);
}

fn test_half_close_while_held(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(Streaming, &impl));
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const cap = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    // The last call is held, behind `calls_max` the server holds.
    for (1..Pair.options.calls_max + 2) |question| {
        try raw.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = cap,
            .interface_id = Streaming.type_id,
            .method_id = StreamI.id,
        });
    }
    try wait_running(io, &raw.node.vat, &impl);
    while ((try raw.node.vat.sync(io)).parked == 0) try io.sleep(.fromMilliseconds(1), .awake);
    try raw.stream.shutdown(io, .send);
    try expect_return_then_abort(&raw, 0, .disconnected);
    impl.fulfill(io);
}

test "a refused frame or a hang-up while held sends the replies and Abort first" {
    for (drivers) |driver| {
        try test_refused_frame_after_bootstrap(driver, false);
        try test_refused_frame_after_bootstrap(driver, true);
        try test_half_close_while_held(driver);
    }
}

/// After the std.Io reader watched a held connection and went on reading,
/// a peer that half-closes still gets the replies to all it sent, and the
/// `Abort`: the canceled watch leaves nothing that reads as a cancel.
fn test_half_close_after_held(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 2;
    var impl: DeferFoo = .{};
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const target = try raw.bootstrap_export(io);
    // Two calls take every answer, the third parks, and the reader reads
    // ahead its limit, then watches the connection.
    var question: u32 = 1;
    while (question <= 7) : (question += 1) try send_foo(&raw, io, &minter, question, target);
    while ((try raw.node.vat.sync(io)).deferred < 2) try io.sleep(.fromMilliseconds(1), .awake);
    try io.sleep(.fromMilliseconds(50), .awake);
    impl.hold = false;
    _ = try impl.finish_all(io);
    for (0..7) |_| {
        var m = try raw.next_kind(.@"return");
        m.deinit();
    }
    while (question <= 19) : (question += 1) try send_foo(&raw, io, &minter, question, target);
    try raw.stream.shutdown(io, .send);
    try expect_return_then_abort(&raw, 12, .disconnected);
}

fn send_foo(raw: *Raw, io: Io, minter: *Minter, question: u32, target: u32) !void {
    try raw.send_call(io, minter, .{
        .question = question,
        .target = target,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
}

test "a half-close after a held read still gets every reply" {
    for (drivers) |driver| try test_half_close_after_held(driver);
}

/// A peer that hangs up while its reader waits for a slot, which other
/// peers could hold forever, ends its session, and the vat frees it.
fn test_hang_up_while_starved(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 4;
    var impl: DeferFoo = .{};
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const target = try raw.bootstrap_export(io);
    const vat = &raw.node.vat;
    // Held calls keep their frames' slots.
    try send_foo(&raw, io, &minter, 1, target);
    try send_foo(&raw, io, &minter, 2, target);
    while ((try vat.sync(io)).deferred < 2) try io.sleep(.fromMilliseconds(1), .awake);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    // At most one slot is left, the session's own: the reader waits for one
    // to read the second of these into, or both.
    try send_foo(&raw, io, &minter, 3, target);
    try send_foo(&raw, io, &minter, 4, target);
    try io.sleep(.fromMilliseconds(50), .awake);
    try testing.expect((try vat.sync(io)).deferred <= 3);
    try raw.stream.shutdown(io, .send);
    var abort = try raw.next_kind(.abort);
    abort.deinit();
    impl.hold = false;
    _ = try impl.finish_all(io);
    while ((try vat.sync(io)).sessions > 0) {
        _ = try impl.finish_all(io);
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    for (taken.items) |s| vat.slots_free.put(io, s);
    try testing.expectEqual(vat.slots.len, try free_slots(io, vat));
}

test "a peer that hangs up while its reader waits for a slot is freed" {
    for (drivers) |driver| try test_hang_up_while_starved(driver);
}

/// A std.Io reader waiting for a slot stops at the vat's shutdown, which
/// frees no slot to it: its peer's hang-up, which would end the wait, finds
/// the inbox closed.
fn test_shutdown_while_starved(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 4;
    var impl: DeferFoo = .{};
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const target = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    const vat = &raw.node.vat;
    // Every slot taken, the session's own too, and none for shutdown to free.
    while ((try vat.sync(io)).slots > 0) try io.sleep(.fromMilliseconds(1), .awake);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    const own = vat.reserve_take(raw.session);
    try testing.expect(own != null);
    try send_foo(&raw, io, &minter, 1, target);
    while (vat.slots_free.waiters.load(.seq_cst) == 0) try io.sleep(.fromMilliseconds(1), .awake);
    rpc.IoDriver.shutdown(vat, io);
    var waited: u32 = 0;
    while (vat.slots_free.waiters.load(.seq_cst) > 0 and waited < 2000) : (waited += 1) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const stopped = vat.slots_free.waiters.load(.seq_cst) == 0;
    for (taken.items) |s| vat.slots_free.put(io, s);
    if (own) |s| vat.slot_give(io, s);
    _ = impl.finish_all(io) catch {};
    try testing.expect(stopped);
}

test "a std.Io reader waiting for a slot stops at shutdown" {
    for (drivers) |driver| switch (driver) {
        .io, .websocket, .tls, .wss => try test_shutdown_while_starved(driver),
        .uring, .uring_websocket, .uring_tls, .uring_wss => {},
    };
}

/// A stream call that failed keeps only its failure for the capability's
/// later stream calls: its question finishes at once, as in `rpc.c++`,
/// and does not hold a turn of `calls_max` until the capability goes.
fn test_failed_stream_finishes(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 4;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: Streaming.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    var request = try client.do_stream_i(io);
    (try request.params()).set_i(1);
    try request.send_stream(io);
    const q = try raw.next_call();
    try send_return_exception(&raw, io, q);
    _ = try raw.sync(io, 0);
    var finish = try send_now(try client.finish_stream(io), io);
    defer finish.deinit(io);
    // The `Finish` comes before the next call.
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        switch (root.which()) {
            .finish => if ((try root.get_finish()).get_question_id() == q) break,
            .call => return error.NoFinish,
            else => {},
        }
    }
    try raw.send_return_caps(io, &minter, try raw.next_call(), &.{});
    _ = finish.wait(io) catch {};
}

test "a failed stream call's question finishes at once" {
    for (drivers) |driver| try test_failed_stream_finishes(driver);
}

/// A call refused as overloaded never had its capabilities read: its
/// `Return` releases them, as no `Release` for them will come.
fn test_overloaded_call_releases_params(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    // Answers kept unfinished fill the session's share and the pool.
    const keep = Pair.options.calls_max * (1 + @as(u32, Pair.options.sessions_max));
    for (0..keep) |i| {
        try r.call(io, .{
            .question = @intCast(10 + i),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 1 }},
        });
        var ret = try r.raw.next_return(@intCast(10 + i));
        ret.deinit();
    }
    try r.call(io, .{
        .question = 5000,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var m = try r.raw.next_return(5000);
    defer m.deinit();
    const ret = try (try m.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.exception, ret.which());
    try testing.expectEqual(rpc.wire.Exception.Type.overloaded, (try ret.get_exception()).get_type());
    try testing.expect(ret.get_release_param_caps());
}

/// A peer's call that finds no free promise, as local calls may have taken
/// them all, is refused `overloaded`, not left without a `Return`.
fn test_no_promise_refuses_the_call(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), Pair.options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    _ = try vat.sync(io);
    const taken = try testing.allocator.alloc(u32, vat.promises.len);
    defer testing.allocator.free(taken);
    const n = try vat.promise_free.getUncancelable(io, taken, 0);
    defer _ = vat.promise_free.putUncancelable(io, taken[0..n], n) catch {};
    try testing.expectEqual(vat.promises.len, n);
    try raw.send_bootstrap(io, 5);
    var m = try raw.next_return(5);
    defer m.deinit();
    const ret = try (try m.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.overloaded, (try ret.get_exception()).get_type());
}

test "a peer's call that finds no free promise is refused" {
    for (drivers) |driver| try test_no_promise_refuses_the_call(driver);
}

test "a call refused as overloaded releases its params' capabilities" {
    for (drivers) |driver| try test_overloaded_call_releases_params(driver);
}

/// More of the peer's promises than `calls_max` resolve back to this vat,
/// each after it echoed them: each embargoes, as in `rpc.c++`, which sets
/// no limit, and none aborts the connection.
fn test_embargoes_past_calls_max(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 2;
    // The answers the session may keep, but for the bootstrap's.
    const n = rpc.Vat.answers_per_session_max(options) - 1;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    // The vat echoes each promise, so it was written into a message, and
    // keeps it in the unfinished answer.
    for (0..n) |k| {
        try r.call(io, .{
            .question = @intCast(1 + k),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_promise = @intCast(100 + k) }},
        });
        var ret = try r.raw.next_return(@intCast(1 + k));
        ret.deinit();
    }
    for (0..n) |k| try r.raw.send_resolve(io, @intCast(100 + k), .{ .receiver_hosted = r.bootstrap });
    try r.raw.send_bootstrap(io, 9999);
    var disembargoes: u32 = 0;
    while (true) {
        var m = (try r.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        switch (root.which()) {
            .disembargo => disembargoes += 1,
            .abort => return error.Aborted,
            .@"return" => if ((try root.get_return()).get_answer_id() == 9999) break,
            else => {},
        }
    }
    try testing.expectEqual(n, disembargoes);
}

test "more promises resolving back than calls_max embargo" {
    for (drivers) |driver| try test_embargoes_past_calls_max(driver);
}

/// Every question of the vat to its peer is taken and one more call waits.
/// The peer meanwhile passes capabilities the vat drops at once: their
/// `Release`s go out as C++ sends them, and do not pile up behind the
/// waiting call, which names none of them, until the session aborts.
fn test_releases_pass_waiting_calls(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 1;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    // The vat holds the peer's capability 7, and calls it twice.
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var held = try r.raw.next_return(1);
    held.deinit();
    try r.raw.send_finish(io, 1, false);
    _ = try r.raw.sync(io, 0);
    const ms: MoreStuff.Client = .{ .raw = r.impl.held };
    r.impl.held = .{};
    defer ms.raw.release(io);
    var promises: [2]rpc.Promise(MoreStuff.Methods.echo) = undefined;
    for (&promises) |*p| p.* = try send_now(try ms.echo(io), io);
    defer for (&promises) |*p| p.deinit(io);
    _ = try r.raw.sync(io, 0);
    for (100..100 + 500) |q| {
        try r.call(io, .{
            .question = @intCast(q),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.get_null.id,
            .caps = &.{.{ .sender_hosted = 9 }},
        });
        var ret = try r.raw.next_return(@intCast(q));
        ret.deinit();
        try r.raw.send_finish(io, @intCast(q), false);
    }
}

test "Releases no waiting call names pass the calls waiting for a question" {
    for (drivers) |driver| try test_releases_pass_waiting_calls(driver);
}

/// Sends `n` calls to `foo` on `target`, from question `first` on, in one
/// write, so the vat reads many in one piece.
fn send_foo_burst(raw: *Raw, io: Io, first: u32, n: u32, target: u32) !void {
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    for (first..first + n) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const c = try (try msg.init_root(rpc.wire.Message)).init_call();
        c.set_question_id(@intCast(question));
        c.set_interface_id(TestInterface.type_id);
        c.set_method_id(TestInterface.Methods.foo.id);
        (try c.init_target()).set_imported_cap(target);
        _ = try (try c.init_params()).get_content().init_struct(0, 0);
        try capnp.write_message(&out.writer, &msg);
    }
    try raw.send(io, out.written());
    raw.frames_sent += n;
    raw.bytes_sent += out.written().len;
}

// Calls read in one piece wait while every answer is in flight. Each byte
// the io_uring driver read is copied out of the held slot at most once,
// however many times reading stops and goes on.
test "a held io_uring read moves each byte once" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 4;
    var impl: DeferFoo = .{};
    var raw: Raw = undefined;
    try raw.init_options(io, .uring, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const target = try raw.bootstrap_export(io);
    const n = 200;
    const before = raw.bytes_sent;
    try send_foo_burst(&raw, io, 1, n, target);
    const sent = raw.bytes_sent - before;
    var returns: u32 = 0;
    while (returns < n) {
        while ((try raw.node.vat.sync(io)).deferred == 0) try io.sleep(.fromMilliseconds(1), .awake);
        const held = try impl.finish_all(io);
        for (0..held) |_| {
            var m = try raw.next_kind(.@"return");
            m.deinit();
        }
        returns += held;
    }
    try testing.expect(raw.node.uring.moved_bytes <= sent);
}

// A peer that reads everything sends many more calls than the vat has
// slots in one write, each answered at once: the io_uring driver hands the
// vat no more of them per turn than a std.Io reader reads ahead, so the
// replies go out between them and every call gets its results.
test "a burst of calls in one read gets every result on io_uring" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    var impl: DeferFoo = .{ .hold = false };
    var raw: Raw = undefined;
    try raw.init(io, .uring, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    const target = try raw.bootstrap_export(io);
    const n = 3 * rpc.Vat.slots_count(Pair.options);
    try send_foo_burst(&raw, io, 1, n, target);
    for (0..n) |_| {
        var m = try raw.next_kind(.@"return");
        defer m.deinit();
        const ret = try (try m.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.results, ret.which());
    }
}

// A client belongs to its vat: a message or promise of another vat in the
// same program refuses it, where it would name an unrelated capability of
// that vat on the wire.
test "a client of another vat is refused" {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    try pair.init(io, .io, null);
    defer pair.deinit(io);
    var other: Pair = undefined;
    try other.init(io, .io, null);
    defer other.deinit(io);
    const foreign: TestInterface.Client = .{ .raw = try other.client.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer foreign.raw.release(io);
    var more: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    defer more.deinit();
    const local: t.TestMoreStuff.Client = .{ .raw = try pair.client.vat.local_client(io, rpc.Server.of(t.TestMoreStuff, &more)) };
    defer local.raw.release(io);
    var request = try local.call_foo(io);
    defer request.raw.discard(io);
    try testing.expectError(error.InvalidCapability, (try request.params()).set_cap(foreign));
    const p = try rpc.new_promise(TestInterface.Client, &pair.client.vat);
    defer p.client.raw.release(io);
    p.resolver.resolve(io, foreign);
    try testing.expectError(error.Failed, expect_foo(io, p.client));
}

// A deferred call's handle ends its call once: used again after `finish`,
// it does nothing, and a later call that reuses its promise entry is left
// alone.
test "a deferred handle used again after finish does nothing" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 2, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: DeferFoo = .{};
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promises: [64]rpc.Promise(TestInterface.Methods.foo) = undefined;
    promises[0] = try send_now(try client.foo(io), io);
    while ((try node.vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
    var first = impl.held[0];
    try (try first.results(io)).set_x("first");
    first.finish(io);
    _ = try promises[0].wait(io);
    promises[0].deinit(io);
    // Calls, left deferred, until one takes the first call's entry.
    var i: u32 = 1;
    while (i < promises.len) : (i += 1) {
        promises[i] = try send_now(try client.foo(io), io);
        while ((try node.vat.sync(io)).deferred < i) try io.sleep(.fromMilliseconds(1), .awake);
        if (impl.held[i].raw.ctx.promise.index == impl.held[0].raw.ctx.promise.index) break;
    } else return error.NoReuse;
    first.fail(io, .init(.failed, "late"));
    impl.count = 1;
    for (impl.held[1 .. i + 1]) |*d| {
        try (try d.results(io)).set_x("later");
        d.finish(io);
    }
    for (promises[1 .. i + 1]) |*p| {
        const response = try p.wait(io);
        try testing.expectEqualStrings("later", try (try response.results()).get_x());
        p.deinit(io);
    }
}

// As "a deferred handle used again after finish does nothing", with
// `tail_call` as the second use: the request is discarded, and the later
// call that reuses the entry is left alone.
test "a deferred handle tail-called after finish does nothing" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 2, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: DeferFoo = .{};
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promises: [64]rpc.Promise(TestInterface.Methods.foo) = undefined;
    promises[0] = try send_now(try client.foo(io), io);
    while ((try node.vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
    var first = impl.held[0];
    try (try first.results(io)).set_x("first");
    first.finish(io);
    _ = try promises[0].wait(io);
    promises[0].deinit(io);
    var i: u32 = 1;
    while (i < promises.len) : (i += 1) {
        promises[i] = try send_now(try client.foo(io), io);
        while ((try node.vat.sync(io)).deferred < i) try io.sleep(.fromMilliseconds(1), .awake);
        if (impl.held[i].raw.ctx.promise.index == impl.held[0].raw.ctx.promise.index) break;
    } else return error.NoReuse;
    impl.hold = false;
    var tail = try client.foo(io);
    first.tail_call(io, &tail);
    impl.count = 1;
    for (impl.held[1 .. i + 1]) |*d| {
        try (try d.results(io)).set_x("later");
        d.finish(io);
    }
    for (promises[1 .. i + 1]) |*p| {
        const response = try p.wait(io);
        try testing.expectEqualStrings("later", try (try response.results()).get_x());
        p.deinit(io);
    }
    try testing.expectEqual(0, (try node.vat.sync(io)).deferred);
}

/// Reads the vat's next `Call` and returns its cap table's length.
fn next_call_caps(raw: *Raw) !u32 {
    while (true) {
        var m = (try raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .call) continue;
        return (try (try (try root.get_call()).get_params()).get_cap_table()).len();
    }
}

/// `echo` tail-calls `echo` on its capability, as `TestMoreStuffImpl` in
/// tail mode. The first `hold` keeps its capability; a later one calls
/// `echo` on the kept one from this method, passing its capability: a
/// call the vat builds, which is not a forwarded frame.
const BuiltCallImpl = struct {
    io: Io,
    held: rpc.Client = .{},
    x: ?rpc.Promise(MoreStuff.Methods.echo) = null,

    pub const partial = true;

    pub fn echo(_: *BuiltCallImpl, call: rpc.Call(MoreStuff.Methods.echo)) rpc.Error!void {
        const cap = try (try call.params()).get_cap();
        var request = try call.tail_request(cap.raw, MoreStuff.Methods.echo);
        return call.tail_call(&request);
    }

    pub fn hold(self: *BuiltCallImpl, call: rpc.Call(MoreStuff.Methods.hold)) rpc.Error!void {
        const cap = try (try call.params()).get_cap();
        if (self.held.is_null()) {
            self.held = cap.raw.dup();
            return;
        }
        const ms: MoreStuff.Client = .{ .raw = self.held };
        var req = try ms.echo(self.io);
        try (try req.params()).set_cap(.{ .raw = cap.raw });
        self.x = try req.send(self.io);
    }
};

/// As "a waiting call that frees a question goes first", but the waiting
/// call X is one the vat built (a server's call), so its cap table, not a
/// forwarded frame, holds the last reference to the pipeline on question
/// R2. Once R3 settles, X takes its question; dropping X's capability
/// then frees R2, which settles and sends Y, waiting behind X. X must go
/// first (E-order), and Y must go then, not only at X's `Return`.
fn test_built_call_frees_a_question(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 4;
    var impl: BuiltCallImpl = .{ .io = io };
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(MoreStuff, &impl), options);
    defer raw.deinit(io);
    defer if (impl.x) |*x| x.deinit(io);
    defer impl.held.release(io);
    const bootstrap = try raw.bootstrap_export(io);
    // Q1: the vat holds the peer's export 7.
    try raw.send_call(io, &minter, .{
        .question = 1,
        .target = bootstrap,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var held = try raw.next_return(1);
    held.deinit();
    try raw.send_finish(io, 1, false);
    _ = try raw.sync(io, 0);
    // Four echoes, each a tail call back here: questions R1 to R4.
    for (2..6) |q| {
        try raw.send_call(io, &minter, .{
            .question = @intCast(q),
            .target = bootstrap,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 5 }},
        });
        const tail = try raw.next_call();
        try send_results_sent_elsewhere(&raw, io, tail);
    }
    _ = try raw.sync(io, 0);
    // Q10: the server builds X on export 7, carrying a pipeline on echo 3
    // (R2). X waits for a question.
    try raw.send_call(io, &minter, .{
        .question = 10,
        .target = bootstrap,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .receiver_answer_field = .{ .question = 3, .field = 0 } }},
    });
    var ret10 = try raw.next_return(10);
    ret10.deinit();
    try raw.send_finish(io, 10, false);
    // Y, pipelined on echo 2 so forwarded to R1, waits behind X.
    try raw.send_call(io, &minter, .{
        .question = 11,
        .target = bootstrap,
        .promised = 2,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
    });
    // Echo 3 goes, so X's capability is all that holds R2.
    try raw.send_finish(io, 3, false);
    const before = try raw.sync(io, 0);
    // Echo 4 goes, which frees R3 and settles it: X takes its question.
    try raw.send_finish(io, 4, false);
    const after = try raw.sync(io, 0);
    // X, Y, and the Finish of R2 and of R3.
    try testing.expectEqual(4, after.frames_sent - before.frames_sent);
    try testing.expectEqual(1, try next_call_caps(&raw));
    try testing.expectEqual(0, try next_call_caps(&raw));
}

test "a built call whose capability frees a question goes first" {
    for (drivers) |driver| try test_built_call_frees_a_question(driver);
}

const BigTextFoo = struct {
    pub const partial = true;

    pub fn foo(_: *BigTextFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        const text: [2000]u8 = @splat('a');
        try (try call.results()).set_x(&text);
    }
};

/// Each `wait` gives a response its own copy of the result's reader, with
/// a whole traversal budget: reading one response does not spend another's.
fn test_response_budget(driver: Driver) !void {
    const io = testing.io;
    var impl: BigTextFoo = .{};
    var pair: Pair = undefined;
    pair.actors = .init;
    pair.connections = .init;
    var server_options = Pair.options;
    server_options.bootstrap = rpc.Server.of(TestInterface, &impl);
    try pair.server.start(io, driver, server_options, &pair.actors);
    var client_options = Pair.options;
    // Room to read the 2000-byte text (251 words) twice, not three times.
    client_options.reader.traversal_limit_words = 700;
    try pair.client.start(io, driver, client_options, &pair.actors);
    defer pair.deinit(io);
    const a, const b = try loopback(io);
    pair.server_session = try pair.server.attach(io, &pair.connections, b);
    pair.client_session = try pair.client.attach(io, &pair.connections, a);
    const cap = try pair.bootstrap(io, TestInterface);
    defer cap.raw.release(io);
    var request = try cap.foo(io);
    var promise = try request.send(io);
    defer promise.deinit(io);
    for (0..3) |_| {
        const response = try promise.wait(io);
        for (0..2) |_| try testing.expectEqual(2000, (try (try response.results()).get_x()).len);
    }
}

test "each wait's response has its own traversal budget" {
    for (drivers) |driver| try test_response_budget(driver);
}

// Each vat keys its id hash with its own secret seed, so a peer cannot
// pick question or import ids that share a slot in every vat.
test "two vats hash an id differently" {
    const io = testing.io;
    const options: rpc.Options = .{ .sessions_max = 1, .calls_max = 1, .message_bytes_max = 16 * 1024, .caps_max = 4 };
    var a: rpc.Vat = undefined;
    try a.init(testing.allocator, io, options);
    defer a.deinit();
    var b: rpc.Vat = undefined;
    try b.init(testing.allocator, io, options);
    defer b.deinit();
    var same: u32 = 0;
    for (0..64) |id| {
        if (a.ids.hash(@intCast(id)) == b.ids.hash(@intCast(id))) same += 1;
    }
    try testing.expect(same < 4);
}

/// The std.Io reader holds back while a call of the peer is parked, and a
/// task watches the connection meanwhile. Canceling the connection while
/// it waits ends that task too, before the stream closes.
fn test_cancel_held_read(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 1;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var held = try r.raw.next_return(1);
    held.deinit();
    try r.raw.send_finish(io, 1, false);
    // Q2 calls export 7, which never answers: the vat's one answer.
    try r.call(io, .{
        .question = 2,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.call_held.id,
    });
    _ = try r.raw.next_call();
    // Q3 parks, and the reader holds back.
    try r.call(io, .{
        .question = 3,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_null.id,
    });
    const u = try r.raw.sync(io, 1);
    try testing.expectEqual(1, u.parked);
    // Let the reader reach its held wait.
    try io.sleep(.fromMilliseconds(20), .awake);
    r.raw.connections.cancel(io);
    try r.impl.tasks.await(io);
    while ((try r.raw.node.vat.sync(io)).sessions > 0) try io.sleep(.fromMilliseconds(1), .awake);
}

test "canceling a connection whose read is held ends its watch" {
    for (0..20) |_| try test_cancel_held_read(.io);
}

/// io_uring: while a call of the peer is parked, frames read with it stay
/// in the driver's buffer: they do not each take a slot.
fn test_parked_tail(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 1;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var held = try r.raw.next_return(1);
    held.deinit();
    try r.raw.send_finish(io, 1, false);
    // Q2 calls export 7, which never answers: the vat's one answer.
    try r.call(io, .{
        .question = 2,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.call_held.id,
    });
    _ = try r.raw.next_call();
    _ = try r.raw.sync(io, 1);
    // Twenty calls in one write: the first parks, the rest wait unread.
    cork(r.raw.stream, true);
    for (3..23) |q| try r.call(io, .{
        .question = @intCast(q),
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_null.id,
    });
    cork(r.raw.stream, false);
    const vat = &r.raw.node.vat;
    var u = try vat.sync(io);
    for (0..2000) |_| {
        if (u.parked > 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
        u = try vat.sync(io);
    }
    try io.sleep(.fromMilliseconds(20), .awake);
    u = try vat.sync(io);
    try testing.expect(u.parked <= 2);
    // The peer goes: the held call fails, and everything is freed.
    try expect_freed_on_disconnect(io, &r);
}

test "frames behind a parked call stay unread" {
    for (drivers) |driver| try test_parked_tail(driver);
}

test "send takes its request, so a deinit after it does nothing" {
    for (drivers) |driver| {
        const io = testing.io;
        var count: Counter = .init(0);
        var impl: TestInterfaceImpl = .{ .call_count = &count };
        var pair: Pair = undefined;
        try pair.init(io, driver, rpc.Server.of(TestInterface, &impl));
        defer pair.deinit(io);
        const client = try pair.bootstrap(io, TestInterface);
        defer client.raw.release(io);
        var request = try client.foo(io);
        defer request.deinit(io);
        const params = try request.params();
        params.set_i(123);
        params.set_j(true);
        var promise = try request.send(io);
        defer promise.deinit(io);
        // The request is spent: dropping it again must not free the slot
        // its call now holds.
        request.deinit(io);
        _ = try promise.wait(io);
        var unsent = try client.foo(io);
        unsent.deinit(io);
        unsent.deinit(io);
    }
}

/// A request whose `send` fails stays the caller's: the usual `errdefer
/// request.deinit` frees its slot, once.
fn send_or_deinit(io: Io, client: TestInterface.Client) !void {
    var request = try client.foo(io);
    errdefer request.deinit(io);
    var promise = try request.send(io);
    promise.deinit(io);
}

test "a request whose send fails is freed once by its caller" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: DeferFoo = .{};
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    // Deferred calls take every promise: the next send waits for one.
    var promises: [64]rpc.Promise(TestInterface.Methods.foo) = undefined;
    const n = node.vat.promises.len;
    for (promises[0..n]) |*p| p.* = try send_now(try client.foo(io), io);
    while ((try node.vat.sync(io)).deferred < n) try io.sleep(.fromMilliseconds(1), .awake);
    var sender = try io.concurrent(send_or_deinit, .{ io, client });
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expectError(error.Canceled, sender.cancel(io));
    try testing.expectEqual(n, (try node.vat.sync(io)).slots);
    _ = try impl.finish_all(io);
    for (promises[0..n]) |*p| {
        _ = try p.wait(io);
        p.deinit(io);
    }
}

/// Each `foo` sends calls to `target` from inside the method, without
/// waiting, until a send fails.
const SendingFoo = struct {
    io: Io,
    target: TestInterface.Client,
    sent: [128]rpc.Promise(TestInterface.Methods.foo) = undefined,
    count: u32 = 0,
    failure: ?anyerror = null,

    pub const partial = true;

    pub fn foo(self: *SendingFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        while (self.count < self.sent.len) {
            var request = self.target.foo(self.io) catch |err| {
                self.failure = err;
                break;
            };
            self.sent[self.count] = request.send(self.io) catch |err| {
                request.deinit(self.io);
                self.failure = err;
                break;
            };
            self.count += 1;
        }
        try (try call.results()).set_x("sent");
    }
};

// A method runs on the vat's actor, which frees slots and promises: a send
// from inside it fails as overloaded once none is free, where waiting for
// one would wait for the actor itself.
test "a send inside a server method fails once the vat runs out" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var held: DeferFoo = .{};
    const target: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &held)) };
    defer target.raw.release(io);
    var impl: SendingFoo = .{ .io = io, .target = target };
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    try wait_bounded(io, &promise);
    try testing.expectEqual(error.Overloaded, impl.failure.?);
    _ = try held.finish_all(io);
    for (impl.sent[0..impl.count]) |*p| p.deinit(io);
}

/// Each `foo` starts requests to `target` from inside the method, and
/// sends none, until starting one fails: they hold slots, not promises.
const RequestingFoo = struct {
    io: Io,
    target: TestInterface.Client,
    failure: ?anyerror = null,
    count: u32 = 0,

    pub const partial = true;

    pub fn foo(self: *RequestingFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        var requests: [512]rpc.Request(TestInterface.Methods.foo) = undefined;
        while (self.count < requests.len) {
            requests[self.count] = self.target.foo(self.io) catch |err| {
                self.failure = err;
                break;
            };
            self.count += 1;
        }
        for (requests[0..self.count]) |*r| r.deinit(self.io);
        try (try call.results()).set_x("started");
    }
};

// As "a send inside a server method fails once the vat runs out", for the
// slots a request takes before it is sent.
test "a request started inside a server method fails once the slots run out" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var target_impl: DeferFoo = .{};
    const target: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &target_impl)) };
    defer target.raw.release(io);
    var impl: RequestingFoo = .{ .io = io, .target = target };
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    try wait_bounded(io, &promise);
    try testing.expectEqual(error.Overloaded, impl.failure.?);
}

fn start_foo(io: Io, client: TestInterface.Client) !void {
    var request = try client.foo(io);
    request.deinit(io);
}

// Outside a server method, a request waits for a slot to be free, where
// one started inside a method fails at once: only the actor frees slots,
// and a task may wait for it.
test "a request started outside a server method waits for a slot" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    const vat = &node.vat;
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    // The actor spills the slots it holds at the end of each batch.
    for (0..2) |_| {
        _ = try vat.sync(io);
        while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    }
    var started = try io.concurrent(start_foo, .{ io, client });
    try io.sleep(.fromMilliseconds(20), .awake);
    for (taken.items) |s| vat.slots_free.put(io, s);
    try started.await(io);
}

// Each session's tables are sized from its own bounds: at the platform's
// settings, a session takes under 0.5 MiB of tables, about the same with
// 64 sessions as with 1,024.
test "a session's tables do not grow with the vat's sessions" {
    var per_session: [2]usize = undefined;
    for ([_]u16{ 64, 1024 }, &per_session) |sessions, *cost| {
        var vat: rpc.Vat = undefined;
        try vat.init(std.heap.page_allocator, testing.io, .{
            .sessions_max = sessions,
            .calls_max = 32,
            .message_bytes_max = 1024 * 1024,
            .slots_max = @as(u32, sessions) + 2 * 32,
        });
        defer vat.deinit();
        cost.* = vat.table_bytes / sessions;
        try testing.expect(cost.* < 512 * 1024);
    }
    // Within 10% of each other.
    try testing.expect(per_session[0] * 10 < per_session[1] * 11);
    try testing.expect(per_session[1] * 10 < per_session[0] * 11);
}

/// A stream call running on a local server holds the server until it
/// ends: its params, which hold it too, go first, and every other holder
/// may have let go.
fn test_stream_call_outlives_its_capability(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var impl: TestStreamingImpl = .{};
    const cap: Streaming.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(Streaming, &impl)) };
    var p = try stream_i(io, cap, 5);
    defer p.deinit(io);
    try wait_running(io, vat, &impl);
    cap.raw.release(io);
    _ = try vat.sync(io);
    impl.fulfill(io);
    _ = try p.wait(io);
    try testing.expectEqual(5, impl.i_sum);
    try testing.expectEqual(0, (try vat.sync(io)).clients);
}

test "a stream call outlives the capability it was sent on" {
    for (drivers) |driver| try test_stream_call_outlives_its_capability(driver);
}

/// Forwards a stream call to `target` from inside its method, as a stream
/// proxy does.
const StreamForwarder = struct {
    pub const partial = true;
    io: Io,
    target: rpc.Client,
    outcome: ?anyerror = null,

    pub fn finish_stream(self: *StreamForwarder, call: rpc.Call(Streaming.Methods.finish_stream)) rpc.Error!void {
        _ = call;
        var request = try (Streaming.Client{ .raw = self.target }).do_stream_i(self.io);
        (try request.params()).set_i(1);
        request.send_stream(self.io) catch |err| {
            self.outcome = err;
            return;
        };
        self.outcome = error.Sent;
    }
};

/// Waits for `promise` to settle, at most five seconds.
fn wait_bounded(io: Io, promise: anytype) !void {
    const event = &promise.raw.vat.promises[promise.raw.handle.index].event;
    event.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } }) catch |err| switch (err) {
        error.Timeout => return error.PromiseNeverSettled,
        else => |e| return e,
    };
}

// A server method runs on the actor that moves a stream's window: a stream
// call it sends is queued without waiting for the window, where waiting
// would hang the vat.
fn test_stream_send_in_method(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var sink: TestStreamingImpl = .{};
    const target = try vat.local_client(io, rpc.Server.of(Streaming, &sink));
    defer target.release(io);
    var forwarder: StreamForwarder = .{ .io = io, .target = target };
    const front: Streaming.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(Streaming, &forwarder)) };
    defer front.raw.release(io);
    var promise = try send_now(try front.finish_stream(io), io);
    defer promise.deinit(io);
    try wait_bounded(io, &promise);
    try testing.expectEqual(error.Sent, forwarder.outcome.?);
    _ = try vat.sync(io);
    try testing.expectEqual(1, sink.i_sum);
    sink.fulfill(io);
}

test "a stream call sent from a server method does not wait for its window" {
    for (drivers) |driver| try test_stream_send_in_method(driver);
}

/// Sends calls, drops their promises, and resolves a promise from inside
/// its method once the vat's inbox is full.
const FullInboxFoo = struct {
    io: Io,
    vat: *rpc.Vat,
    target: TestInterface.Client,
    full: std.atomic.Value(bool) = .init(false),
    failure: ?anyerror = null,

    pub const partial = true;

    pub fn foo(self: *FullInboxFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        const pending = try rpc.new_promise(TestInterface.Client, self.vat);
        defer pending.client.raw.release(self.io);
        const inbox = &self.vat.inbox.type_erased;
        while (@atomicLoad(usize, &inbox.len, .acquire) < inbox.buffer.len) {
            self.io.sleep(.fromMilliseconds(1), .awake) catch {};
        }
        self.full.store(true, .release);
        for (0..2) |_| {
            var request = try self.target.foo(self.io);
            var promise = request.send(self.io) catch |err| {
                request.deinit(self.io);
                self.failure = err;
                break;
            };
            promise.deinit(self.io);
        }
        pending.resolver.resolve(self.io, self.target);
        try (try call.results()).set_x("done");
    }
};

/// Posts until `full` is set, to fill the inbox while a method runs.
fn fill_inbox(io: Io, vat: *rpc.Vat, full: *const std.atomic.Value(bool)) Io.Cancelable!void {
    while (!full.load(.acquire)) vat.post(io, .dropped) catch |err| switch (err) {
        error.Canceled => return error.Canceled,
        else => return,
    };
}

// The actor alone empties its inbox: what a method posts while the inbox
// is full waits on the actor, in order, instead of waiting for room.
test "a server method posts while the inbox is full" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var held: DeferFoo = .{};
    const target: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &held)) };
    defer target.raw.release(io);
    var impl: FullInboxFoo = .{ .io = io, .vat = &node.vat, .target = target };
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    var filler = try io.concurrent(fill_inbox, .{ io, &node.vat, &impl.full });
    defer filler.cancel(io) catch {};
    try wait_bounded(io, &promise);
    try testing.expectEqual(null, impl.failure);
    _ = try node.vat.sync(io);
    try testing.expectEqual(2, held.count);
    _ = try held.finish_all(io);
}

/// Fails method 0, and returns from any other.
const FailZero = struct {
    fn server(self: *FailZero) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(_: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        if (ctx.method_id == 0) return error.Failed;
    }
};

/// A `-> stream` method that ends with a tail call to `remote`'s method 0.
const StreamTailRemote = struct {
    remote: rpc.Client,

    fn server(self: *StreamTailRemote) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *StreamTailRemote = @ptrCast(@alignCast(ptr));
        ctx.stream = true;
        ctx.tail_call(try ctx.tail_request(self.remote, 1, 0));
    }
};

// Gemini M4: a local stream server keeps its first failed call to fail
// later ones. That call ended with a tail call to a peer, whose question
// it held unfinished: at calls_max 1 every later call to the peer waited.
// The server now keeps only the failure, as a window does since bce7f3b.
test "a failed stream server's tail call to a peer finishes its question" {
    for (drivers) |driver| try test_stream_server_tail_finishes(driver);
}

fn test_stream_server_tail_finishes(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 1;
    var remote_impl: FailZero = .{};
    var remote_options = options;
    remote_options.bootstrap = remote_impl.server();
    var actors: Io.Group = .init;
    var remote: Node = undefined;
    try remote.start(io, driver, remote_options, &actors);
    defer remote.deinit();
    var local: Node = undefined;
    try local.start(io, driver, options, &actors);
    defer local.deinit();
    var connections: Io.Group = .init;
    defer {
        local.stop(io);
        remote.stop(io);
        connections.cancel(io);
        actors.cancel(io);
    }
    const a, const b = try loopback(io);
    _ = try remote.attach(io, &connections, a);
    const session = try local.attach(io, &connections, b);
    const vat = &local.vat;
    const boot = try vat.bootstrap(io, session);
    defer boot.release(io);
    var proxy: StreamTailRemote = .{ .remote = boot };
    const cap = try vat.local_client(io, proxy.server());
    defer cap.release(io);
    {
        var failed: struct { raw: rpc.Vat.RawPromise } = .{
            .raw = try (try vat.request_start(io, cap, 1, 0)).send(io),
        };
        defer failed.raw.deinit(io);
        try wait_bounded(io, &failed);
        try testing.expectError(error.Failed, failed.raw.wait(io));
    }
    var next: struct { raw: rpc.Vat.RawPromise } = .{
        .raw = try (try vat.request_start(io, boot, 1, 1)).send(io),
    };
    defer next.raw.deinit(io);
    try wait_bounded(io, &next);
    _ = try next.raw.wait(io);
}

/// Ends its call with a tail call to a pipeline on its own result, made
/// in the method.
const OwnPipelineTail = struct {
    vat: *rpc.Vat,
    pipe: rpc.Client = .{},

    fn server(self: *OwnPipelineTail) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *OwnPipelineTail = @ptrCast(@alignCast(ptr));
        self.pipe = try self.vat.pipeline_client(self.vat.io, ctx.promise, .{});
        ctx.tail_call(try ctx.tail_request(self.pipe, 1, 0));
    }
};

// Gemini M3: a pipeline client a method makes is linked by a command the
// actor applies after the method's tail call goes out. The tail call to it
// queued on the method's own promise and never settled. It now links
// first, and fails as a call that waits for its own result.
test "a tail call to a pipeline the method made on its own result fails" {
    for (drivers) |driver| try test_tail_to_own_pipeline_made_in_method(driver);
}

fn test_tail_to_own_pipeline_made_in_method(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: OwnPipelineTail = .{ .vat = &node.vat };
    const cap = try node.vat.local_client(io, impl.server());
    defer cap.release(io);
    var promise: struct { raw: rpc.Vat.RawPromise } = .{
        .raw = try (try node.vat.request_start(io, cap, 1, 0)).send(io),
    };
    defer promise.raw.deinit(io);
    defer impl.pipe.release(io);
    try wait_bounded(io, &promise);
    try testing.expectError(error.Failed, promise.raw.wait(io));
}

/// A `-> stream` method that ends its first call with a tail call to
/// `backend`, and returns at once from later ones.
const StreamTailProxy = struct {
    backend: rpc.Client,
    calls: u32 = 0,

    fn server(self: *StreamTailProxy) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *StreamTailProxy = @ptrCast(@alignCast(ptr));
        ctx.stream = true;
        self.calls += 1;
        if (self.calls > 1) return;
        ctx.tail_call(try ctx.tail_request(self.backend, 1, 0));
    }
};

/// Defers every call it gets.
const DeferAll = struct {
    held: [4]rpc.Vat.RawDeferred = undefined,
    count: u32 = 0,

    fn server(self: *DeferAll) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *DeferAll = @ptrCast(@alignCast(ptr));
        self.held[self.count] = ctx.defer_return();
        self.count += 1;
    }
};

// Gemini H6: a stream call that ended with a tail call, and whose caller
// let go before the tail call returned, left its server busy for good:
// every later call to it waited forever. Its server now takes the next
// call once the stream call is freed.
test "a stream call dropped during its tail call frees its server" {
    for (drivers) |driver| try test_stream_tail_dropped(driver);
}

fn test_stream_tail_dropped(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    var backend: DeferAll = .{};
    const backend_cap = try vat.local_client(io, backend.server());
    defer backend_cap.release(io);
    var proxy: StreamTailProxy = .{ .backend = backend_cap };
    const proxy_cap = try vat.local_client(io, proxy.server());
    defer proxy_cap.release(io);
    var first = try (try vat.request_start(io, proxy_cap, 1, 0)).send(io);
    _ = try vat.sync(io);
    try testing.expectEqual(1, backend.count);
    first.deinit(io);
    _ = try vat.sync(io);
    var second = try (try vat.request_start(io, proxy_cap, 1, 0)).send(io);
    defer second.deinit(io);
    _ = try vat.sync(io);
    try testing.expectEqual(2, proxy.calls);
    for (backend.held[0..backend.count]) |*d| d.finish(io, null);
}

// A call queued behind a stream call that is dropped during its tail call
// ran its server method inside the free of the stream call's promise. It
// now runs once the command is handled.
test "a call queued behind a dropped stream call runs after the free" {
    for (drivers) |driver| try test_stream_tail_dropped_queued(driver);
}

fn test_stream_tail_dropped_queued(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    const base = (try vat.sync(io)).clients;
    var backend: DeferAll = .{};
    const backend_cap = try vat.local_client(io, backend.server());
    var proxy: StreamTailProxy = .{ .backend = backend_cap };
    const proxy_cap = try vat.local_client(io, proxy.server());
    var first = try (try vat.request_start(io, proxy_cap, 1, 0)).send(io);
    var second = try (try vat.request_start(io, proxy_cap, 1, 0)).send(io);
    _ = try vat.sync(io);
    try testing.expectEqual(1, backend.count);
    try testing.expectEqual(1, proxy.calls);
    first.deinit(io);
    _ = try vat.sync(io);
    try testing.expectEqual(2, proxy.calls);
    second.deinit(io);
    for (backend.held[0..backend.count]) |*d| d.finish(io, null);
    proxy_cap.release(io);
    backend_cap.release(io);
    // The redelivery held the server's node no longer than its calls.
    for (0..settle_rounds_max) |_| {
        if ((try vat.sync(io)).clients == base) return;
        try settle_pause(io);
    }
    return error.NodeLeaked;
}

// A peer's call queued behind a stream call, and canceled, fails instead
// of running once the stream call is dropped during its tail call. Only a
// peer's Finish cancels a queued call.
test "a peer's canceled call queued behind a dropped stream call does not run" {
    for (drivers) |driver| try test_stream_tail_dropped_canceled(driver);
}

fn test_stream_tail_dropped_canceled(driver: Driver) !void {
    const io = testing.io;
    var pair: Pair = undefined;
    try pair.init(io, driver, null);
    defer pair.deinit(io);
    const sv = &pair.server.vat;
    var backend: DeferAll = .{};
    const backend_cap = try sv.local_client(io, backend.server());
    defer backend_cap.release(io);
    var proxy: StreamTailProxy = .{ .backend = backend_cap };
    const proxy_cap = try sv.local_client(io, proxy.server());
    defer proxy_cap.release(io);
    sv.set_bootstrap(proxy_cap);
    // The first stream call is the server vat's own; the second a peer's.
    var first = try (try sv.request_start(io, proxy_cap, 1, 0)).send(io);
    _ = try sv.sync(io);
    const cap = try pair.client.vat.bootstrap(io, pair.client_session);
    defer cap.release(io);
    var second = try (try pair.client.vat.request_start(io, cap, 1, 0)).send(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, proxy.calls);
    second.deinit(io);
    try settle(io, &pair, 1);
    first.deinit(io);
    try settle(io, &pair, 1);
    try testing.expectEqual(1, proxy.calls);
    for (backend.held[0..backend.count]) |*d| d.finish(io, null);
    try settle(io, &pair, 0);
}

// A peer that canceled a stream call during its tail call broke the local
// server: every later call failed "canceled". C++ breaks a server only
// when the call, its tail call included, is rejected; a canceled call is
// not.
test "a stream call canceled during its tail call leaves its server working" {
    for (drivers) |driver| try test_stream_tail_canceled(driver);
}

fn test_stream_tail_canceled(driver: Driver) !void {
    const io = testing.io;
    var backend: DeferAll = .{};
    var proxy: StreamTailProxy = .{ .backend = .{} };
    var raw: Raw = undefined;
    try raw.init(io, driver, proxy.server());
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const vat = &raw.node.vat;
    const backend_cap = try vat.local_client(io, backend.server());
    defer backend_cap.release(io);
    proxy.backend = backend_cap;
    const boot = try raw.bootstrap_export(io);
    const before = try raw.sync(io, 0);
    try raw.send_call(io, &minter, .{ .question = 1, .target = boot, .interface_id = 1, .method_id = 0 });
    _ = try raw.sync(io, 1);
    try testing.expectEqual(1, backend.count);
    try raw.send_finish(io, 1, false);
    var r1 = try raw.next_return(1);
    r1.deinit();
    try raw.send_call(io, &minter, .{ .question = 2, .target = boot, .interface_id = 1, .method_id = 0 });
    var r2 = try raw.next_return(2);
    defer r2.deinit();
    const ret = try (try r2.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
    try testing.expectEqual(2, proxy.calls);
    try raw.send_finish(io, 2, false);
    for (backend.held[0..backend.count]) |*d| d.finish(io, null);
    const after = try raw.sync(io, 0);
    try testing.expectEqual(before.promises, after.promises);
}

// r9-12 F1: more stream calls queued behind a stream call freed during its
// tail call than the vat has clients reached `unreachable` in
// `servers_redeliver`, which bounded a node's turns by the clients: each
// queued call that is freed in its dispatch makes the node due again.
test "more stream calls queued behind a freed one than the vat has clients all run" {
    for (drivers) |driver| try test_stream_queue_past_clients(driver, 290);
}

/// A stream method that always ends with a tail call to `backend`.
const AlwaysTailStream = struct {
    backend: rpc.Client,
    calls: u32 = 0,

    fn server(self: *AlwaysTailStream) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *AlwaysTailStream = @ptrCast(@alignCast(ptr));
        ctx.stream = true;
        self.calls += 1;
        ctx.tail_call(try ctx.tail_request(self.backend, 1, 0));
    }
};

/// Sends `count` stream calls to `target` from inside its method.
const RawStreamBurst = struct {
    target: rpc.Client,
    count: u32,
    sent: u32 = 0,

    fn server(self: *RawStreamBurst) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *RawStreamBurst = @ptrCast(@alignCast(ptr));
        const io = testing.io;
        for (0..self.count) |_| {
            const r = try ctx.vat.request_start(io, self.target, 1, 0);
            try r.send_stream(io);
            self.sent += 1;
        }
    }
};

fn test_stream_queue_past_clients(driver: Driver, count: u32) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    const options: rpc.Options = .{
        .sessions_max = 1,
        .calls_max = 64,
        .caps_max = 8,
        .message_bytes_max = 16 * 1024,
    };
    try node.start(io, driver, options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    const never = try vat.promise_client();
    defer never.release(io);
    var proxy: AlwaysTailStream = .{ .backend = never };
    const proxy_cap = try vat.local_client(io, proxy.server());
    defer proxy_cap.release(io);
    var burst: RawStreamBurst = .{ .target = proxy_cap, .count = count };
    const burst_cap = try vat.local_client(io, burst.server());
    defer burst_cap.release(io);
    // The proxy is busy with `first`, whose caller holds it.
    var first = try (try vat.request_start(io, proxy_cap, 1, 0)).send(io);
    _ = try vat.sync(io);
    try testing.expectEqual(1, proxy.calls);
    var b = try (try vat.request_start(io, burst_cap, 1, 0)).send(io);
    _ = try b.wait(io);
    b.deinit(io);
    _ = try vat.sync(io);
    try testing.expectEqual(count, burst.sent);
    try testing.expectEqual(1, proxy.calls);
    // Freeing `first` makes the proxy due: each queued stream call frees
    // itself during dispatch and makes it due again.
    first.deinit(io);
    _ = try vat.sync(io);
    try testing.expectEqual(1 + count, proxy.calls);
}

/// Holds the two capabilities its call's params name, calls the first,
/// and defers its return.
const EmbargoCycleServer = struct {
    deferred: ?rpc.Vat.RawDeferred = null,
    a: rpc.Client = .{},
    x: rpc.Client = .{},

    fn server(self: *EmbargoCycleServer) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *EmbargoCycleServer = @ptrCast(@alignCast(ptr));
        const io = ctx.vat.io;
        const s = try (try ctx.params_content()).get_struct(null);
        self.a = (try s.get_pointer(0).get_capability()).dup();
        self.x = (try s.get_pointer(1).get_capability()).dup();
        const request = try ctx.vat.request_start(io, self.a, 1, 0);
        var promise = try request.send(io);
        promise.deinit(io);
        self.deferred = ctx.defer_return();
    }
};

// Gemini H4: a peer's promise resolves to a pipeline on a call, the call
// then queues behind that promise's embargo, and a second promise resolves
// to the same pipeline. The call waited for its own result, and the walk
// for the second link reached `unreachable`. The call now fails instead.
test "a call queued behind an embargo on its own result fails" {
    for (drivers) |driver| try test_embargo_on_own_result(driver);
}

fn test_embargo_on_own_result(driver: Driver) !void {
    const io = testing.io;
    var impl: EmbargoCycleServer = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, impl.server());
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try raw.send_bootstrap(io, 0);
    var boot = try raw.next_return(0);
    boot.deinit();
    // Promises A (1) and X (2); the server calls A, so A gets an embargo.
    try raw.send_call(io, &minter, .{
        .question = 1,
        .target = 0,
        .interface_id = 1,
        .method_id = 0,
        .promised = 0,
        .promised_field = null,
        .caps = &.{ .{ .sender_promise = 1 }, .{ .sender_promise = 2 } },
    });
    _ = try raw.sync(io, 1);
    // Call 10 waits for the deferred call 1; A resolves to its pipeline.
    try raw.send_call(io, &minter, .{
        .question = 10,
        .target = 0,
        .interface_id = 1,
        .method_id = 0,
        .promised = 1,
        .promised_field = null,
    });
    try raw.send_resolve(io, 1, .{ .receiver_answer = 10 });
    _ = try raw.sync(io, 1);
    // Call 1 returns A: call 10 goes to A, and would queue behind its embargo.
    var deferred = impl.deferred.?;
    try (try deferred.results_content(io)).set_capability(impl.a);
    deferred.finish(io, null);
    _ = try raw.sync(io, 0);
    try raw.send_resolve(io, 2, .{ .receiver_answer = 10 });
    _ = try raw.sync(io, 0);
    impl.a.release(io);
    impl.x.release(io);
    var reply = try raw.next_return(10);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
    const reason = try (try ret.get_exception()).get_reason();
    try testing.expectEqualStrings("call waits for its own result", reason);
}

/// The first call holds the three capabilities its params name, calls the
/// first, and defers its return; later calls defer theirs.
const EmbargoImportCycleServer = struct {
    calls: u32 = 0,
    first: ?rpc.Vat.RawDeferred = null,
    later: ?rpc.Vat.RawDeferred = null,
    caps: [3]rpc.Client = @splat(.{}),

    fn server(self: *EmbargoImportCycleServer) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *EmbargoImportCycleServer = @ptrCast(@alignCast(ptr));
        const io = ctx.vat.io;
        self.calls += 1;
        if (self.calls > 1) {
            self.later = ctx.defer_return();
            return;
        }
        const s = try (try ctx.params_content()).get_struct(null);
        for (&self.caps, 0..) |*c, i| {
            c.* = (try s.get_pointer(@intCast(i)).get_capability()).dup();
        }
        var promise = try (try ctx.vat.request_start(io, self.caps[0], 1, 0)).send(io);
        promise.deinit(io);
        self.first = ctx.defer_return();
    }
};

// Merge review H4b: the H4 cycle with one more hop. Call 10 queued behind
// A's embargo while A's forwards ended at X, an unresolved import; X then
// resolved to call 10's pipeline, which closed the cycle, and the next
// link's walk reached `unreachable`. X now breaks instead.
test "an import resolving into a call queued behind an embargo breaks" {
    for (drivers) |driver| try test_embargo_import_cycle(driver);
}

fn test_embargo_import_cycle(driver: Driver) !void {
    const io = testing.io;
    var impl: EmbargoImportCycleServer = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, impl.server());
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try raw.send_bootstrap(io, 0);
    var boot = try raw.next_return(0);
    boot.deinit();
    // Promises A (1), X (2) and M (3); the server calls A.
    try raw.send_call(io, &minter, .{
        .question = 1,
        .target = 0,
        .interface_id = 1,
        .method_id = 0,
        .caps = &.{ .{ .sender_promise = 1 }, .{ .sender_promise = 2 }, .{ .sender_promise = 3 } },
    });
    try raw.send_call(io, &minter, .{
        .question = 11,
        .target = 0,
        .interface_id = 1,
        .method_id = 0,
    });
    _ = try raw.sync(io, 2);
    // A resolves to answer 11's pipeline; call 10 waits for answer 1.
    try raw.send_resolve(io, 1, .{ .receiver_answer = 11 });
    try raw.send_call(io, &minter, .{
        .question = 10,
        .target = 0,
        .interface_id = 1,
        .method_id = 0,
        .promised = 1,
        .promised_field = null,
    });
    _ = try raw.sync(io, 2);
    // Answer 11 returns X: A forwards to X, an unresolved import.
    var later = impl.later.?;
    try (try later.results_content(io)).set_capability(impl.caps[1]);
    later.finish(io, null);
    _ = try raw.sync(io, 1);
    // Answer 1 returns A: call 10 queues behind A's embargo.
    var first = impl.first.?;
    try (try first.results_content(io)).set_capability(impl.caps[0]);
    first.finish(io, null);
    _ = try raw.sync(io, 0);
    try raw.send_resolve(io, 2, .{ .receiver_answer = 10 });
    _ = try raw.sync(io, 0);
    try raw.send_resolve(io, 3, .{ .receiver_answer = 10 });
    _ = try raw.sync(io, 0);
    // A's embargo lifts: call 10 goes on to X.
    var embargo = try raw.next_kind(.disembargo);
    const d = try (try embargo.get_root(rpc.wire.Message)).get_disembargo();
    const id = d.get_context().get_sender_loopback();
    embargo.deinit();
    try raw.send_disembargo(io, .{ .receiver_loopback = .{ .target = 1, .id = id } });
    for (impl.caps) |c| c.release(io);
    var reply = try raw.next_return(10);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
    const reason = try (try ret.get_exception()).get_reason();
    try testing.expectEqualStrings("capability resolves to itself", reason);
}

/// Sends `echo` as `question`, on answer `promised`'s first field or on the
/// bootstrap, passing promise `cap` if given.
fn echo_call(io: Io, r: *RawMoreStuff, question: u32, promised: ?u32, cap: ?u32) !void {
    try r.call(io, .{
        .question = question,
        .target = 0,
        .promised = promised,
        .promised_field = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = if (cap) |c| &.{.{ .sender_promise = c }} else &.{},
    });
}

/// Reads up to the vat's `Disembargo` for import `target` and returns its id.
fn disembargo_for(r: *RawMoreStuff, target: u32) !u32 {
    while (true) {
        var m = (try r.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .disembargo) continue;
        const d = try root.get_disembargo();
        const t_ = try d.get_target();
        if (t_.which() != .imported_cap or t_.get_imported_cap() != target) continue;
        return d.get_context().get_sender_loopback();
    }
}

// Round 5 r5-11 F1: `deliver` looked for a call's own result only in its
// promise's list, which is empty while nothing is pipelined on it yet. A
// call whose wait came back to it through an embargo that forwards to a
// pipeline on it then queued, and the next `Resolve` walking that wait
// reached `unreachable`. The call now fails.
test "a call whose wait leads back to it through an embargo fails" {
    for (drivers) |driver| try test_embargo_wait_cycle(driver);
}

fn test_embargo_wait_cycle(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    // The vat echoes promises E4 (4), E2 (2) and E (40) back.
    try echo_call(io, &r, 2, null, 4);
    try echo_call(io, &r, 4, null, 2);
    try echo_call(io, &r, 6, null, 40);
    _ = try r.raw.sync(io, 0);
    try r.raw.send_resolve(io, 4, .{ .receiver_hosted = r.bootstrap });
    _ = try r.raw.sync(io, 0);
    const d4 = try disembargo_for(&r, 4);
    // Z (7) echoes E, behind E4's embargo; X (8) waits on Z's pipeline.
    try echo_call(io, &r, 7, 2, 40);
    try echo_call(io, &r, 8, 7, null);
    _ = try r.raw.sync(io, 0);
    try r.raw.send_resolve(io, 2, .{ .receiver_answer = 8 });
    _ = try r.raw.sync(io, 0);
    const d2 = try disembargo_for(&r, 2);
    // c (9), behind E2's embargo, passes promise G (50); E resolves to
    // c's pipeline.
    try echo_call(io, &r, 9, 4, 50);
    _ = try r.raw.sync(io, 0);
    try r.raw.send_resolve(io, 40, .{ .receiver_answer = 9 });
    _ = try r.raw.sync(io, 0);
    // Z returns E, so X waits behind E; then c moves onto X's pipeline.
    try r.raw.send_disembargo(io, .{ .receiver_loopback = .{ .target = r.bootstrap, .id = d4 } });
    _ = try r.raw.sync(io, 0);
    try r.raw.send_disembargo(io, .{ .receiver_loopback = .{ .target = r.bootstrap, .id = d2 } });
    _ = try r.raw.sync(io, 0);
    // A link that walks X's wait.
    try r.raw.send_resolve(io, 50, .{ .receiver_answer = 8 });
    _ = try r.raw.sync(io, 0);
    var reply = try r.raw.next_return(9);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
    const reason = try (try ret.get_exception()).get_reason();
    try testing.expectEqualStrings("call waits for its own result", reason);
    try expect_freed_on_disconnect(io, &r);
}

/// Calls `target` once, waits until the inbox is full, and calls it again.
const OrderedFullInboxFoo = struct {
    io: Io,
    vat: *rpc.Vat,
    target: t.TestCallOrder.Client,
    full: std.atomic.Value(bool) = .init(false),
    first: ?CallSequence = null,
    second: ?CallSequence = null,

    pub const partial = true;

    pub fn foo(self: *OrderedFullInboxFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.first = call_sequence(self.io, self.target, 0) catch return error.Failed;
        const inbox = &self.vat.inbox.type_erased;
        while (@atomicLoad(usize, &inbox.len, .acquire) < inbox.buffer.len) {
            self.io.sleep(.fromMilliseconds(1), .awake) catch {};
        }
        self.full.store(true, .release);
        self.second = call_sequence(self.io, self.target, 1) catch return error.Failed;
        try (try call.results()).set_x("done");
    }
};

// Review O1: calls a method sends reach their target in the order it sent
// them, though the inbox filled between them. The first went to the inbox
// and the second to `later`, which the actor applied first.
test "a server method's calls keep their order across a full inbox" {
    for (drivers) |driver| try test_method_calls_keep_their_order(driver);
}

fn test_method_calls_keep_their_order(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, .{ .sessions_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var order: TestCallOrderImpl = .{};
    const target: t.TestCallOrder.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(t.TestCallOrder, &order)) };
    defer target.raw.release(io);
    var impl: OrderedFullInboxFoo = .{ .io = io, .vat = &node.vat, .target = target };
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    var filler = try io.concurrent(fill_inbox, .{ io, &node.vat, &impl.full });
    defer filler.cancel(io) catch {};
    try wait_bounded(io, &promise);
    try testing.expectEqual(0, try sequence_of(io, &impl.first.?));
    try testing.expectEqual(1, try sequence_of(io, &impl.second.?));
}

/// Calls itself again from each call, while `again` is set.
const SelfCaller = struct {
    io: Io,
    me: TestInterface.Client = .{ .raw = .{} },
    again: std.atomic.Value(bool) = .init(true),

    pub const partial = true;

    pub fn foo(self: *SelfCaller, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        if (!self.again.load(.monotonic)) return;
        var request = try self.me.foo(self.io);
        var promise = request.send(self.io) catch |err| {
            request.deinit(self.io);
            return err;
        };
        promise.deinit(self.io);
    }
};

// Merge review L1: the actor applied what methods posted until none was
// left, so a method that called itself again kept it from the inbox for
// good, and no other task's call ran. What a method posts now waits until
// the inbox has had a turn.
test "a method that calls itself again leaves the inbox a turn" {
    for (drivers) |driver| try test_self_caller(driver);
}

fn test_self_caller(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: SelfCaller = .{ .io = io };
    impl.me = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer impl.me.raw.release(io);
    var first = try send_now(try impl.me.foo(io), io);
    first.deinit(io);
    var second = try send_now(try impl.me.foo(io), io);
    defer second.deinit(io);
    const outcome = wait_bounded(io, &second);
    // Ends the loop either way, so the vat can stop.
    impl.again.store(false, .monotonic);
    try outcome;
}

/// Resolves one promise more times than `later` holds, then answers.
const ResolveAgain = struct {
    io: Io,
    vat: *rpc.Vat,
    target: TestInterface.Client,

    pub const partial = true;

    pub fn foo(self: *ResolveAgain, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        const p = try rpc.new_promise(TestInterface.Client, self.vat);
        defer p.client.raw.release(self.io);
        for (0..self.vat.later.len + 1) |_| p.resolver.resolve(self.io, self.target);
        try (try call.results()).set_x("done");
    }
};

// Round 5 R5T-1: a `Resolver` used again does nothing, but from a server
// method each use took a place in `later`, whose bound counts one per
// promise: the assertion that guards it failed, and without it the ring
// overwrote commands. A use after the first now posts nothing.
test "a server method may use a resolver again" {
    for (drivers) |driver| try test_resolve_again(driver);
}

fn test_resolve_again(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var target_impl: SelfCaller = .{ .io = io, .again = .init(false) };
    const target = try rpc.local(TestInterface, &node.vat, io, &target_impl);
    defer target.raw.release(io);
    var impl: ResolveAgain = .{ .io = io, .vat = &node.vat, .target = target };
    const client = try rpc.local(TestInterface, &node.vat, io, &impl);
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    const response = try promise.wait(io);
    try testing.expectEqualStrings("done", try (try response.results()).get_x());
}

/// Waits for `go`, then ends `held`'s second deferred call from the actor.
const FinishInMethod = struct {
    held: *DeferFoo,
    entered: std.atomic.Value(bool) = .init(false),
    go: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn foo(self: *FinishInMethod, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.entered.store(true, .release);
        while (!self.go.load(.acquire)) testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
        try (try self.held.held[1].results(testing.io)).set_x("from method");
        self.held.held[1].finish(testing.io);
        try (try call.results()).set_x("x");
    }
};

fn finish_first(held: *DeferFoo, done: *std.atomic.Value(bool)) void {
    (held.held[0].results(testing.io) catch unreachable).set_x("from task") catch unreachable;
    held.held[0].finish(testing.io);
    done.store(true, .release);
}

// Round 5 r5-07-1: a task ended a deferred call holding `deferred_lock`
// while it waited for room in a full inbox, and a server method ending
// another deferred call then waited for the lock on the actor, which alone
// makes room: the vat hung. Nothing waits for the inbox under the lock now.
test "a task ending a deferred call into a full inbox lets a method end another" {
    for (drivers) |driver| try test_deferred_end_full_inbox(driver);
}

fn test_deferred_end_full_inbox(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var held: DeferFoo = .{};
    const target = try rpc.local(TestInterface, &node.vat, io, &held);
    defer target.raw.release(io);
    var ender: FinishInMethod = .{ .held = &held };
    const ender_cap = try rpc.local(TestInterface, &node.vat, io, &ender);
    defer ender_cap.raw.release(io);
    var first = try send_now(try target.foo(io), io);
    defer first.deinit(io);
    var second = try send_now(try target.foo(io), io);
    defer second.deinit(io);
    _ = try node.vat.sync(io);
    try testing.expectEqual(2, held.count);
    var third = try send_now(try ender_cap.foo(io), io);
    defer third.deinit(io);
    while (!ender.entered.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    // The inbox fills while the actor runs the method.
    while ((node.vat.inbox.putUncancelable(io, &.{.dropped}, 0) catch 0) == 1) {}
    var done: std.atomic.Value(bool) = .init(false);
    const task = try std.Thread.spawn(.{}, finish_first, .{ &held, &done });
    defer task.join();
    try io.sleep(.fromMilliseconds(100), .awake);
    ender.go.store(true, .release);
    for (0..500) |_| {
        if (done.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(10), .awake);
    } else std.debug.panic("vat deadlocked on deferred_lock", .{});
    try wait_bounded(io, &first);
    try wait_bounded(io, &second);
    try wait_bounded(io, &third);
}

/// The first call defers, keeps its handle, and fails anyway; later calls
/// defer into `held`.
const DeferKeepThenFail = struct {
    stale: ?rpc.Deferred(TestInterface.Methods.foo) = null,
    held: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *DeferKeepThenFail, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if (self.stale == null) {
            self.stale = call.defer_return();
            return error.Failed;
        }
        self.held = call.defer_return();
    }
};

// Round 5 r5-09 F1: a method that deferred its call and then failed left
// its handle stale. Once a later call took the promise entry, finishing the
// stale handle answered that call with the wrong results, and each stale
// end leaked its results slot. A handle now ends only its own call.
test "a deferred handle of a failed method ends no later call" {
    for (drivers) |driver| try test_stale_deferred(driver);
}

fn test_stale_deferred(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: DeferKeepThenFail = .{};
    const client = try rpc.local(TestInterface, &node.vat, io, &impl);
    defer client.raw.release(io);
    var failed = try send_now(try client.foo(io), io);
    const stale_index = failed.raw.handle.index;
    try testing.expectError(error.Failed, failed.wait(io));
    failed.deinit(io);
    const before = try node.vat.sync(io);
    // Calls until one takes the failed call's promise entry.
    var reused = for (0..2 * node.vat.promises.len) |_| {
        var p = try send_now(try client.foo(io), io);
        _ = try node.vat.sync(io);
        if (p.raw.handle.index == stale_index) break p;
        var d = impl.held.?;
        try (try d.results(io)).set_x("other");
        d.finish(io);
        _ = try p.wait(io);
        p.deinit(io);
    } else return error.EntryNotReused;
    defer reused.deinit(io);
    var stale = impl.stale.?;
    try (try stale.results(io)).set_x("stale");
    stale.finish(io);
    var own = impl.held.?;
    try (try own.results(io)).set_x("own");
    own.finish(io);
    const response = try reused.wait(io);
    try testing.expectEqualStrings("own", try (try response.results()).get_x());
    // The stale results went back too, and the params the stale handle held
    // until its end, for the response's.
    _ = try node.vat.sync(io);
    const after = try node.vat.sync(io);
    try testing.expectEqual(before.slots, after.slots);
}

/// Echoes its capability, sets it as its pipeline at once, and defers.
const EchoPipelineHold = struct {
    deferred: ?rpc.Deferred(Echo) = null,

    const Echo = t.TestMoreStuff.Methods.echo;
    pub const partial = true;

    pub fn echo(self: *EchoPipelineHold, call: rpc.Call(Echo)) rpc.Error!void {
        const cap = try (try call.params()).get_cap();
        try (try call.pipeline()).set_cap(cap);
        call.set_pipeline();
        try (try call.results()).set_cap(cap);
        self.deferred = call.defer_return();
    }
};

/// Holds the actor of its vat for 200 ms.
const Sleeper = struct {
    io: Io,

    pub const partial = true;

    pub fn foo(self: *Sleeper, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        self.io.sleep(.fromMilliseconds(200), .awake) catch {};
    }
};

// Round 5 r5-13 F1: a pipeline client that had made calls was released,
// and the `Return` resolving it to a local capability was applied before
// the actor drained the drop. Its embargo then took a reference to a node
// with none left, and the actor panicked. It revives the node instead.
test "a released pipeline client resolving before its drop is drained" {
    for (drivers) |driver| try test_released_pipeline_resolves(driver);
}

fn test_released_pipeline_resolves(driver: Driver) !void {
    const io = testing.io;
    var impl: EchoPipelineHold = .{};
    var pair: Pair = undefined;
    try pair.init(io, driver, rpc.Server.of(t.TestMoreStuff, &impl));
    defer pair.deinit(io);
    const vat = &pair.client.vat;
    const client: t.TestMoreStuff.Client = .{ .raw = try vat.bootstrap(io, pair.client_session) };
    defer client.raw.release(io);
    var order: TestCallOrderImpl = .{};
    const cap = try vat.local_client(io, rpc.Server.of(t.TestCallOrder, &order));
    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipe = try echo.pipeline().get_cap(io);
    // The call goes to the server and back along its pipeline, so it
    // returns before the echo does.
    var first = try call_sequence(io, pipe, 0);
    try testing.expectEqual(0, try sequence_of(io, &first));
    try settle(io, &pair, 1);
    // A first call holds the actor and a second waits behind it, then the
    // echo's `Return`: the client is released while the second runs, so
    // the `Return` comes in the same batch, before the drop is drained.
    var sleeper: Sleeper = .{ .io = io };
    const slow = try rpc.local(TestInterface, vat, io, &sleeper);
    defer slow.raw.release(io);
    var a0 = try send_now(try slow.foo(io), io);
    defer a0.deinit(io);
    try io.sleep(.fromMilliseconds(50), .awake);
    var a1 = try send_now(try slow.foo(io), io);
    defer a1.deinit(io);
    var deferred = impl.deferred.?;
    deferred.finish(io);
    try io.sleep(.fromMilliseconds(250), .awake);
    pipe.raw.release(io);
    _ = try a0.wait(io);
    _ = try a1.wait(io);
    _ = try echo.wait(io);
    try settle(io, &pair, 0);
}

/// Sends `count` large messages the vat echoes as `Unimplemented`, never
/// reading them, then a frame the vat refuses: the vat aborts the session
/// while its writer is blocked on this peer, which stays connected.
fn flood_then_refused(io: Io, raw: *Raw, count: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const root = try msg.init_root(rpc.wire.Message);
    @memset(try root.get_obsolete_save().init_data(60 * 1024), 0x5a);
    for (0..count) |_| try raw.send_message(io, &msg);
    // 1000 segments: refused before its table is read.
    var bad: [8]u8 = undefined;
    std.mem.writeInt(u32, bad[0..4], 999, .little);
    std.mem.writeInt(u32, bad[4..8], 1, .little);
    try raw.send(io, &bad);
}

/// Whether `done` is set within 5 s.
fn within_5s(io: Io, done: *const std.atomic.Value(bool)) !bool {
    for (0..500) |_| {
        if (done.load(.acquire)) return true;
        try io.sleep(.fromMilliseconds(10), .awake);
    }
    return false;
}

// Round 5 r5-12 F1: `shutdown` hung up only open sessions' streams. A
// session the vat had aborted while its std.Io writer was blocked on a peer
// that does not read kept that writer, so the connection never ended and a
// shutdown that awaits connections hung until the peer hung up.
test "shutdown ends a connection whose session ended with its writer blocked" {
    for (drivers) |driver| try test_shutdown_after_abort(driver);
}

fn test_shutdown_after_abort(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    // Small buffers on both ends, so the vat's writes block soon: a new
    // connection, as the vat's end must have its own set before `attach`.
    // The peer's still holds a loopback segment: below one, Linux drops the
    // vat's segments, window updates too, and the peer's sends stall in
    // TCP's backoff for longer than the test waits.
    const small: c_int = 4096;
    const segment: c_int = 64 * 1024;
    const a, const b = try loopback(io);
    const level = std.posix.SOL.SOCKET;
    try std.posix.setsockopt(a.socket.handle, level, std.posix.SO.RCVBUF, std.mem.asBytes(&segment));
    try std.posix.setsockopt(b.socket.handle, level, std.posix.SO.SNDBUF, std.mem.asBytes(&small));
    raw.stream.close(io);
    raw.stream = a;
    raw.reader = a.reader(io, &raw.read_buffer);
    raw.session = try raw.node.attach(io, &raw.connections, b);
    const vat = &raw.node.vat;
    // Under the replies past which the vat would hold its reader, which
    // would never read the refused frame.
    try flood_then_refused(io, &raw, 40);
    // Until the vat aborted the session itself: `attach` returns before the
    // actor opens it, so a session not yet open reads as ended too.
    const state = &vat.sessions[raw.session].state;
    for (0..5000) |_| {
        if (@atomicLoad(@TypeOf(state.*), state, .acquire) == .closed) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.SessionNeverAborted;
    var done: std.atomic.Value(bool) = .init(false);
    const group = switch (driver) {
        .io, .websocket, .tls, .wss => group: {
            rpc.IoDriver.shutdown(vat, io);
            break :group &raw.connections;
        },
        .uring, .uring_websocket, .uring_tls, .uring_wss => group: {
            raw.node.stop(io);
            break :group &raw.actors;
        },
    };
    var waiter = try io.concurrent(await_group, .{ io, group, &done });
    const ended = try within_5s(io, &done);
    // Either way the peer hangs up, so the group ends.
    raw.stream.close(io);
    try waiter.await(io);
    const spare, const other = try loopback(io);
    other.close(io);
    raw.stream = spare;
    try testing.expect(ended);
}

fn attach_outcome(node: *Node, io: Io, group: *Io.Group, stream: Io.net.Stream, out: *std.atomic.Value(u8)) void {
    if (node.attach(io, group, stream)) |_| {
        out.store(1, .release);
    } else |err| {
        out.store(if (err == error.Closed) 2 else 3, .release);
        stream.close(io);
    }
}

// Round 5 r5-12 F2: after a std.Io vat's `shutdown` no session ever freed,
// as their `.closed` found the inbox closed, so an `attach` waiting for one
// waited forever. It fails `Closed` now, as on io_uring.
test "an attach waiting for a session after shutdown fails Closed" {
    for (drivers) |driver| try test_attach_after_shutdown(driver);
}

fn test_attach_after_shutdown(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    try raw.send_bootstrap(io, 0);
    var first = try raw.next_return(0);
    first.deinit();
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(&raw.node.vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => raw.node.stop(io),
    }
    // The peer sees the vat's end.
    while (try raw.next()) |m| {
        var message = m;
        message.deinit();
    }
    const a, const b = try loopback(io);
    defer a.close(io);
    var out: std.atomic.Value(u8) = .init(0);
    var task = try io.concurrent(attach_outcome, .{ &raw.node, io, &raw.connections, b, &out });
    for (0..500) |_| {
        if (out.load(.acquire) != 0) break;
        try io.sleep(.fromMilliseconds(10), .awake);
    }
    const outcome = out.load(.acquire);
    // Canceled, the task closes `b`.
    if (outcome == 0) task.cancel(io) else task.await(io);
    try testing.expectEqual(2, outcome);
}

/// Sends a call from its release hook once the vat's inbox is full, as a
/// server may say goodbye.
const GoodbyeFoo = struct {
    io: Io,
    vat: *rpc.Vat,
    target: TestInterface.Client,
    full: std.atomic.Value(bool) = .init(false),
    sent: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn release(self: *GoodbyeFoo) void {
        const inbox = &self.vat.inbox.type_erased;
        while (@atomicLoad(usize, &inbox.len, .acquire) < inbox.buffer.len) {
            self.io.sleep(.fromMilliseconds(1), .awake) catch {};
        }
        self.full.store(true, .release);
        var request = self.target.foo(self.io) catch return;
        var promise = request.send(self.io) catch return request.deinit(self.io);
        promise.deinit(self.io);
        self.sent.store(true, .release);
    }
};

// A release hook runs on the actor, as a server method does: a call it
// sends while the inbox is full waits on the actor instead of for room.
test "a release hook sends while the inbox is full" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var held: DeferFoo = .{};
    const target: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &held)) };
    defer target.raw.release(io);
    var impl: GoodbyeFoo = .{ .io = io, .vat = &node.vat, .target = target };
    const client = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    var filler = try io.concurrent(fill_inbox, .{ io, &node.vat, &impl.full });
    defer filler.cancel(io) catch {};
    client.release(io);
    for (0..5000) |_| {
        if (impl.sent.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.HookWaits;
    _ = try node.vat.sync(io);
    try testing.expectEqual(1, held.count);
    _ = try held.finish_all(io);
}

/// Unwraps a capability it holds from inside its method.
const Unwrapper = struct {
    io: Io,
    held: rpc.Client,
    found: ?rpc.Server = null,

    pub const partial = true;

    pub fn foo(self: *Unwrapper, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.found = try self.held.local_server(self.io);
        try (try call.results()).set_x("done");
    }
};

// `local_server` from a server method answers on the actor at once, where
// waiting for the actor would hang the vat.
fn test_local_server_in_method(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var inner: DeferFoo = .{ .hold = false };
    const server = rpc.Server.of(TestInterface, &inner);
    const held = try vat.local_client(io, server);
    defer held.release(io);
    var impl: Unwrapper = .{ .io = io, .held = held };
    const client: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    try wait_bounded(io, &promise);
    try testing.expectEqual(server.ptr, impl.found.?.ptr);
}

test "local_server from a server method answers at once" {
    for (drivers) |driver| try test_local_server_in_method(driver);
}

/// Forwards three stream calls to `target` from inside its method.
const StreamBurst = struct {
    pub const partial = true;
    io: Io,
    target: rpc.Client,

    pub fn finish_stream(self: *StreamBurst, call: rpc.Call(Streaming.Methods.finish_stream)) rpc.Error!void {
        _ = call;
        for ([_]u32{ 1, 2, 4 }) |i| {
            var request = try (Streaming.Client{ .raw = self.target }).do_stream_i(self.io);
            (try request.params()).set_i(i);
            try request.send_stream(self.io);
        }
    }
};

// A stream call that a method sends to a busy server waits there, as the
// sender's flow control would, and is not canceled with the promise the
// method lets go of.
fn test_stream_burst_in_method(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const vat = try chain.add(io, driver, null);
    var sink: TestStreamingImpl = .{};
    const target = try vat.local_client(io, rpc.Server.of(Streaming, &sink));
    defer target.release(io);
    var burst: StreamBurst = .{ .io = io, .target = target };
    const front: Streaming.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(Streaming, &burst)) };
    defer front.raw.release(io);
    var promise = try send_now(try front.finish_stream(io), io);
    defer promise.deinit(io);
    try wait_bounded(io, &promise);
    for (0..3) |_| {
        try wait_running(io, vat, &sink);
        sink.fulfill(io);
    }
    _ = try vat.sync(io);
    try testing.expectEqual(7, sink.i_sum);
}

test "stream calls a server method sends all run" {
    for (drivers) |driver| try test_stream_burst_in_method(driver);
}

/// Holds promises until none is free, then sends a stream call from inside
/// its method, which fails to start.
const StreamOutOfPromises = struct {
    io: Io,
    target: TestInterface.Client,
    stream: rpc.Client,
    sent: [64]rpc.Promise(TestInterface.Methods.foo) = undefined,
    count: u32 = 0,
    failure: ?anyerror = null,

    pub const partial = true;

    pub fn foo(self: *StreamOutOfPromises, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        while (self.count < self.sent.len) {
            var request = try self.target.foo(self.io);
            self.sent[self.count] = request.send(self.io) catch {
                request.deinit(self.io);
                break;
            };
            self.count += 1;
        }
        var request = try (Streaming.Client{ .raw = self.stream }).do_stream_i(self.io);
        (try request.params()).set_i(1);
        // Sent or not, the request is no longer the caller's.
        request.send_stream(self.io) catch |err| {
            self.failure = err;
        };
        for (self.sent[0..self.count]) |*p| p.deinit(self.io);
        try (try call.results()).set_x("done");
    }
};

// `send_stream` takes its request whether it fails before or after the
// call goes, since its caller cannot tell which.
test "a stream request that fails to send is freed" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, .{ .sessions_max = 1, .calls_max = 1, .message_bytes_max = 16 * 1024 }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var held: DeferFoo = .{};
    const target: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &held)) };
    defer target.raw.release(io);
    var sink: TestStreamingImpl = .{};
    const stream = try node.vat.local_client(io, rpc.Server.of(Streaming, &sink));
    defer stream.release(io);
    var impl: StreamOutOfPromises = .{ .io = io, .target = target, .stream = stream };
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    {
        var promise = try send_now(try client.foo(io), io);
        defer promise.deinit(io);
        try wait_bounded(io, &promise);
    }
    try testing.expectEqual(error.Overloaded, impl.failure.?);
    // The calls the method sent may reach `held` after its call returned.
    for (0..5000) |_| {
        _ = try held.finish_all(io);
        const u = try node.vat.sync(io);
        if (u.deferred == 0 and u.slots == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.SlotsLeft;
}

// A stream call a peer failed through its promise fails later stream calls
// through that promise, but not the vat's own server it resolves to, which
// every caller shares, as C++ keeps a flow controller per connection.
fn test_stream_failure_stays_remote(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var sink: DeferFoo = .{ .hold = false };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &sink), options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const vat = &raw.node.vat;
    // The vat's bootstrap, as the peer imports it.
    const boot = try raw.bootstrap_export(io);
    // Before: a call to the vat's bootstrap works.
    try raw.send_call(io, &minter, .{ .question = 40, .target = boot, .interface_id = TestInterface.type_id, .method_id = TestInterface.Methods.foo.id });
    {
        var m = try raw.next_return(40);
        defer m.deinit();
        const ret = try (try m.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.results, ret.which());
        try raw.send_finish(io, 40, false);
    }
    // The vat bootstraps the peer, which answers with its promise 5.
    const client: Streaming.Client = .{ .raw = try vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_promise = 5 });
    _ = try raw.sync(io, 0);
    // A stream call through the promise; the peer fails it.
    var request = try client.do_stream_i(io);
    (try request.params()).set_i(1);
    try request.send_stream(io);
    const q = try raw.next_call();
    try send_return_exception(&raw, io, q);
    _ = try raw.sync(io, 0);
    // The peer resolves its promise to the vat's own bootstrap.
    try raw.send_resolve(io, 5, .{ .receiver_hosted = boot });
    _ = try raw.sync(io, 0);
    // After: any call to the vat's bootstrap fails, here from the network.
    try raw.send_call(io, &minter, .{ .question = 41, .target = boot, .interface_id = TestInterface.type_id, .method_id = TestInterface.Methods.foo.id });
    var m = try raw.next_return(41);
    defer m.deinit();
    const ret = try (try m.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.results, ret.which());
    // And from local code, through the vat's bootstrap node itself.
    const index = vat.bootstrap_client;
    const local: TestInterface.Client = .{ .raw = .{ .vat = vat, .index = index, .generation = vat.clients[index].generation } };
    var p = try send_now(try local.raw.dup().request(io, TestInterface.Methods.foo), io);
    defer p.deinit(io);
    local.raw.release(io);
    _ = try p.wait(io);
    try raw.send_finish(io, 41, false);
}

test "a peer's stream failure does not break a local server it resolves to" {
    for (drivers) |driver| try test_stream_failure_stays_remote(driver);
}

/// Ends each call with a tail call to `target`, a client of another vat:
/// at once, or from a task through `Deferred.tail_call`.
const CrossVatTail = struct {
    io: Io,
    target: TestInterface.Client,
    deferred: ?rpc.Deferred(TestInterface.Methods.foo) = null,
    failure: ?anyerror = null,

    pub const partial = true;

    pub fn foo(self: *CrossVatTail, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        var request = call.tail_request(self.target.raw, TestInterface.Methods.foo) catch |err| {
            self.failure = err;
            self.deferred = call.defer_return();
            return;
        };
        call.tail_call(&request);
    }
};

// A tail call goes to this vat's own nodes: one to a client of another vat
// in the same program fails instead of reaching an unrelated capability.
fn test_cross_vat_tail_call(driver: Driver) !void {
    const io = testing.io;
    var chain: Chain = .{};
    defer chain.deinit(io);
    const x = try chain.add(io, driver, null);
    const y = try chain.add(io, driver, null);
    var far: DeferFoo = .{ .hold = false };
    const target: TestInterface.Client = .{ .raw = try y.local_client(io, rpc.Server.of(TestInterface, &far)) };
    defer target.raw.release(io);
    var near: DeferFoo = .{ .hold = false };
    const unrelated = try x.local_client(io, rpc.Server.of(TestInterface, &near));
    defer unrelated.release(io);
    var impl: CrossVatTail = .{ .io = io, .target = target };
    const client: TestInterface.Client = .{ .raw = try x.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var promise = try send_now(try client.foo(io), io);
    defer promise.deinit(io);
    _ = try x.sync(io);
    try testing.expectEqual(error.InvalidCapability, impl.failure.?);
    // The deferred call tail-calls from a task.
    var request = try target.foo(io);
    impl.deferred.?.tail_call(io, &request);
    try testing.expectError(error.Failed, promise.wait(io));
    _ = try x.sync(io);
    try testing.expectEqual(0, (try y.sync(io)).slots);
}

test "a tail call to a client of another vat fails" {
    for (drivers) |driver| try test_cross_vat_tail_call(driver);
}

/// Sends `Bootstrap` and `Finish` pairs as fast as it can, reading nothing.
const PairFlooder = struct {
    stream: Io.net.Stream,
    stop: std.atomic.Value(bool) = .init(false),

    fn run(self: *PairFlooder, io: Io) Io.Cancelable!void {
        var buffer: [4096]u8 = undefined;
        var w = self.stream.writer(io, &buffer);
        var b_msg = capnp.MessageBuilder.init(testing.allocator) catch return;
        defer b_msg.deinit();
        const b = (b_msg.init_root(rpc.wire.Message) catch return).init_bootstrap() catch return;
        var f_msg = capnp.MessageBuilder.init(testing.allocator) catch return;
        defer f_msg.deinit();
        const f = (f_msg.init_root(rpc.wire.Message) catch return).init_finish() catch return;
        var id: u32 = 0;
        while (!self.stop.load(.acquire)) : (id += 1) {
            b.set_question_id(id);
            capnp.write_message(&w.interface, &b_msg) catch return;
            f.set_question_id(id);
            capnp.write_message(&w.interface, &f_msg) catch return;
            if (id % 8 == 7) w.interface.flush() catch return;
        }
    }
};

// A peer that sends without reading takes at most its share of the vat's
// slots, and is aborted past it: the slots its replies hold are not free
// until written, and other peers need them.
fn test_non_reading_peer_keeps_its_share(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), Pair.options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    // It stays connected until the end; `raw` closes it unless replaced.
    const attacker = raw.stream;
    defer if (raw.stream.socket.handle != attacker.socket.handle) attacker.close(io);
    const receive_bytes: c_int = 4096;
    try std.posix.setsockopt(attacker.socket.handle, std.posix.SOL.SOCKET, std.posix.SO.RCVBUF, std.mem.asBytes(&receive_bytes));
    var flooder: PairFlooder = .{ .stream = attacker };
    var task = try io.concurrent(PairFlooder.run, .{ &flooder, io });
    // Until the replies hold every slot they can: they stop growing.
    var held: u32 = 0;
    var steady: u32 = 0;
    for (0..5000) |_| {
        try io.sleep(.fromMilliseconds(1), .awake);
        const u = try vat.sync(io);
        steady = if (u.slots == held) steady + 1 else 0;
        held = u.slots;
        if (steady == 300 or held + 4 >= vat.slots.len) break;
    }
    flooder.stop.store(true, .release);
    task.cancel(io) catch {};
    try testing.expect(held < vat.slots.len / 2);
    try raw.connect(io);
    try raw.send_bootstrap(io, 0);
    var reply = (try raw.next()) orelse return error.Closed;
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.results, ret.which());
    try raw.send_finish(io, 0, false);
}

test "a peer that never reads takes only its share of the slots" {
    for (drivers) |driver| try test_non_reading_peer_keeps_its_share(driver);
}

/// Holds every `foo`, each after a pause on the actor while `slow`.
const SlowHoldFoo = struct {
    inner: DeferFoo = .{},
    slow: std.atomic.Value(bool) = .init(true),

    pub const partial = true;

    pub fn foo(self: *SlowHoldFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if (self.slow.load(.acquire)) testing.io.sleep(.fromMilliseconds(30), .awake) catch {};
        return self.inner.foo(call);
    }
};

// A call that unparks and takes an answer must not let the reader go on
// while frames behind it still wait: each would take a slot. The slow
// method gives a reader let go too early time to read ahead.
fn test_unpark_keeps_reader_held(driver: Driver) !void {
    const io = testing.io;
    var impl: SlowHoldFoo = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const cap = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    const calls_max = Pair.options.calls_max;
    const bound = rpc.Vat.read_ahead_max(Pair.options) + 1;
    // The first `calls_max` take every answer; the rest park.
    for (1..calls_max + 5 * bound + 1) |q| try raw.send_call(io, &minter, .{
        .question = @intCast(q),
        .target = cap,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    var released: u32 = 0;
    for (0..5) |round| {
        // Each released answer unparks one call, which holds it again.
        for (0..5000) |_| {
            impl.inner.mutex.lockUncancelable(io);
            const held = impl.inner.count;
            impl.inner.mutex.unlock(io);
            if (held == calls_max + released) break;
            try io.sleep(.fromMilliseconds(1), .awake);
        } else return error.NotSettled;
        try io.sleep(.fromMilliseconds(20), .awake);
        const u = try vat.sync(io);
        try testing.expect(u.parked > 0 and u.parked <= bound);
        if (round == 4) break;
        impl.inner.mutex.lockUncancelable(io);
        const d = &impl.inner.held[released];
        try (try d.results(io)).set_x("late");
        d.finish(io);
        impl.inner.mutex.unlock(io);
        released += 1;
    }
    impl.slow.store(false, .release);
    impl.inner.mutex.lockUncancelable(io);
    impl.inner.hold = false;
    for (impl.inner.held[released..impl.inner.count]) |*d| {
        try (try d.results(io)).set_x("late");
        d.finish(io);
    }
    impl.inner.count = 0;
    impl.inner.mutex.unlock(io);
    while ((try vat.sync(io)).parked > 0) try io.sleep(.fromMilliseconds(1), .awake);
}

test "a call that unparks does not let the reader past the frames behind it" {
    for (drivers) |driver| try test_unpark_keeps_reader_held(driver);
}

/// A peer that sends without reading is held once its replies and calls in
/// flight reach its share, half the shared slots, and an honest peer beside
/// it keeps getting results, not `overloaded`, with as few slots as `init`
/// allows: `calls_max` alone would let the first take all the shared ones.
fn test_non_reading_peer_leaves_honest_one_its_results(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferFoo = .{ .hold = false };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    const attacker = raw.stream;
    defer if (raw.stream.socket.handle != attacker.socket.handle) attacker.close(io);
    const receive_bytes: c_int = 4096;
    const rcvbuf = std.posix.SO.RCVBUF;
    try std.posix.setsockopt(attacker.socket.handle, std.posix.SOL.SOCKET, rcvbuf, std.mem.asBytes(&receive_bytes));
    var flooder: PairFlooder = .{ .stream = attacker };
    var task = try io.concurrent(PairFlooder.run, .{ &flooder, io });
    defer {
        flooder.stop.store(true, .release);
        task.cancel(io) catch {};
    }
    // Until its replies stop growing.
    var held: u32 = 0;
    var steady: u32 = 0;
    while (steady < 200) {
        try io.sleep(.fromMilliseconds(1), .awake);
        const u = try vat.sync(io);
        steady = if (u.slots == held) steady + 1 else 0;
        held = u.slots;
    }
    // Its share, its read slot, and the frame read as its reader stopped.
    const shared = vat.slots.len - options.sessions_max;
    try testing.expect(held <= shared / 2 + 2);
    try raw.connect(io);
    const id = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    for (1..3 * @as(u32, options.calls_max)) |question| {
        try raw.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = id,
            .interface_id = TestInterface.type_id,
            .method_id = TestInterface.Methods.foo.id,
        });
        var reply = try raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
        try raw.send_finish(io, @intCast(question), true);
    }
    // The first peer is held, not answered past its share.
    try testing.expect((try vat.metrics(io)).sessions_open >= 1);
}

test "a peer that never reads leaves an honest peer its results" {
    for (drivers) |driver| try test_non_reading_peer_leaves_honest_one_its_results(driver);
}

/// With as few slots as `init` allows, a peer that reads every response but
/// never sends `Finish` keeps answers only up to its share of the slots, so
/// an honest peer beside it still gets results.
fn test_unfinished_answers_leave_honest_peer_slots(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferFoo = .{ .hold = false };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const attacker = raw.stream;
    defer if (raw.stream.socket.handle != attacker.socket.handle) attacker.close(io);
    for (0..3 * @as(u32, options.calls_max)) |question| {
        try raw.send_bootstrap(io, @intCast(question));
        var reply = try raw.next_return(@intCast(question));
        reply.deinit();
    }
    try raw.connect(io);
    try raw.send_bootstrap(io, 0);
    var reply = try raw.next_return(0);
    defer reply.deinit();
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
}

test "a peer that never finishes leaves an honest peer slots for results" {
    for (drivers) |driver| try test_unfinished_answers_leave_honest_peer_slots(driver);
}

/// Two peers keep responses without `Finish`ing them: past each one's own
/// `calls_max` they share `answers_shared_max`, and once the first took
/// the pool, the second's call past its own is answered `overloaded`.
fn test_shared_answers_across_sessions(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.calls_max = 2;
    options.answers_shared_max = 3;
    var impl: DeferFoo = .{ .hold = false };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const first = raw.stream;
    defer if (raw.stream.socket.handle != first.socket.handle) first.close(io);
    // Its own two, and the pool's three.
    for (0..5) |question| {
        try raw.send_bootstrap(io, @intCast(question));
        var reply = try raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
    }
    try raw.connect(io);
    for (0..3) |question| {
        try raw.send_bootstrap(io, @intCast(question));
        var reply = try raw.next_return(@intCast(question));
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        if (question < 2) {
            try testing.expectEqual(rpc.wire.Return.Which.results, ret.which());
        } else {
            try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
            try testing.expectEqual(.overloaded, (try ret.get_exception()).get_type());
        }
    }
}

test "sessions share the answers past their own" {
    for (drivers) |driver| try test_shared_answers_across_sessions(driver);
}

fn finish_all_task(impl: *DeferFoo, io: Io, done: *std.atomic.Value(bool)) void {
    _ = impl.finish_all(io) catch {};
    done.store(true, .release);
}

/// With as few slots as `init` allows, three peers each keep a few
/// responses and make calls the server defers, which together hold every
/// slot. The server's task then waits for a slot to write the results in,
/// and the peers' `Finish`es free some: each session's reader must still
/// have a slot to read them into, so a call does not keep the session's own.
fn test_finishes_read_with_slots_held(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 3;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferFoo = .{ .hold = true };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    var others: [2]Raw = undefined;
    for (&others) |*o| {
        const a, const b = try loopback(io);
        rpc.no_delay(a);
        o.* = .{ .node = undefined, .stream = a, .reader = undefined, .session = undefined };
        o.reader = a.reader(io, &o.read_buffer);
        o.session = try raw.node.attach(io, &raw.connections, b);
    }
    defer for (&others) |*o| o.stream.close(io);
    const peers = [3]*Raw{ &raw, &others[0], &others[1] };
    var ids: [3]u32 = undefined;
    var kept: [3][5]bool = @splat(@splat(false));
    var frames: u64 = 0;
    for (peers, 0..) |p, i| {
        ids[i] = try p.bootstrap_export(io);
        frames += 1;
        for (1..5) |q| {
            try p.send_bootstrap(io, @intCast(q));
            frames += 1;
            var reply = try p.next_return(@intCast(q));
            defer reply.deinit();
            const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
            kept[i][q] = ret.which() == .results;
        }
    }
    for ([_]usize{ 0, 0, 1, 2 }, 1..) |i, n| {
        try send_foo(peers[i], io, &minter, @intCast(100 + n), ids[i]);
        frames += 1;
        // A frame is counted before it parks: wait until it is taken.
        while (true) {
            const u = try vat.sync(io);
            if (u.frames_received >= frames and u.parked == 0) break;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
    }
    var done: std.atomic.Value(bool) = .init(false);
    var finisher = try io.concurrent(finish_all_task, .{ &impl, io, &done });
    defer finisher.await(io);
    defer if (!done.load(.acquire)) for (peers) |p| p.stream.shutdown(io, .both) catch {};
    for (peers, 0..) |p, i| for (1..5) |q| if (kept[i][q]) {
        try p.send_finish(io, @intCast(q), true);
        frames += 1;
    };
    for (0..2000) |_| {
        const u = try vat.sync(io);
        if (done.load(.acquire) and u.frames_received == frames) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.FinishesUnread;
}

test "peers' Finishes are read while their calls hold every slot" {
    for (drivers) |driver| try test_finishes_read_with_slots_held(driver);
}

/// With as few slots as `init` allows, three peers make more calls than the
/// server can hold, and the server defers each: the calls must leave a slot
/// for their results, or the server's task waits for one for good. Each
/// call is answered with results or `overloaded`.
fn test_deferred_calls_leave_a_slot(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 3;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferFoo = .{ .hold = true };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    var others: [2]Raw = undefined;
    for (&others) |*o| {
        const a, const b = try loopback(io);
        rpc.no_delay(a);
        o.* = .{ .node = undefined, .stream = a, .reader = undefined, .session = undefined };
        o.reader = a.reader(io, &o.read_buffer);
        o.session = try raw.node.attach(io, &raw.connections, b);
    }
    defer for (&others) |*o| o.stream.close(io);
    const peers = [3]*Raw{ &raw, &others[0], &others[1] };
    const calls = [3]u32{ options.calls_max, options.calls_max, 1 };
    var ids: [3]u32 = undefined;
    var frames: u64 = 0;
    for (peers, 0..) |p, i| {
        ids[i] = try p.bootstrap_export(io);
        try p.send_finish(io, 0, false);
        frames += 2;
    }
    for (peers, calls, ids) |p, n, id| for (0..n) |q| {
        try send_foo(p, io, &minter, @intCast(100 + q), id);
        frames += 1;
    };
    while ((try vat.sync(io)).frames_received < frames) try io.sleep(.fromMilliseconds(1), .awake);
    var done: std.atomic.Value(bool) = .init(false);
    var finisher = try io.concurrent(finish_all_task, .{ &impl, io, &done });
    // Without a slot, the finisher waits for good: cancel it.
    defer if (done.load(.acquire)) finisher.await(io) else finisher.cancel(io);
    for (0..2000) |_| {
        if (done.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.ResultsFoundNoSlot;
    // A refusal may come before the results of earlier calls.
    for (peers, calls) |p, n| for (0..n) |_| {
        var reply = while (true) {
            var m = (try p.next()) orelse return error.ConnectionClosed;
            const root = try m.get_root(rpc.wire.Message);
            if (root.which() == .@"return") break m;
            m.deinit();
        };
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expect(ret.get_answer_id() >= 100);
        if (ret.which() == .results) continue;
        try testing.expectEqual(rpc.wire.Return.Which.exception, ret.which());
        try testing.expectEqual(.overloaded, (try ret.get_exception()).get_type());
    };
}

test "deferred calls leave a slot for their results" {
    for (drivers) |driver| try test_deferred_calls_leave_a_slot(driver);
}

/// With as few slots as `init` allows, a peer's call is deferred, then both
/// peers keep Bootstrap answers up to their caps: the Bootstraps must leave
/// a slot for the deferred call's results, as calls do, or its task waits
/// for as long as the peers keep their answers.
fn test_bootstraps_leave_a_slot(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferFoo = .{ .hold = true };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    var b: Raw = .{ .node = undefined, .stream = undefined, .reader = undefined, .session = undefined };
    const b_stream, const vat_stream = try loopback(io);
    rpc.no_delay(b_stream);
    b.stream = b_stream;
    b.reader = b_stream.reader(io, &b.read_buffer);
    b.session = try raw.node.attach(io, &raw.connections, vat_stream);
    defer b.stream.close(io);
    const target = try raw.bootstrap_export(io);
    try send_foo(&raw, io, &minter, 1, target);
    while ((try vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
    for (2..options.calls_max) |q| _ = try bootstrap_kept(&raw, io, @intCast(q));
    for (0..options.calls_max) |q| _ = try bootstrap_kept(&b, io, @intCast(q));
    var done: std.atomic.Value(bool) = .init(false);
    var finisher = try io.concurrent(finish_all_task, .{ &impl, io, &done });
    for (0..2000) |_| {
        if (done.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const written = done.load(.acquire);
    // Finishing the second peer's answers frees slots, so the task ends.
    for (0..options.calls_max) |q| try b.send_finish(io, @intCast(q), true);
    finisher.await(io);
    try testing.expect(written);
}

fn bootstrap_kept(raw: *Raw, io: Io, question: u32) !bool {
    try raw.send_bootstrap(io, question);
    return next_return_has_results(raw, question);
}

test "Bootstraps leave a slot for a deferred call's results" {
    for (drivers) |driver| try test_bootstraps_leave_a_slot(driver);
}

/// With as few slots as `init` allows and none free, a peer reuses the id
/// of its call still running: that breaks the protocol, as in `rpc.c++`,
/// though the call would be refused for want of a slot.
fn test_reused_id_without_a_slot(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 3;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferFoo = .{ .hold = true };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    var others: [2]Raw = undefined;
    for (&others) |*o| {
        const a, const b = try loopback(io);
        rpc.no_delay(a);
        o.* = .{ .node = undefined, .stream = a, .reader = undefined, .session = undefined };
        o.reader = a.reader(io, &o.read_buffer);
        o.session = try raw.node.attach(io, &raw.connections, b);
    }
    defer for (&others) |*o| o.stream.close(io);
    const peers = [3]*Raw{ &raw, &others[0], &others[1] };
    var ids: [3]u32 = undefined;
    var frames: u64 = 0;
    for (peers, 0..) |p, i| {
        ids[i] = try p.bootstrap_export(io);
        try p.send_finish(io, 0, false);
        frames += 2;
    }
    try send_foo(peers[2], io, &minter, 100, ids[2]);
    frames += 1;
    while ((try vat.sync(io)).frames_received < frames) try io.sleep(.fromMilliseconds(1), .awake);
    // The other peers' calls take the free slots.
    for (peers[0..2], ids[0..2]) |p, id| for (0..options.calls_max) |q| {
        try send_foo(p, io, &minter, @intCast(200 + q), id);
        frames += 1;
    };
    // A frame is counted before it parks: wait until it is taken.
    while (true) {
        const u = try vat.sync(io);
        if (u.frames_received >= frames and u.parked == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try send_foo(peers[2], io, &minter, 100, ids[2]);
    var m = (try peers[2].next()) orelse return error.ConnectionClosed;
    const which = (try m.get_root(rpc.wire.Message)).which();
    m.deinit();
    for (impl.held[0..impl.count]) |*d| d.fail(io, .init(.failed, "test over"));
    try testing.expectEqual(.abort, which);
}

test "a reused question id is a violation though no slot is free" {
    for (drivers) |driver| try test_reused_id_without_a_slot(driver);
}

/// With every answer kept, returned and unfinished, a Bootstrap that reuses
/// a kept id breaks the protocol, and one with a new id is refused.
fn test_reused_id_answers_full(driver: Driver, reuse: bool) !void {
    const io = testing.io;
    var options = Pair.options;
    options.answers_shared_max = 0;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &impl), options);
    defer raw.deinit(io);
    for (0..options.calls_max) |q| {
        try raw.send_bootstrap(io, @intCast(q));
        var m = try raw.next_return(@intCast(q));
        m.deinit();
    }
    if (reuse) return raw.expect_violation(io, 0);
    try raw.send_bootstrap(io, 1000);
    var m = try raw.next_return(1000);
    defer m.deinit();
    const ret = try (try m.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(.exception, ret.which());
}

test "a reused question id is a violation though no answer is free" {
    for (drivers) |driver| {
        try test_reused_id_answers_full(driver, true);
        try test_reused_id_answers_full(driver, false);
    }
}

/// With as few slots as `init` allows, a peer whose every call waits on the
/// vat's call back to it is not held before its returns are read: they are
/// what its calls wait on.
fn test_callbacks_at_slots_min(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    try r.raw.send_finish(io, 0, false);
    const calls = options.calls_max;
    for (1..calls + 1) |question| {
        try r.call(io, .{
            .question = @intCast(question),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_foo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
    }
    var callbacks: [Pair.options.calls_max]u32 = undefined;
    for (callbacks[0..calls]) |*q| q.* = try r.raw.next_call();
    for (callbacks[0..calls]) |q| try r.raw.send_return_caps(io, &r.minter, q, &.{});
    const vat = &r.raw.node.vat;
    for (0..2000) |_| {
        if ((try vat.sync(io)).deferred == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.CallsStalled;
}

test "a peer's calls that wait on calls back to it end with the fewest slots" {
    for (drivers) |driver| try test_callbacks_at_slots_min(driver);
}

/// The test as a vat's actor and std.Io driver for one session: it reads
/// the peer's frames into slots, and writes the frames the vat queued when
/// told, holding back the `.written` reports if asked, as a writer task
/// that has not posted them yet.
const HandDriver = struct {
    vat: *rpc.Vat,
    session: u16,
    stream: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    read_buffer: [4096]u8 = undefined,
    held: [64]rpc.Vat.Command = undefined,
    held_count: usize = 0,

    /// Applies every command posted, as the actor's loop does.
    fn step(d: *HandDriver, io: Io) void {
        var batch: [64]rpc.Vat.Command = undefined;
        while (true) {
            const n = d.vat.inbox.getUncancelable(io, &batch, 0) catch 0;
            for (batch[0..n]) |command| d.vat.apply(command);
            d.vat.apply_later();
            d.vat.drain_dropped();
            d.vat.slots_spill();
            d.vat.flush_wakes();
            if (n == 0 and d.vat.later_count == 0) return;
        }
    }

    /// Reads the peer's next frame into a slot and applies it.
    fn read(d: *HandDriver, io: Io) !void {
        const index = d.vat.read_slot_try(d.session) orelse return error.NoSlot;
        const bytes = d.vat.slot_bytes(index);
        const r = &d.reader.interface;
        try r.readSliceAll(bytes[0..8]);
        const count = std.mem.readInt(u32, bytes[0..4], .little) + 1;
        const have = std.mem.alignForward(usize, 4 + 4 * @as(usize, count), 8);
        try r.readSliceAll(bytes[8..have]);
        const size = (try d.vat.frame_bytes(bytes[0..have])).?;
        try r.readSliceAll(bytes[have..size]);
        d.vat.apply(.{ .frame = .{ .session = d.session, .slot = index } });
        d.step(io);
    }

    /// Writes up to `max` queued frames to the peer.
    fn write(d: *HandDriver, io: Io, hold: bool, max: usize) !void {
        const outbox = &d.vat.sessions[d.session].outbox;
        var handles: [rpc.Vat.write_batch_max]u32 = undefined;
        const n = outbox.getUncancelable(io, handles[0..@min(max, handles.len)], 0) catch 0;
        var record: rpc.Vat.RecordBuffer = .{};
        var buffer: [4096]u8 = undefined;
        var w = d.stream.writer(io, &buffer);
        for (handles[0..n]) |handle| {
            try w.interface.writeAll(d.vat.handle_frame(d.session, handle, &record));
        }
        try w.interface.flush();
        for (handles[0..n]) |handle| {
            const slot = d.vat.handle_slot(handle) orelse continue;
            d.held[d.held_count] = .{ .written = slot };
            d.held_count += 1;
        }
        const returns = d.vat.records_written(d.session, handles[0..n]);
        if (returns > 0) {
            d.held[d.held_count] = .{ .returns_written = .{ .session = d.session, .count = returns } };
            d.held_count += 1;
        }
        if (!hold) d.release(io);
    }

    /// Applies the `.written` reports held back.
    fn release(d: *HandDriver, io: Io) void {
        for (d.held[0..d.held_count]) |command| d.vat.apply(command);
        d.held_count = 0;
        d.step(io);
    }
};

test "returns parked while replies are held go on with answers full" {
    // With as few slots as `init` allows, a peer's calls fill `calls_max` and
    // each waits on the vat's call back to it. The peer's returns come before
    // the writer reports the callbacks written, so they park while the replies
    // are held. Once written, the returns go on, though answers are still
    // full: they end answers, and only parked calls need a free one.
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    defer impl.deinit();
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    options.bootstrap = rpc.Server.of(MoreStuff, &impl);
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, options);
    defer vat.deinit();
    impl.vat = &vat;
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    var d: HandDriver = .{ .vat = &vat, .session = try vat.session_take(io), .stream = b, .reader = undefined };
    d.reader = b.reader(io, &d.read_buffer);
    vat.apply(.{ .open = .{ .session = d.session } });
    var peer: Raw = .{ .node = undefined, .stream = a, .reader = undefined, .session = d.session };
    peer.reader = a.reader(io, &peer.read_buffer);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try peer.send_bootstrap(io, 0);
    try d.read(io);
    try d.write(io, false, 64);
    const target = try peer.return_export(0);
    try peer.send_finish(io, 0, false);
    try d.read(io);
    const calls = options.calls_max;
    for (1..calls + 1) |question| {
        try peer.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = target,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_foo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        try d.read(io);
        // Each method sends its call back. The last is written, and the
        // writer has not yet reported it.
        try d.write(io, question == calls, 64);
    }
    const s = &vat.sessions[d.session];
    try testing.expectEqual(calls, s.questions);
    var callbacks: [Pair.options.calls_max]u32 = undefined;
    for (callbacks[0..calls]) |*q| q.* = try peer.next_call();
    for (callbacks[0..calls]) |q| try peer.send_return_caps(io, &minter, q, &.{});
    try d.read(io);
    try testing.expect(s.parked.head != std.math.maxInt(u32));
    d.release(io);
    for (1..calls) |_| try d.read(io);
    // The calls end once their tasks have the returns.
    for (0..2000) |_| {
        d.step(io);
        try d.write(io, false, 64);
        // A task ends its handle just after posting its return.
        if (s.answers_pending == 0 and vat.handles.load(.acquire) == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.CallsStalled;
}

// A peer half-closes while a call waits behind replies held unwritten, here
// unimplemented echoes, and none of its calls is in flight. Its call goes
// once a reply is written, and its own reply fills the replies again: the
// session ends then, as nothing is left to read.
test "a half-closed peer ends once its parked frames are handled" {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    defer impl.deinit();
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    options.bootstrap = rpc.Server.of(MoreStuff, &impl);
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, options);
    defer vat.deinit();
    impl.vat = &vat;
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    var d: HandDriver = .{ .vat = &vat, .session = try vat.session_take(io), .stream = b, .reader = undefined };
    d.reader = b.reader(io, &d.read_buffer);
    vat.apply(.{ .open = .{ .session = d.session } });
    var peer: Raw = .{ .node = undefined, .stream = a, .reader = undefined, .session = d.session };
    peer.reader = a.reader(io, &peer.read_buffer);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try peer.send_bootstrap(io, 0);
    try d.read(io);
    try d.write(io, false, 64);
    const target = try peer.return_export(0);
    try peer.send_finish(io, 0, false);
    try d.read(io);
    const s = &vat.sessions[d.session];
    var echoes: u32 = 0;
    while (s.parked.head == std.math.maxInt(u32)) : (echoes += 1) {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const provide = try (try msg.init_root(rpc.wire.Message)).init_provide();
        provide.set_question_id(echoes + 1);
        (try provide.init_target()).set_imported_cap(target);
        try peer.send_message(io, &msg);
        try d.read(io);
    }
    // The last provide parked; a call parks behind it.
    try peer.send_call(io, &minter, .{
        .question = 1,
        .target = target,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_null.id,
    });
    try d.read(io);
    vat.apply(.{ .read_ended = d.session });
    d.step(io);
    try testing.expectEqual(0, s.answers_pending);
    // One reply at a time, as a peer that reads slowly takes them.
    for (0..echoes + 2) |_| try d.write(io, false, 1);
    try testing.expect(s.state != .open);
}

/// A client with many calls waiting for a question, which drops each
/// response as it comes, so each returned question's `Finish` waits behind
/// the calls still waiting. Every message here is one a well-behaved peer
/// causes, and the peer reads everything.
fn test_waiting_finishes(driver: Driver, options: rpc.Options, calls: u32) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var server: Node = undefined;
    var client: Node = undefined;
    var server_options = options;
    server_options.bootstrap = rpc.Server.of(TestInterface, &impl);
    try server.start(io, driver, server_options, &actors);
    try client.start(io, driver, options, &actors);
    defer {
        server.stop(io);
        client.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        server.deinit();
        client.deinit();
    }
    const a, const b = try loopback(io);
    _ = try server.attach(io, &connections, b);
    const session = try client.attach(io, &connections, a);
    const cap: TestInterface.Client = .{ .raw = try client.vat.bootstrap(io, session) };
    defer cap.raw.release(io);
    try expect_foo(io, cap);

    var promises: std.ArrayList(rpc.Promise(TestInterface.Methods.foo)) = .empty;
    defer promises.deinit(testing.allocator);
    defer for (promises.items) |*p| p.deinit(io);
    for (0..calls) |_| {
        var request = try cap.foo(io);
        // A failed call's `Return` carries an exception, which needs a
        // `Finish`, as results with capabilities do.
        (try request.params()).set_i(0);
        try promises.append(testing.allocator, try request.send(io));
    }
    var failed: u32 = 0;
    var first: ?anyerror = null;
    while (promises.items.len > 0) {
        var p = promises.orderedRemove(0);
        defer p.deinit(io);
        _ = p.wait(io) catch |err| {
            if (err == error.Failed) continue;
            failed += 1;
            if (first == null) first = err;
            continue;
        };
        return error.CallSucceeded;
    }
    if (failed > 0) return first.?;
}

test "a returned question's Finish does not wait behind unrelated calls" {
    // The default options: 80 answers a session, 224 promises.
    for (drivers) |driver| try test_waiting_finishes(driver, .{}, 200);
}

/// As above, against a peer that, as C++ does, keeps any number of
/// answers: the `Finish`es that wait behind the vat's waiting calls pass
/// `records_limit`, and the vat aborts its own connection to a peer that
/// reads everything. Options: one capability, many sessions.
fn test_waiting_finishes_raw(driver: Driver, calls: u32) !void {
    const io = testing.io;
    const options: rpc.Options = .{
        .sessions_max = 8,
        .calls_max = 16,
        .caps_max = 1,
        .message_bytes_max = 16 * 1024,
    };
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_hosted = 7 }},
    });
    var held = try r.raw.next_return(1);
    held.deinit();
    try r.raw.send_finish(io, 1, false);
    _ = try r.raw.sync(io, 0);
    const ms: MoreStuff.Client = .{ .raw = r.impl.held };
    r.impl.held = .{};
    defer ms.raw.release(io);
    var promises: std.ArrayList(rpc.Promise(MoreStuff.Methods.echo)) = .empty;
    defer promises.deinit(testing.allocator);
    defer for (promises.items) |*p| p.deinit(io);
    for (0..calls) |_| try promises.append(testing.allocator, try send_now(try ms.echo(io), io));
    while (promises.items.len > 0) {
        const q = try r.raw.next_call();
        try r.raw.send_return_caps(io, &r.minter, q, &.{});
        var p = promises.orderedRemove(0);
        defer p.deinit(io);
        _ = try p.wait(io);
    }
}

test "Finishes behind waiting calls do not abort a peer that keeps answers" {
    for (drivers) |driver| try test_waiting_finishes_raw(driver, 380);
}

/// Sends a sender-loopback `Disembargo` on field `field` of question
/// `question`'s results.
fn send_disembargo_field(raw: *Raw, io: Io, question: u32, field: u16, id: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const d = try (try msg.init_root(rpc.wire.Message)).init_disembargo();
    const target = try d.init_target();
    const pa = try target.init_promised_answer();
    pa.set_question_id(question);
    (try pa.init_transform(1)).get(0).set_get_pointer_field(field);
    d.get_context().set_sender_loopback(id);
    try raw.send_message(io, &msg);
}

/// Z calls echo(Z's cap 3) on a capability of `y` through the vat as
/// question `q` and pipelines one call on each of `paths` result fields.
/// `y` answers with `paths` copies of Z's own cap: the vat embargoes up to
/// its share of paths on `y`, and returns Z results that all point back to Z.
fn forward_paths(z: *RawMoreStuff, y: *Raw, io: Io, held: u32, q: u32, paths: u16) !u32 {
    try z.raw.send_call(io, &z.minter, .{
        .question = q,
        .target = held,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 3 }},
    });
    for (0..paths) |i| try z.raw.send_call(io, &z.minter, .{
        .question = q + 1 + @as(u32, @intCast(i)),
        .target = 0,
        .promised = q,
        .promised_field = @intCast(i),
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    var forwarded = try y.next_kind(.call);
    const question, const z_at_y = blk: {
        defer forwarded.deinit();
        const call = try (try forwarded.get_root(rpc.wire.Message)).get_call();
        const caps = try (try call.get_params()).get_cap_table();
        break :blk .{ call.get_question_id(), caps.get(0).get_sender_hosted() };
    };
    var pipelined_ids: [64]u32 = undefined;
    for (0..paths) |i| {
        var pipelined = try y.next_kind(.call);
        defer pipelined.deinit();
        pipelined_ids[i] = (try (try pipelined.get_root(rpc.wire.Message)).get_call()).get_question_id();
    }
    var descriptors: [64]Descriptor = undefined;
    for (descriptors[0..paths]) |*d| d.* = .{ .receiver_hosted = z_at_y };
    try y.send_return_caps(io, &z.minter, question, descriptors[0..paths]);
    var reply = try z.raw.next_return(q);
    reply.deinit();
    // Y answers the pipelined calls too, so Z's calls in flight end: Z
    // still embargoes each path, as it made calls on it.
    for (pipelined_ids[0..paths]) |pq| try y.send_return_caps(io, &z.minter, pq, &.{});
    for (0..paths) |i| {
        const zq = q + 1 + @as(u32, @intCast(i));
        var r = try z.raw.next_return(zq);
        r.deinit();
        try z.raw.send_finish(io, zq, false);
    }
    return z_at_y;
}

// A peer whose pipelined paths go back to it through two other peers sends
// a sender-loopback disembargo for each, and each waits behind the
// embargo on its far peer, as rpc.c++ lets them: more than `calls_max`
// from one peer, which is no violation.
fn test_reflections_behind_two_peers(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 3;
    const c = options.calls_max;
    var z: RawMoreStuff = undefined;
    try z.init(io, driver, options);
    defer z.deinit(io);
    const y1 = try z.second(io);
    defer z.second_end(io, y1);
    const y2 = try z.second(io);
    defer z.second_end(io, y2);
    // Z gets a capability of each Y through the vat.
    var held: [2]u32 = undefined;
    for ([_]*Raw{ y1, y2 }, 0..) |y, k| {
        const b = try y.bootstrap_export(io);
        try y.send_call(io, &z.minter, .{
            .question = 1,
            .target = b,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.hold.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        var r = try y.next_return(1);
        r.deinit();
        const q: u32 = 1 + @as(u32, @intCast(k));
        try z.call(io, .{
            .question = q,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.get_held.id,
        });
        r = try z.raw.next_return(q);
        defer r.deinit();
        const ret = try (try r.get_root(rpc.wire.Message)).get_return();
        held[k] = (try (try ret.get_results()).get_cap_table()).get(0).get_sender_hosted();
    }
    // c paths each through Y1 and Y2: within each Y's share of forwarded
    // embargoes, so each path is embargoed and Y has not reflected yet.
    const p = c - 1;
    const at1 = try forward_paths(&z, y1, io, held[0], 100, p);
    const at2 = try forward_paths(&z, y2, io, held[1], 200, p);
    // Z, as rpc.c++ does for each pipelined path that resolved back to
    // it, embargoes each path and sends a sender-loopback Disembargo.
    var id: u32 = 0;
    for ([_]u32{ 100, 200 }) |q| for (0..p) |i| {
        try send_disembargo_field(&z.raw, io, q, @intCast(i), id);
        id += 1;
    };
    // Y1 and Y2 now reflect the vat's disembargoes.
    var aborted: ?[]const u8 = null;
    var abort_msg: ?capnp.Message = null;
    defer if (abort_msg) |*m| m.deinit();
    try z.raw.send_bootstrap(io, 999);
    while (true) {
        var m = (try z.raw.next()) orelse break;
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .abort) {
            aborted = try (try root.get_abort()).get_reason();
            abort_msg = m;
            break;
        }
        const done = root.which() == .@"return" and (try root.get_return()).get_answer_id() == 999;
        m.deinit();
        if (done) break;
    }
    if (aborted != null) return error.Aborted;
    // Each Y reflects the vat's disembargoes; then Z gets every reflection.
    for ([_]*Raw{ y1, y2 }, [_]u32{ at1, at2 }) |y, at| {
        for (0..p) |_| {
            var m = try y.next_kind(.disembargo);
            defer m.deinit();
            const d = try (try m.get_root(rpc.wire.Message)).get_disembargo();
            try y.send_disembargo(io, .{ .receiver_loopback = .{ .target = at, .id = d.get_context().get_sender_loopback() } });
        }
    }
    var reflected: u32 = 0;
    while (reflected < 2 * p) {
        var m = try z.raw.next_kind(.disembargo);
        m.deinit();
        reflected += 1;
    }
}

test "disembargoes behind two forwarding peers are reflected" {
    for (drivers) |driver| try test_reflections_behind_two_peers(driver);
}

/// Posts a shutdown the first time the vat wakes: another task's, landing
/// right after an attach's `.open`.
const ShutdownOnWake = struct {
    vat: *rpc.Vat,
    io: Io,
    fired: bool = false,

    fn wake(ctx: *anyopaque) void {
        const h: *ShutdownOnWake = @ptrCast(@alignCast(ctx));
        if (h.fired) return;
        h.fired = true;
        rpc.IoDriver.shutdown(h.vat, h.io);
    }
};

// A std.Io attach whose connection task cannot start gives the stream
// back to its caller, who closes it: a shutdown the actor applies while
// the session is open must not hang it up after that.
test "a failed attach racing a shutdown leaves the stream to its caller" {
    const io = testing.io;
    for (0..200) |_| {
        var vat: rpc.Vat = undefined;
        try vat.init(testing.allocator, io, Pair.options);
        defer vat.deinit();
        var limited: Io.Threaded = .init(testing.allocator, .{ .concurrent_limit = .nothing });
        defer limited.deinit();
        var hook: ShutdownOnWake = .{ .vat = &vat, .io = io };
        vat.wake = .{ .ctx = &hook, .function = ShutdownOnWake.wake };
        const a, const b = try loopback(io);
        defer a.close(io);
        var connections: Io.Group = .init;
        var actor = try io.concurrent(rpc.IoDriver.run, .{&vat});
        const result = rpc.IoDriver.attach(&vat, limited.io(), &connections, b);
        vat.wake = null;
        b.close(io);
        actor.await(io) catch {};
        try testing.expectError(error.Overloaded, result);
    }
}

fn test_attach_or_refuse(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    try node.start(io, driver, options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    _ = try node.attach(io, &connections, b);
    // An idle peer holds the one session: the next is refused at once.
    const c, const d = try loopback(io);
    defer c.close(io);
    const refused = switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.attach_or_refuse(&node.vat, io, &connections, d, .{}),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.attach_or_refuse(io, d, .{}) else unreachable,
    };
    try testing.expectError(error.Overloaded, refused);
    d.close(io);
    // Over a transport too, before any handshake: a client that sends
    // nothing would hold the refusal up until it goes.
    const g, const h = try loopback(io);
    defer g.close(io);
    var hang_up = try io.concurrent(hang_up_later, .{ io, g });
    const server: rpc.Transport = .{ .websocket = .server };
    const refused_over = switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.attach_or_refuse(&node.vat, io, &connections, h, server),
        .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.attach_or_refuse(io, h, server) else unreachable,
    };
    hang_up.cancel(io);
    h.close(io);
    try testing.expectError(error.Overloaded, refused_over);
    try testing.expectEqual(2, (try node.vat.metrics(io)).sessions_refused);
    // Once the idle peer goes, its session is free again.
    a.close(io);
    for (0..5000) |_| {
        const e, const f = try loopback(io);
        defer e.close(io);
        const attached = switch (driver) {
            .io, .websocket, .tls, .wss => rpc.IoDriver.attach_or_refuse(&node.vat, io, &connections, f, .{}),
            .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) node.uring.attach_or_refuse(io, f, .{}) else unreachable,
        };
        if (attached) |_| return else |err| {
            try testing.expectEqual(error.Overloaded, err);
            f.close(io);
        }
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.SessionNeverFreed;
}

/// Hangs `stream` up after a second, unless canceled first.
fn hang_up_later(io: Io, stream: Io.net.Stream) void {
    io.sleep(.fromSeconds(1), .awake) catch return;
    stream.shutdown(io, .both) catch {};
}

test "attach_or_refuse refuses while every session is open" {
    for (drivers) |driver| try test_attach_or_refuse(driver);
}

/// A bootstrap made while every question is out waits for one, as a call
/// does, where rpc.c++ sends it whatever else is in flight: it is not
/// broken for want of a question.
fn test_bootstrap_waits_for_a_question(driver: Driver, hang_up: bool) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 2;
    var raw: Raw = undefined;
    try raw.init_options(io, driver, null, options);
    defer raw.deinit(io);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const client: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer client.raw.release(io);
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
    var promises: [2]rpc.Promise(TestInterface.Methods.foo) = undefined;
    var questions: [2]u32 = undefined;
    for (&promises, &questions) |*p, *q| {
        p.* = try send_now(try client.foo(io), io);
        q.* = try raw.next_call();
    }
    const again: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
    defer again.raw.release(io);
    var call = try send_now(try again.foo(io), io);
    defer call.deinit(io);
    _ = try raw.node.vat.sync(io);
    try testing.expect(call.failure() == null);
    if (hang_up) {
        try raw.stream.shutdown(io, .both);
        try testing.expectError(error.Disconnected, call.wait(io));
        for (&promises) |*p| p.deinit(io);
        return;
    }
    for (questions) |q| try raw.send_return_caps(io, &minter, q, &.{});
    for (&promises) |*p| {
        _ = try p.wait(io);
        p.deinit(io);
    }
    try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 1 });
    try raw.send_return_caps(io, &minter, try raw.next_call(), &.{});
    _ = try call.wait(io);
}

test "a bootstrap waits for a free question" {
    for (drivers) |driver| for ([_]bool{ false, true }) |hang_up| {
        try test_bootstrap_waits_for_a_question(driver, hang_up);
    };
}

/// Answers `foo` at once with 16 KiB of results.
const BigFoo = struct {
    pub const partial = true;

    pub fn foo(_: *BigFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        const text: [16 * 1024]u8 = @splat('x');
        try (try call.results()).set_x(&text);
    }
};

/// A peer sends many more calls than the vat has slots in one write, and
/// reads the replies only after the vat's writer blocked on it: a call
/// counts toward `calls_max` until its `Return` is written, so the replies
/// waiting for the writer hold a session's share of slots at most, and
/// every call gets its results. So does a peer that half-closes after its
/// calls, while the vat holds them back.
fn test_burst_to_a_slow_reader(driver: Driver, half_close: bool) !void {
    const io = testing.io;
    var impl: BigFoo = .{};
    var raw: Raw = undefined;
    try raw.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer raw.deinit(io);
    const target = try raw.bootstrap_export(io);
    // About 3 MiB of replies, past what the connection buffers.
    const n = 3 * rpc.Vat.slots_count(Pair.options);
    try send_foo_burst(&raw, io, 1, n, target);
    if (half_close) try raw.stream.shutdown(io, .send);
    try io.sleep(.fromMilliseconds(200), .awake);
    for (0..n) |_| {
        var m = try raw.next_kind(.@"return");
        defer m.deinit();
        const ret = try (try m.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.results, ret.which());
    }
}

test "a burst of calls to a slow reader gets every result" {
    for (drivers) |driver| for ([_]bool{ false, true }) |half_close| {
        try test_burst_to_a_slow_reader(driver, half_close);
    };
}

/// Sends `n` calls to `foo` on `cap`, keeping `window` in flight, and
/// checks each one's results.
fn call_big_foos(io: Io, cap: TestInterface.Client, n: u32, window: u32) !void {
    var promises: [64]rpc.Promise(TestInterface.Methods.foo) = undefined;
    assert(window <= promises.len);
    var sent: u32 = 0;
    var done: u32 = 0;
    errdefer for (done..sent) |i| promises[i % window].deinit(io);
    while (done < n) {
        if (sent < n and sent - done < window) {
            promises[sent % window] = try send_now(try cap.foo(io), io);
            sent += 1;
            continue;
        }
        const p = &promises[done % window];
        defer p.deinit(io);
        done += 1;
        const response = try p.wait(io);
        try testing.expectEqual(16 * 1024, (try (try response.results()).get_x()).len);
    }
}

/// Two vats call each other at once, with more calls than either has
/// questions and replies larger than the connection buffers: neither
/// holds back reading the other, as each counts the other's calls no
/// higher than the other's own questions, so they never stall.
fn test_vats_bursting_at_each_other(driver: Driver) !void {
    const io = testing.io;
    var impls: [2]BigFoo = .{ .{}, .{} };
    var nodes: [2]Node = undefined;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    for (&nodes, &impls, 0..) |*node, *impl, i| {
        var options = Pair.options;
        options.bootstrap = rpc.Server.of(TestInterface, impl);
        node.start(io, driver, options, &actors) catch |err| {
            for (nodes[0..i]) |*n| n.stop(io);
            actors.cancel(io);
            for (nodes[0..i]) |*n| n.deinit();
            return err;
        };
    }
    defer {
        for (&nodes) |*node| node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        for (&nodes) |*node| node.deinit();
    }
    const a, const b = try loopback(io);
    const sessions = [2]u16{
        try nodes[0].attach(io, &connections, a),
        try nodes[1].attach(io, &connections, b),
    };
    var caps: [2]TestInterface.Client = undefined;
    for (&caps, &nodes, sessions) |*cap, *node, session| {
        cap.* = .{ .raw = try node.vat.bootstrap(io, session) };
    }
    defer for (caps) |cap| cap.raw.release(io);
    const window = 2 * Pair.options.calls_max;
    var other = try io.concurrent(call_big_foos, .{ io, caps[1], 400, window });
    defer _ = other.cancel(io) catch {};
    try call_big_foos(io, caps[0], 400, window);
    try other.await(io);
}

test "two vats bursting large replies at each other do not stall" {
    for (drivers) |driver| try test_vats_bursting_at_each_other(driver);
}

/// Holds every `foo` call, and ends them with no results, so their
/// `Return`s take no slot. Once `stall` is set, the next call instead holds
/// the actor for 100 ms and returns.
const HoldFoo = struct {
    held: [16]rpc.Deferred(TestInterface.Methods.foo) = undefined,
    count: u32 = 0,
    mutex: Io.Mutex = .init,
    /// The next call holds the actor until `unstall`, and sets `stalled`.
    stall: std.atomic.Value(bool) = .init(false),
    stalled: std.atomic.Value(bool) = .init(false),
    unstall: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn foo(self: *HoldFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if (self.stall.swap(false, .acq_rel)) {
            self.stalled.store(true, .release);
            while (!self.unstall.load(.acquire)) testing.io.sleep(.fromMilliseconds(1), .awake) catch {};
            return;
        }
        self.mutex.lockUncancelable(testing.io);
        defer self.mutex.unlock(testing.io);
        self.held[self.count] = call.defer_return();
        self.count += 1;
    }

    fn end(self: *HoldFoo, io: Io, n: u32) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        assert(n <= self.count);
        self.count -= n;
        for (self.held[self.count..][0..n]) |*d| d.finish(io);
    }
};

/// Holds the actor in a session's `open`, once armed, until the test lets
/// it go, then ends `foo`'s calls left: the window grows before the actor
/// takes the frames read meanwhile.
const HoldActor = struct {
    io: Io,
    foo: *HoldFoo,
    armed: std.atomic.Value(bool) = .init(false),
    entered: std.atomic.Value(bool) = .init(false),
    go: std.atomic.Value(bool) = .init(false),

    fn call(context: *anyopaque, event: rpc.SessionEvent) void {
        const self: *HoldActor = @ptrCast(@alignCast(context));
        if (event.event != .open or !self.armed.swap(false, .acq_rel)) return;
        self.entered.store(true, .release);
        while (!self.go.load(.acquire)) self.io.sleep(.fromMilliseconds(1), .awake) catch {};
        self.foo.end(self.io, self.foo.count);
    }
};

/// A std.Io reader that waits on a small read window is woken once the
/// window grows: its frames are not left unread for want of the wake at
/// the end of a half the actor counts against the larger window. The first
/// frame it read holds the actor, and that take ends no half, so only the
/// wake when the window grows lets the reader read the rest meanwhile.
fn test_reader_woken_when_window_grows(driver: Driver) !void {
    const io = testing.io;
    var foo: HoldFoo = .{};
    var hold: HoldActor = .{ .io = io, .foo = &foo };
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    options.on_session = .{ .context = &hold, .call = HoldActor.call };
    var raw: Raw = undefined;
    raw.actors = .init;
    raw.connections = .init;
    raw.frames_sent = 0;
    raw.bytes_sent = 0;
    options.bootstrap = rpc.Server.of(TestInterface, &foo);
    try raw.node.start(io, driver, options, &raw.actors);
    const vat = &raw.node.vat;
    // At `slots_min` two open sessions read ahead 2 frames, too few to tell
    // a reader that looks at its window again from one that does not: the
    // vat reads ahead as without `slots_max`, set before any reader starts.
    vat.read_slots = null;
    raw.connect(io) catch |err| {
        raw.stop(io);
        return err;
    };
    defer raw.deinit(io);
    const s = &vat.sessions[raw.session];
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const target = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    // Calls in flight shrink the window to 2, and the actor's half to 1.
    const cap = 1 + (options.slots_max.? - options.sessions_max) / 2;
    const calls = cap - 2;
    for (1..calls + 1) |q| try send_foo(&raw, io, &minter, @intCast(q), target);
    while ((try vat.sync(io)).deferred < calls) try io.sleep(.fromMilliseconds(1), .awake);
    // Two end: the window is 4, the half still 1.
    foo.end(io, 2);
    while ((try vat.sync(io)).deferred > calls - 2) try io.sleep(.fromMilliseconds(1), .awake);
    while ((try vat.metrics(io)).queued_messages > 0) try io.sleep(.fromMilliseconds(1), .awake);
    try testing.expectEqual(4, s.window.load(.acquire));
    // One more frame taken ends the half: the next is 2.
    var release: capnp.MessageBuilder = try .init(testing.allocator);
    defer release.deinit();
    (try (try release.init_root(rpc.wire.Message)).init_release()).set_id(5);
    try raw.send_message(io, &release);
    const before: u64 = 2 + calls + 1;
    while ((try vat.session_usage(io, raw.session)).messages_in < before) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try testing.expectEqual(2, s.gate.half_left);
    // The actor waits in another session's `open` while the reader reads
    // a window of frames and waits.
    defer foo.unstall.store(true, .release);
    hold.armed.store(true, .release);
    const other, const vat_end = try loopback(io);
    defer other.close(io);
    _ = try raw.node.attach(io, &raw.connections, vat_end);
    while (!hold.entered.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    foo.stall.store(true, .release);
    try send_foo(&raw, io, &minter, calls + 1, target);
    for (0..7) |_| try raw.send_message(io, &release);
    while (!s.gate.waiting.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    const posted = s.gate.posted.load(.acquire);
    try testing.expectEqual(4, posted -% s.gate.taken.load(.acquire));
    // The hook ends the calls left, so the window grows, then the actor
    // takes the stalling call: the reader reads on while it waits. Their
    // `Return`s, unwritten a while, may keep the window below 8 then.
    hold.go.store(true, .release);
    while (!foo.stalled.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    for (0..2000) |_| {
        if (s.gate.posted.load(.acquire) != posted) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.ReaderNotWoken;
    foo.unstall.store(true, .release);
    try raw.send_bootstrap(io, calls + 2);
    const frames: u64 = before + 8 + 1;
    for (0..2000) |_| {
        if ((try vat.session_usage(io, raw.session)).messages_in == frames) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.ReaderNotWoken;
}

test "a std.Io reader waiting on a small read window is woken once it grows" {
    for (drivers) |driver| switch (driver) {
        .io => try test_reader_woken_when_window_grows(driver),
        else => {},
    };
}

/// With `slots_max` set, a std.Io reader reads ahead only the frames the
/// slots leave once each session holds its read slot and `calls_max`
/// results: frames read ahead, each in a slot, do not take the slots the
/// results of calls already read need.
fn test_read_ahead_fits_the_slots(driver: Driver) !void {
    const io = testing.io;
    var foo: HoldFoo = .{};
    var hold: HoldActor = .{ .io = io, .foo = &foo };
    var options = Pair.options;
    // 3 slots for each session past its read slot and its results.
    options.slots_max = options.sessions_max * (options.calls_max + 1 + 3);
    options.on_session = .{ .context = &hold, .call = HoldActor.call };
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &foo), options);
    defer raw.deinit(io);
    const s = &raw.node.vat.sessions[raw.session];
    _ = try raw.bootstrap_export(io);
    // The actor waits in another session's `open` while the reader reads.
    defer hold.go.store(true, .release);
    hold.armed.store(true, .release);
    const other, const vat_end = try loopback(io);
    defer other.close(io);
    _ = try raw.node.attach(io, &raw.connections, vat_end);
    while (!hold.entered.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    var release: capnp.MessageBuilder = try .init(testing.allocator);
    defer release.deinit();
    (try (try release.init_root(rpc.wire.Message)).init_release()).set_id(5);
    for (0..options.calls_max) |_| try raw.send_message(io, &release);
    while (!s.gate.waiting.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    try testing.expectEqual(3, s.gate.posted.load(.acquire) -% s.gate.taken.load(.acquire));
    hold.go.store(true, .release);
    try raw.send_bootstrap(io, 1);
    const frames: u64 = 1 + options.calls_max + 1;
    for (0..2000) |_| {
        if ((try raw.node.vat.session_usage(io, raw.session)).messages_in == frames) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.ReaderNotWoken;
}

/// A std.Io reader's window is sized by the sessions open: at
/// `sessions_max * (calls_max + 2)` slots, one peer alone reads ahead
/// `calls_max` frames, not the 2 that `sessions_max` of them share, once
/// the others closed.
fn test_read_ahead_one_session(driver: Driver) !void {
    const io = testing.io;
    var foo: HoldFoo = .{};
    var options = Pair.options;
    options.slots_max = options.sessions_max * (options.calls_max + 2);
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(TestInterface, &foo), options);
    defer raw.deinit(io);
    // The window shrinks while the others are open, and grows back once
    // they close.
    const other, const vat_end = try loopback(io);
    _ = try raw.node.attach(io, &raw.connections, vat_end);
    while ((try raw.node.vat.sync(io)).sessions < 2) try io.sleep(.fromMilliseconds(1), .awake);
    try testing.expectEqual(2, raw.node.vat.window_max.load(.acquire));
    other.close(io);
    while ((try raw.node.vat.sync(io)).sessions > 1) try io.sleep(.fromMilliseconds(1), .awake);
    const s = &raw.node.vat.sessions[raw.session];
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const target = try raw.bootstrap_export(io);
    try raw.send_finish(io, 0, false);
    // The first call holds the actor while the reader reads on.
    foo.stall.store(true, .release);
    defer foo.unstall.store(true, .release);
    try send_foo(&raw, io, &minter, 1, target);
    // Sent once the actor took every frame before them: a reader that
    // waits with frames still to take resumes only at half its window.
    while (!foo.stalled.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    var release: capnp.MessageBuilder = try .init(testing.allocator);
    defer release.deinit();
    (try (try release.init_root(rpc.wire.Message)).init_release()).set_id(5);
    for (0..2 * options.calls_max) |_| try raw.send_message(io, &release);
    while (!s.gate.waiting.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
    try testing.expectEqual(
        options.calls_max,
        s.gate.posted.load(.acquire) -% s.gate.taken.load(.acquire),
    );
}

test "a std.Io reader alone reads ahead as many frames as the slots leave it" {
    for (drivers) |driver| switch (driver) {
        .io => try test_read_ahead_one_session(driver),
        else => {},
    };
}

test "with slots_max set, a std.Io reader reads ahead only what the slots leave" {
    for (drivers) |driver| switch (driver) {
        .io => try test_read_ahead_fits_the_slots(driver),
        else => {},
    };
}

/// A call's cap table fails midway once the session's nodes run out: the
/// call fails, and every capability the peer exported in it comes back,
/// those read before the failure and those after it, each by a `Release`,
/// as `rpc.c++` imports and releases each.
fn test_cap_table_failing_midway(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    // Five nodes for the session.
    options.caps_max = 1;
    options.calls_max = 2;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{
            .{ .sender_hosted = 6 },
            .{ .receiver_answer = 0 },
            .{ .receiver_answer = 0 },
            .{ .receiver_answer = 0 },
            .{ .receiver_answer = 0 },
            .{ .receiver_answer = 0 },
            .{ .sender_hosted = 7 },
        },
    });
    // Releases come before the probe's `Return`.
    try r.raw.send_bootstrap(io, 50);
    var released = [_]u32{ 0, 0 };
    var failed = false;
    while (try r.raw.next()) |m| {
        var msg = m;
        defer msg.deinit();
        const root = try msg.get_root(rpc.wire.Message);
        switch (root.which()) {
            .release => {
                const rel = try root.get_release();
                if (rel.get_id() == 6) released[0] += rel.get_reference_count();
                if (rel.get_id() == 7) released[1] += rel.get_reference_count();
            },
            .@"return" => {
                const ret = try root.get_return();
                if (ret.get_answer_id() == 1) {
                    failed = ret.which() == .exception and !ret.get_release_param_caps();
                }
                if (ret.get_answer_id() == 50) break;
            },
            .abort => return error.Aborted,
            else => {},
        }
    }
    try testing.expect(failed);
    try testing.expectEqual([_]u32{ 1, 1 }, released);
}

test "a call whose cap table fails midway gives back each of the peer's capabilities" {
    for (drivers) |driver| try test_cap_table_failing_midway(driver);
}

/// A peer that reads everything sends calls carrying many new capabilities
/// while the vat's import table is full: each refused import costs a
/// `Release`, and they fit the session's records, so it is not aborted.
fn test_refused_imports_fit_the_records(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 8;
    options.caps_max = 4;
    options.caps_per_message_max = 64;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    var caps: [64]@typeInfo(@FieldType(CallSpec, "caps")).pointer.child = undefined;
    const burst = 2 * options.calls_max;
    {
        cork(r.raw.stream, true);
        defer cork(r.raw.stream, false);
        for (0..burst) |k| {
            for (&caps, 0..) |*c, i| c.* = .{ .sender_hosted = @intCast(1000 * (k + 1) + i) };
            try r.call(io, .{
                .question = @intCast(10 + k),
                .target = 0,
                .interface_id = MoreStuff.type_id,
                .method_id = MoreStuff.Methods.echo.id,
                .caps = &caps,
            });
        }
    }
    try r.raw.send_bootstrap(io, 999);
    while (try r.raw.next()) |m| {
        var msg = m;
        defer msg.deinit();
        const root = try msg.get_root(rpc.wire.Message);
        switch (root.which()) {
            .abort => return error.Aborted,
            .@"return" => if ((try root.get_return()).get_answer_id() == 999) return,
            else => {},
        }
    }
    return error.ConnectionClosed;
}

test "refused imports' Releases fit a session's records" {
    for (drivers) |driver| try test_refused_imports_fit_the_records(driver);
}

/// A session's record counters wrap after 2^32 records, about 12 hours of
/// 100,000 calls a second. Across the wrap, records still go back to the
/// pool in the order they were put, each once: the test starts the counters
/// just short of it, then queues a burst of refused imports' Releases.
fn test_records_wrap(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 1;
    options.calls_max = 5;
    options.caps_max = 9;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, options);
    defer r.deinit(io);
    const vat = &r.raw.node.vat;
    const s = &vat.sessions[r.raw.session];
    _ = try r.raw.sync(io, 0);
    _ = try vat.metrics(io);
    try testing.expectEqual(s.records_put, s.records_reclaimed);
    const start = std.math.maxInt(u32) - 2;
    s.records_put = start;
    s.records_reclaimed = start;
    s.records_done.store(start, .release);
    var caps: [64]@typeInfo(@FieldType(CallSpec, "caps")).pointer.child = undefined;
    for (0..4) |k| {
        for (&caps, 0..) |*c, i| c.* = .{ .sender_hosted = @intCast(1000 * (k + 1) + i) };
        try r.call(io, .{
            .question = @intCast(10 + k),
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &caps,
        });
    }
    try r.raw.send_bootstrap(io, 999);
    var reply = try r.raw.next_return(999);
    reply.deinit();
    _ = try r.raw.sync(io, 0);
    while ((try vat.metrics(io)).queued_messages > 0) try io.sleep(.fromMilliseconds(1), .awake);
    try testing.expectEqual(s.records_free.len, s.records_free_count);
    const seen = try testing.allocator.alloc(bool, s.records_free.len);
    defer testing.allocator.free(seen);
    @memset(seen, false);
    for (s.records_free[0..s.records_free_count]) |at| {
        try testing.expect(!seen[at]);
        seen[at] = true;
    }
}

test "a session's records go back once each across their counters' wrap" {
    for (drivers) |driver| try test_records_wrap(driver);
}

/// Answers `foo` with a copy of results built in another message, or,
/// for `i` 124, defers it.
const CopyingFoo = struct {
    deferred: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *CopyingFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        const params = try call.params();
        if (!params.get_j()) return error.Failed;
        if (params.get_i() == 124) {
            self.deferred = call.defer_return();
            return;
        }
        var results: Built(TestInterface.Methods.foo.Results) = undefined;
        try results.init("copied");
        defer results.deinit();
        try call.set_results(results.root);
    }
};

/// A struct of type `T` built in its own message, with `x` set, read back.
fn Built(comptime T: type) type {
    return struct {
        mb: capnp.MessageBuilder,
        reader: capnp.MessageReader,
        segments: [1][]const u8,
        root: T.Reader,

        fn init(self: *@This(), x: []const u8) !void {
            self.mb = try capnp.MessageBuilder.init(testing.allocator);
            errdefer self.mb.deinit();
            try (try self.mb.init_root(T)).set_x(x);
            self.segments = .{self.mb.segment(0)};
            self.reader = try capnp.MessageReader.init(&self.segments, .{});
            self.root = try self.reader.get_root(T);
        }

        fn deinit(self: *@This()) void {
            self.mb.deinit();
        }
    };
}

// A request's params and a call's results, from a method or a task, can be
// set to a copy of a struct read elsewhere, as forwarding them needs.
test "params and results set from another message" {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, .io, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: CopyingFoo = .{};
    const client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    defer client.raw.release(io);
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    const built = try mb.init_root(TestInterface.Methods.foo.Params);
    built.set_j(true);
    const segments = [_][]const u8{mb.segment(0)};
    var reader = try capnp.MessageReader.init(&segments, .{});
    for ([_]u32{ 123, 124 }) |i| {
        built.set_i(i);
        var request = try client.foo(io);
        try request.set_params(try reader.get_root(TestInterface.Methods.foo.Params));
        var promise = try request.send(io);
        defer promise.deinit(io);
        if (i == 124) {
            while ((try node.vat.sync(io)).deferred == 0) try io.sleep(.fromMilliseconds(1), .awake);
            var results: Built(TestInterface.Methods.foo.Results) = undefined;
            try results.init("copied");
            defer results.deinit();
            var d = impl.deferred.?;
            try d.set_results(io, results.root);
            d.finish(io);
        }
        const response = try promise.wait(io);
        try testing.expectEqualStrings("copied", try (try response.results()).get_x());
    }
}

/// Calls itself again from each call until the vat closes, and keeps the
/// promise of the last call it sent.
const KeepLastCaller = struct {
    io: Io,
    me: TestInterface.Client = .{ .raw = .{} },
    last: ?rpc.Promise(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *KeepLastCaller, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        var request = try self.me.foo(self.io);
        const promise = request.send(self.io) catch |err| {
            request.deinit(self.io);
            return err;
        };
        if (self.last) |*old| old.deinit(self.io);
        self.last = promise;
    }
};

/// Sends one call to `relay`, then shuts the vat down, from one method:
/// both posts go to `later`, and the relay's own post lands behind the
/// shutdown, so only the close's drain applies it.
const Stopper = struct {
    io: Io,
    vat: *rpc.Vat,
    relay: TestInterface.Client = .{ .raw = .{} },

    pub const partial = true;

    pub fn foo(self: *Stopper, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        var request = try self.relay.foo(self.io);
        var promise = request.send(self.io) catch |err| {
            request.deinit(self.io);
            return err;
        };
        promise.deinit(self.io);
        // Both drivers' shutdown posts `.shutdown`.
        rpc.IoDriver.shutdown(self.vat, self.io);
    }
};

/// Forwards each call to `next`, from the method: one more generation of
/// posts in `later`.
const Hop = struct {
    io: Io,
    next: TestInterface.Client = .{ .raw = .{} },

    pub const partial = true;

    pub fn foo(self: *Hop, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        var request = try self.next.foo(self.io);
        var promise = request.send(self.io) catch |err| {
            request.deinit(self.io);
            return err;
        };
        promise.deinit(self.io);
    }
};

// a call posted to `later` that is still there when the
// inbox closes must be applied, and fail; dropped, its promise never settles.
test "a call a method posted before shutdown still settles" {
    for (drivers) |driver| {
        const io = testing.io;
        var node: Node = undefined;
        var actors: Io.Group = .init;
        try node.start(io, driver, Pair.options, &actors);
        defer {
            actors.cancel(io);
            node.deinit();
        }
        var relay: KeepLastCaller = .{ .io = io };
        relay.me = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &relay)) };
        var stopper: Stopper = .{ .io = io, .vat = &node.vat, .relay = relay.me };
        const stop_client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &stopper)) };
        // Two hops first, so that the shutdown applies in the driver's own
        // `apply_later` after a batch, not in `apply`'s.
        var hop2: Hop = .{ .io = io, .next = stop_client };
        const hop2_client: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &hop2)) };
        var hop1: Hop = .{ .io = io, .next = hop2_client };
        const front: TestInterface.Client = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &hop1)) };
        var first = try send_now(try front.foo(io), io);
        try actors.await(io);
        _ = first.wait(io) catch {};
        first.deinit(io);
        var last = relay.last orelse return error.NoCallSent;
        defer last.deinit(io);
        wait_bounded(io, &last) catch |err| {
            std.debug.print("{t}: the relay's posted call never settled\n", .{driver});
            return err;
        };
        front.raw.release(io);
        hop2_client.raw.release(io);
        stop_client.raw.release(io);
        relay.me.raw.release(io);
    }
}

/// Calls itself again from each call until `left` reaches zero, then sets
/// `done`. Every call after the first is posted from a method, to `later`.
const ChainCaller = struct {
    io: Io,
    me: TestInterface.Client = .{ .raw = .{} },
    left: std.atomic.Value(u32) = .init(16),
    done: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn foo(self: *ChainCaller, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        if (self.left.fetchSub(1, .monotonic) == 1) return self.done.store(true, .release);
        var request = try self.me.foo(self.io);
        var promise = request.send(self.io) catch |err| {
            request.deinit(self.io);
            return err;
        };
        promise.deinit(self.io);
    }
};

// Kills L02 to L05: the drivers must not sleep, or spin without applying,
// while `later` holds commands and nothing else posts to the inbox.
test "a chain of method posts settles without other inbox traffic" {
    for (drivers) |driver| {
        const io = testing.io;
        var node: Node = undefined;
        var actors: Io.Group = .init;
        try node.start(io, driver, Pair.options, &actors);
        defer {
            node.stop(io);
            actors.cancel(io);
            node.deinit();
        }
        var impl: ChainCaller = .{ .io = io };
        impl.me = .{ .raw = try node.vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
        defer impl.me.raw.release(io);
        var first = try send_now(try impl.me.foo(io), io);
        try wait_bounded(io, &first);
        first.deinit(io);
        // Nothing posts to the inbox from here on.
        if (!try done_soon(io, &impl.done)) {
            std.debug.print("{t}: chain stalled with {d} calls left\n", .{ driver, impl.left.load(.monotonic) });
            return error.ChainStalled;
        }
    }
}

/// Answers every call at once with empty results.
const EmptyAnswer = struct {
    fn server(self: *EmptyAnswer) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        _ = ptr;
        _ = ctx;
    }
};

/// Sends a call to `inner`, makes a pipeline client on it while it is
/// pending, and ends with a tail call to that client.
const OtherPipelineTail = struct {
    vat: *rpc.Vat,
    inner: rpc.Client,
    pending: ?rpc.Vat.RawPromise = null,
    pipe: rpc.Client = .{},

    fn server(self: *OtherPipelineTail) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *OtherPipelineTail = @ptrCast(@alignCast(ptr));
        const io = self.vat.io;
        const p = try (try self.vat.request_start(io, self.inner, 1, 0)).send(io);
        self.pending = p;
        self.pipe = try self.vat.pipeline_client(io, p.handle, .{});
        ctx.tail_call(try ctx.tail_request(self.pipe, 1, 0));
    }
};

// Kills E05: `deliver` links the pipeline for the tail call, then the
// `.link` the method posted must skip it; linked twice, it trips
// `pipeline_link`'s assertion.
test "a tail call to a pipeline on another pending call settles" {
    for (drivers) |driver| {
        const io = testing.io;
        var node: Node = undefined;
        var actors: Io.Group = .init;
        try node.start(io, driver, Pair.options, &actors);
        defer {
            node.stop(io);
            actors.cancel(io);
            node.deinit();
        }
        // An unresolved promise: the inner call stays pending until the
        // `.link` the method posted has been applied.
        const pr = try rpc.new_promise(TestInterface.Client, &node.vat);
        const inner = pr.client.raw;
        defer inner.release(io);
        var impl: OtherPipelineTail = .{ .vat = &node.vat, .inner = inner };
        const cap = try node.vat.local_client(io, impl.server());
        defer cap.release(io);
        var promise: struct { raw: rpc.Vat.RawPromise } = .{
            .raw = try (try node.vat.request_start(io, cap, 1, 0)).send(io),
        };
        defer promise.raw.deinit(io);
        defer impl.pipe.release(io);
        defer if (impl.pending) |p| p.deinit(io);
        _ = try node.vat.sync(io);
        _ = try node.vat.sync(io);
        pr.resolver.reject(io, .init(.failed, "probe"));
        try wait_bounded(io, &promise);
        _ = promise.raw.wait(io) catch {};
    }
}

// Kills B01: a bootstrap waiting behind a call must not go out with that
// call when one question frees: it would make calls_max + 1 questions.
test "a bootstrap behind a waiting call waits for its own question" {
    for (drivers) |driver| {
        const io = testing.io;
        var options = Pair.options;
        options.sessions_max = 1;
        options.calls_max = 2;
        var raw: Raw = undefined;
        try raw.init_options(io, driver, null, options);
        defer raw.deinit(io);
        var minter: Minter = undefined;
        try minter.init(io);
        defer minter.deinit();
        const client: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
        defer client.raw.release(io);
        try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 0 });
        var promises: [3]rpc.Promise(TestInterface.Methods.foo) = undefined;
        var questions: [2]u32 = undefined;
        for (&promises, 0..) |*p, i| {
            p.* = try send_now(try client.foo(io), io);
            if (i < 2) questions[i] = try raw.next_call();
        }
        // The third call waits for a question, and the bootstrap behind it.
        const again: TestInterface.Client = .{ .raw = try raw.node.vat.bootstrap(io, raw.session) };
        defer again.raw.release(io);
        const before = (try raw.node.vat.sync(io)).frames_sent;
        try raw.send_return_caps(io, &minter, questions[0], &.{});
        _ = try promises[0].wait(io);
        promises[0].deinit(io);
        const third = try raw.next_call();
        const after = (try raw.node.vat.sync(io)).frames_sent;
        // The third call and the first call's Finish; a Bootstrap too would
        // be a third question.
        if (after - before != 2) {
            std.debug.print("{t}: {d} frames after one Return\n", .{ driver, after - before });
            return error.TooManyQuestions;
        }
        try raw.send_return_caps(io, &minter, questions[1], &.{});
        try raw.send_return_caps(io, &minter, third, &.{});
        for (promises[1..]) |*p| {
            _ = try p.wait(io);
            p.deinit(io);
        }
        try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_hosted = 1 });
    }
}

/// Asks `local_server` about `target` from a method, and keeps the answer.
const AskLocalServer = struct {
    vat: *rpc.Vat,
    target: rpc.Client,
    outcome: ?(rpc.Error!?rpc.Server) = null,

    fn server(self: *AskLocalServer) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        _ = ctx;
        const self: *AskLocalServer = @ptrCast(@alignCast(ptr));
        self.outcome = self.vat.local_server(self.vat.io, self.target);
    }
};

// Kills X05: from a method, `local_server` on a promise not yet resolved
// fails `Overloaded`, where a task would wait; it must not say "not local".
test "local_server from a method on an unresolved promise fails Overloaded" {
    for (drivers) |driver| {
        const io = testing.io;
        var node: Node = undefined;
        var actors: Io.Group = .init;
        try node.start(io, driver, Pair.options, &actors);
        defer {
            node.stop(io);
            actors.cancel(io);
            node.deinit();
        }
        const pr = try rpc.new_promise(TestInterface.Client, &node.vat);
        defer pr.client.raw.release(io);
        var impl: AskLocalServer = .{ .vat = &node.vat, .target = pr.client.raw };
        const cap = try node.vat.local_client(io, impl.server());
        defer cap.release(io);
        var promise: struct { raw: rpc.Vat.RawPromise } = .{
            .raw = try (try node.vat.request_start(io, cap, 1, 0)).send(io),
        };
        defer promise.raw.deinit(io);
        try wait_bounded(io, &promise);
        try testing.expectError(error.Overloaded, impl.outcome.?);
        pr.resolver.reject(io, .init(.failed, "probe"));
    }
}

// Kills R05: options too large for `u32` indexes fail `init` before it
// allocates, not because an allocation of hundreds of GiB fails. They
// tripped an assertion once, undefined in fast builds.
test "options too large fail init before any allocation" {
    const io = testing.io;
    const too_large = [_]rpc.Options{
        .{ .sessions_max = 58831, .calls_max = 10429 },
        .{ .sessions_max = 1, .calls_max = 65535, .caps_per_message_max = 65535 },
    };
    for (too_large) |options| {
        var failing: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = 0 });
        var vat: rpc.Vat = undefined;
        try testing.expectError(error.OutOfMemory, vat.init(failing.allocator(), io, options));
        try testing.expect(!failing.has_induced_failure);
    }
}

// Kills S03: the same as "a peer's stream failure does not break a local
// server it resolves to", with the Resolve before the failure, so the
// window's call ends after its node already leads to the local server.
test "a peer's stream failure after a resolve to a local server stays remote" {
    for (drivers) |driver| {
        const io = testing.io;
        var options = Pair.options;
        options.sessions_max = 2;
        var sink: DeferFoo = .{ .hold = false };
        var raw: Raw = undefined;
        try raw.init_options(io, driver, rpc.Server.of(TestInterface, &sink), options);
        defer raw.deinit(io);
        var minter: Minter = undefined;
        try minter.init(io);
        defer minter.deinit();
        const vat = &raw.node.vat;
        const boot = try raw.bootstrap_export(io);
        const client: Streaming.Client = .{ .raw = try vat.bootstrap(io, raw.session) };
        defer client.raw.release(io);
        try raw.send_return_cap(io, &minter, try raw.next_bootstrap(), .{ .sender_promise = 5 });
        _ = try raw.sync(io, 0);
        var request = try client.do_stream_i(io);
        (try request.params()).set_i(1);
        try request.send_stream(io);
        const q = try raw.next_call();
        try raw.send_resolve(io, 5, .{ .receiver_hosted = boot });
        _ = try raw.sync(io, 0);
        try send_return_exception(&raw, io, q);
        _ = try raw.sync(io, 0);
        try raw.send_call(io, &minter, .{ .question = 41, .target = boot, .interface_id = TestInterface.type_id, .method_id = TestInterface.Methods.foo.id });
        var m = try raw.next_return(41);
        defer m.deinit();
        const ret = try (try m.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(.results, ret.which());
        const index = vat.bootstrap_client;
        const local: TestInterface.Client = .{ .raw = .{ .vat = vat, .index = index, .generation = vat.clients[index].generation } };
        var p = try send_now(try local.raw.dup().request(io, TestInterface.Methods.foo), io);
        defer p.deinit(io);
        local.raw.release(io);
        _ = try p.wait(io);
        try raw.send_finish(io, 41, false);
    }
}

/// Defers its return, has a task end the call, waits for that task, and
/// then fails.
const TaskEndsThenFail = struct {
    io: Io,

    pub const partial = true;

    pub fn foo(self: *TaskEndsThenFail, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        var deferred = call.defer_return();
        var task = self.io.concurrent(end, .{ self.io, deferred }) catch {
            return deferred.fail(self.io, .init(.overloaded, "no task"));
        };
        task.await(self.io);
        return error.Failed;
    }

    fn end(io: Io, deferred: rpc.Deferred(TestInterface.Methods.foo)) void {
        var d = deferred;
        (d.results(io) catch unreachable).set_x("from the task") catch unreachable;
        d.finish(io);
    }
};

// The end the task posted first stands: the method's failure comes too late.
test "a deferred call a task ended before its method failed returns once" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var impl: TaskEndsThenFail = .{ .io = io };
        const client = try rpc.local(TestInterface, vat, io, &impl);
        defer client.raw.release(io);
        var promise = try send_now(try client.foo(io), io);
        defer promise.deinit(io);
        try wait_bounded(io, &promise);
        const response = try promise.wait(io);
        try testing.expectEqualStrings("from the task", try (try response.results()).get_x());
        try testing.expectEqual(0, (try vat.sync(io)).deferred);
    }
}

/// Defers `foo` and keeps the handle for the test.
const DeferKeeper = struct {
    held: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *DeferKeeper, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.held = call.defer_return();
    }
};

/// Holds the actor in `foo` until `go` is set.
const ActorGate = struct {
    in: std.atomic.Value(bool) = .init(false),
    go: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn foo(self: *ActorGate, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = call;
        self.in.store(true, .release);
        while (!self.go.load(.acquire)) std.atomic.spinLoopHint();
    }
};

// The shutdown fails and frees the deferred call before the actor reaches
// the `set_pipeline` queued behind it.
test "a deferred call's set_pipeline queued behind a shutdown is dropped" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var keeper: DeferKeeper = .{};
        var gate: ActorGate = .{};
        const k: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &keeper)) };
        defer k.raw.release(io);
        const g: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &gate)) };
        defer g.raw.release(io);
        var first = try send_now(try k.foo(io), io);
        while ((try vat.sync(io)).deferred == 0) try io.sleep(.fromMilliseconds(1), .awake);
        // Only the handle holds the call now.
        first.deinit(io);
        var d = keeper.held.?;
        _ = try d.pipeline(io);
        var held = try send_now(try g.foo(io), io);
        while (!gate.in.load(.acquire)) try io.sleep(.fromMilliseconds(1), .awake);
        // The actor is in `foo`: these two queue in this order.
        switch (driver) {
            .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(vat, io),
            .uring, .uring_websocket, .uring_tls, .uring_wss => if (builtin.os.tag == .linux) chain.nodes[0].uring.shutdown(io) else unreachable,
        }
        d.set_pipeline(io);
        gate.go.store(true, .release);
        _ = held.wait(io) catch {};
        held.deinit(io);
        d.finish(io);
    }
}

/// Runs the io_uring loop on its own thread, which it publishes for
/// signals, and keeps the loop's error.
const SignaledLoop = struct {
    driver: *rpc.UringDriver,
    tid: std.atomic.Value(i32) = .init(0),
    failure: ?anyerror = null,

    fn run(self: *SignaledLoop) void {
        self.tid.store(std.os.linux.gettid(), .release);
        self.driver.run() catch |err| {
            self.failure = err;
        };
    }

    fn ignore(_: std.posix.SIG) callconv(.c) void {}
};

// A handled signal ends the loop's wait early, with EINTR even under
// SA_RESTART: the loop must look again, not stop.
test "the io_uring loop survives a handled signal while it waits" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    const linux = std.os.linux;
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, Pair.options);
    defer vat.deinit();
    var driver: rpc.UringDriver = undefined;
    try driver.init(&vat, testing.allocator);
    defer driver.deinit();
    var loop: SignaledLoop = .{ .driver = &driver };
    const thread = try std.Thread.spawn(.{}, SignaledLoop.run, .{&loop});
    var joined = false;
    defer if (!joined) {
        driver.shutdown(io);
        thread.join();
    };
    while (loop.tid.load(.acquire) == 0) try io.sleep(.fromMilliseconds(1), .awake);
    const act: std.posix.Sigaction = .{
        .handler = .{ .handler = SignaledLoop.ignore },
        .mask = std.posix.sigemptyset(),
        .flags = std.posix.SA.RESTART,
    };
    var old: std.posix.Sigaction = undefined;
    std.posix.sigaction(.USR1, &act, &old);
    defer std.posix.sigaction(.USR1, &old, null);
    // The first wait may also submit, and return the count it submitted.
    for (0..3) |_| {
        try io.sleep(.fromMilliseconds(50), .awake);
        _ = linux.tgkill(linux.getpid(), loop.tid.load(.acquire), .USR1);
    }
    try io.sleep(.fromMilliseconds(50), .awake);
    // The loop still applies commands.
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    const client: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
    var promise = try send_now(try client.foo(io), io);
    const settled = wait_bounded(io, &promise);
    promise.deinit(io);
    client.raw.release(io);
    try settled;
    driver.shutdown(io);
    thread.join();
    joined = true;
    try testing.expectEqual(null, loop.failure);
}

/// Long polling: `foo(i = 0)` subscribes and waits; any other `foo`
/// publishes, ending every waiting subscriber from its own method.
const LongPoll = struct {
    io: Io,
    subs: [256]rpc.Deferred(TestInterface.Methods.foo) = undefined,
    subs_count: usize = 0,
    ended: usize = 0,

    pub const partial = true;

    pub fn foo(self: *LongPoll, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if ((try call.params()).get_i() == 0) {
            self.subs[self.subs_count] = call.defer_return();
            self.subs_count += 1;
            return;
        }
        for (self.subs[0..self.subs_count]) |*d| {
            const results = d.results(self.io) catch |err| {
                d.fail(self.io, .from_error(err));
                continue;
            };
            results.set_x("event") catch {};
            d.finish(self.io);
            self.ended += 1;
        }
        self.subs_count = 0;
    }

    fn subscribe(io: Io, client: TestInterface.Client) void {
        var promise = send_now(client.foo(io) catch return, io) catch return;
        _ = promise.wait(io) catch {};
        promise.deinit(io);
    }
};

// Each subscriber holds a slot; ending more of them than there are free
// slots, from a method, fails the rest `Overloaded` instead of waiting on
// the actor for a slot only it can free.
test "a method ending deferred calls fails when no slot is free" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var impl: LongPoll = .{ .io = io };
        const client: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
        defer client.raw.release(io);
        const subscribers = vat.slots.len / 2 + 1;
        try testing.expect(subscribers <= impl.subs.len);
        var group: Io.Group = .init;
        defer group.cancel(io);
        for (0..subscribers) |_| try group.concurrent(io, LongPoll.subscribe, .{ io, client });
        while ((try vat.sync(io)).deferred < subscribers) try io.sleep(.fromMilliseconds(1), .awake);
        var request = try client.foo(io);
        (try request.params()).set_i(1);
        var publish = try request.send(io);
        defer publish.deinit(io);
        try wait_bounded(io, &publish);
        _ = try publish.wait(io);
        try group.await(io);
        try testing.expect(impl.ended > 0 and impl.ended < subscribers);
        try testing.expectEqual(0, (try vat.sync(io)).deferred);
    }
}

/// Bootstraps a peer from a method and tail-calls the bootstrap client:
/// the tail call links the pipeline before the posted `.bootstrap` runs.
const BootstrapTail = struct {
    vat: *rpc.Vat,
    session: u16,
    boot: rpc.Client = .{},

    fn server(self: *BootstrapTail) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *BootstrapTail = @ptrCast(@alignCast(ptr));
        self.boot = try self.vat.bootstrap(self.vat.io, self.session);
        ctx.tail_call(try ctx.tail_request(self.boot, 1, 1));
    }
};

test "a method tail-calls a bootstrap client it made" {
    for (drivers) |driver| try test_bootstrap_tail(driver);
}

fn test_bootstrap_tail(driver: Driver) !void {
    const io = testing.io;
    const options = Pair.options;
    var remote_impl: FailZero = .{};
    var remote_options = options;
    remote_options.bootstrap = remote_impl.server();
    var actors: Io.Group = .init;
    var remote: Node = undefined;
    try remote.start(io, driver, remote_options, &actors);
    defer remote.deinit();
    var local: Node = undefined;
    try local.start(io, driver, options, &actors);
    defer local.deinit();
    var connections: Io.Group = .init;
    defer {
        local.stop(io);
        remote.stop(io);
        connections.cancel(io);
        actors.cancel(io);
    }
    const a, const b = try loopback(io);
    _ = try remote.attach(io, &connections, a);
    const session = try local.attach(io, &connections, b);
    const vat = &local.vat;
    var impl: BootstrapTail = .{ .vat = vat, .session = session };
    const cap = try vat.local_client(io, impl.server());
    defer cap.release(io);
    var promise: struct { raw: rpc.Vat.RawPromise } = .{
        .raw = try (try vat.request_start(io, cap, 1, 0)).send(io),
    };
    defer promise.raw.deinit(io);
    defer impl.boot.release(io);
    try wait_bounded(io, &promise);
    _ = try promise.raw.wait(io);
}

// `rpc.c++`'s `writeDescriptors` writes no capTable for no capabilities:
// an empty list would still cost a tag word.
test "a Call or Return without capabilities carries no capTable" {
    const io = testing.io;
    for (drivers) |driver| {
        var r: RawMoreStuff = undefined;
        try r.init(io, driver, Pair.options);
        defer r.deinit(io);
        try r.call(io, .{
            .question = 1,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.hold.id,
            .caps = &.{.{ .sender_hosted = 5 }},
        });
        var held = try r.raw.next_return(1);
        defer held.deinit();
        const ret = try (try held.get_root(rpc.wire.Message)).get_return();
        try testing.expect(!(try ret.get_results()).has_cap_table());
        // `callHeld` calls `foo` on import 5 with no capabilities.
        try r.call(io, .{
            .question = 2,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_held.id,
        });
        while (true) {
            var m = (try r.raw.next()) orelse return error.ConnectionClosed;
            defer m.deinit();
            const root = try m.get_root(rpc.wire.Message);
            if (root.which() != .call) continue;
            try testing.expect(!(try (try root.get_call()).get_params()).has_cap_table());
            break;
        }
    }
}

// An error path and a `defer` may both drop a promise.
test "a promise dropped twice is dropped once" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var count: Counter = .init(0);
        var impl: TestInterfaceImpl = .{ .call_count = &count };
        const client: TestInterface.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(TestInterface, &impl)) };
        defer client.raw.release(io);
        const before = try vat.sync(io);
        var promise = try send_now(try client.foo(io), io);
        _ = promise.wait(io) catch {};
        promise.deinit(io);
        promise.deinit(io);
        // A later call takes the freed entry, which the second drop would
        // otherwise free under it.
        var next = try send_now(try client.foo(io), io);
        defer next.deinit(io);
        _ = next.wait(io) catch {};
        try testing.expectEqual(before.promises + 1, (try vat.sync(io)).promises);
    }
}

/// Writes results, defers, keeps the handle, and fails.
const WriteDeferFail = struct {
    stale: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *WriteDeferFail, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        try (try call.results()).set_x("before");
        self.stale = call.defer_return();
        return error.Failed;
    }
};

/// Defers `echo`, keeping the handle.
const DeferEcho = struct {
    held: ?rpc.Deferred(MoreStuff.Methods.echo) = null,

    pub const partial = true;

    pub fn echo(self: *DeferEcho, call: rpc.Call(MoreStuff.Methods.echo)) rpc.Error!void {
        self.held = call.defer_return();
    }
};

/// A shutdown fails a deferred call whose task read a client from its
/// params: that client stays valid, as the handle holds the params until it
/// ends the call.
fn test_shutdown_keeps_deferred_params(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    var impl: DeferEcho = .{};
    const server: MoreStuff.Client = .{ .raw = try vat.local_client(io, rpc.Server.of(MoreStuff, &impl)) };
    defer server.raw.release(io);
    var count: Counter = .init(0);
    var passed_impl: TestInterfaceImpl = .{ .call_count = &count };
    const passed = try vat.local_client(io, rpc.Server.of(TestInterface, &passed_impl));
    var request = try server.echo(io);
    defer request.deinit(io);
    try (try request.params()).set_cap(.{ .raw = passed });
    // The params hold the only reference.
    passed.release(io);
    var promise = try request.send(io);
    defer promise.deinit(io);
    _ = try vat.sync(io);
    var deferred = impl.held.?;
    const cap = try (try deferred.params()).get_cap();
    switch (driver) {
        .io, .websocket, .tls, .wss => rpc.IoDriver.shutdown(vat, io),
        .uring, .uring_websocket, .uring_tls, .uring_wss => node.stop(io),
    }
    while (true) {
        _ = vat.sync(io) catch break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    const kept = cap.raw.dup();
    kept.release(io);
    deferred.finish(io);
}

test "a shutdown leaves a deferred call's params to its handle" {
    for (drivers) |driver| try test_shutdown_keeps_deferred_params(driver);
}

test "a handle whose method failed frees its results once and keeps its params" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var impl: WriteDeferFail = .{};
        const client = try rpc.local(TestInterface, vat, io, &impl);
        defer client.raw.release(io);
        var count: Counter = .init(0);
        var other_impl: TestInterfaceImpl = .{ .call_count = &count };
        const other = try rpc.local(TestInterface, vat, io, &other_impl);
        defer other.raw.release(io);
        const before = try vat.sync(io);
        var request = try client.foo(io);
        (try request.params()).set_i(111);
        var promise = try send_now(request, io);
        try testing.expectError(error.Failed, promise.wait(io));
        promise.deinit(io);
        // The failure ended the call; the handle still holds the results and
        // the params, and its later end frees them, once.
        try testing.expectEqual(before.slots + 2, (try vat.sync(io)).slots);
        // A slot the failure freed would go to the next call first.
        var next = try other.foo(io);
        const next_params = try next.params();
        next_params.set_i(123);
        next_params.set_j(true);
        var next_promise = try send_now(next, io);
        _ = try next_promise.wait(io);
        next_promise.deinit(io);
        var stale = impl.stale.?;
        try testing.expectEqual(111, (try stale.params()).get_i());
        stale.finish(io);
        try testing.expectEqual(before.slots, (try vat.sync(io)).slots);
    }
}

/// A handle that ends its call with a tail call gives its params back,
/// both when the tail call starts and when the method's failure ended the
/// call first.
fn test_deferred_tail_slots(comptime Impl: type, driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var far: DeferFoo = .{ .hold = false };
    const target = try rpc.local(TestInterface, &node.vat, io, &far);
    defer target.raw.release(io);
    var impl: Impl = .{};
    const client = try rpc.local(TestInterface, &node.vat, io, &impl);
    defer client.raw.release(io);
    const before = try node.vat.sync(io);
    var promise = try send_now(try client.foo(io), io);
    _ = try node.vat.sync(io);
    var request = try target.foo(io);
    defer request.deinit(io);
    impl.held.?.tail_call(io, &request);
    _ = promise.wait(io) catch {};
    promise.deinit(io);
    _ = try node.vat.sync(io);
    try testing.expectEqual(before.slots, (try node.vat.sync(io)).slots);
}

test "a deferred handle's tail call gives its params back" {
    for (drivers) |driver| {
        try test_deferred_tail_slots(KeepFoo, driver);
        try test_deferred_tail_slots(DeferThenFail, driver);
    }
}

/// Defers its first call, and the call that reuses that call's promise.
const ReusedDeferFoo = struct {
    first: ?rpc.Deferred(TestInterface.Methods.foo) = null,
    reused: ?rpc.Deferred(TestInterface.Methods.foo) = null,
    index: u32 = std.math.maxInt(u32),

    pub const partial = true;

    pub fn foo(self: *ReusedDeferFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if (self.first == null) {
            self.index = call.ctx.promise.index;
            self.first = call.defer_return();
        } else if (call.ctx.promise.index == self.index) {
            self.reused = call.defer_return();
        } else {
            try (try call.results()).set_x("plain");
        }
    }
};

/// Holds `end_deferred` between its post and its unlock until the test
/// has the promise reused.
var reuse_done: Io.Event = .unset;

fn wait_for_reuse() void {
    reuse_done.waitUncancelable(testing.io);
}

fn finish_reused_first(io: Io, d: *rpc.Deferred(TestInterface.Methods.foo)) void {
    d.finish(io);
}

fn test_deferred_end_keeps_next_tag(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    var impl: ReusedDeferFoo = .{};
    const client = try rpc.local(TestInterface, &node.vat, io, &impl);
    defer client.raw.release(io);
    var first = try send_now(try client.foo(io), io);
    _ = try node.vat.sync(io);
    reuse_done = .unset;
    rpc.Vat.test_end_posted = wait_for_reuse;
    defer rpc.Vat.test_end_posted = null;
    var finisher = try io.concurrent(finish_reused_first, .{ io, &impl.first.? });
    // The task is held after its post, before its wake: a sync wakes the
    // actor, which applies the end meanwhile.
    const entry = &node.vat.promises[first.raw.handle.index];
    while (@atomicLoad(@TypeOf(entry.state), &entry.state, .acquire) == .pending) {
        _ = try node.vat.sync(io);
    }
    _ = try first.wait(io);
    first.deinit(io);
    _ = try node.vat.sync(io);
    var reused = for (0..2 * node.vat.promises.len) |_| {
        var p = try send_now(try client.foo(io), io);
        _ = try node.vat.sync(io);
        if (impl.reused != null) break p;
        _ = try p.wait(io);
        p.deinit(io);
    } else return error.EntryNotReused;
    defer reused.deinit(io);
    reuse_done.set(io);
    finisher.await(io);
    rpc.Vat.test_end_posted = null;
    // The first call's end must not have erased the reused call's hold.
    impl.reused.?.finish(io);
    try testing.expectEqual(0, (try node.vat.sync(io)).deferred);
    _ = try reused.wait(io);
}

test "a deferred call's end leaves the next call on its promise held" {
    for (drivers) |driver| try test_deferred_end_keeps_next_tag(driver);
}

test "a pipeline set through the handle of a deferred call whose method failed is dropped" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var impl: WriteDeferFail = .{};
        const client = try rpc.local(TestInterface, vat, io, &impl);
        defer client.raw.release(io);
        const before = try vat.sync(io);
        var failed = try send_now(try client.foo(io), io);
        try testing.expectError(error.Failed, failed.wait(io));
        failed.deinit(io);
        _ = try vat.sync(io);
        var stale = impl.stale.?;
        // The failed call's promise is free, so a new call may take it.
        var other = try send_now(try client.foo(io), io);
        try testing.expectError(error.Failed, other.wait(io));
        _ = try vat.sync(io);
        _ = try stale.pipeline(io);
        stale.set_pipeline(io);
        _ = try vat.sync(io);
        stale.finish(io);
        other.deinit(io);
        impl.stale.?.finish(io);
        try testing.expectEqual(before.slots, (try vat.sync(io)).slots);
    }
}

const DeferHoldFoo = struct {
    held: ?rpc.Deferred(TestInterface.Methods.foo) = null,

    pub const partial = true;

    pub fn foo(self: *DeferHoldFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        self.held = call.defer_return();
    }
};

test "a pipeline set through a handle after its finish is dropped" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var impl: DeferHoldFoo = .{};
        const client = try rpc.local(TestInterface, vat, io, &impl);
        defer client.raw.release(io);
        const before = try vat.sync(io);
        var promise = try send_now(try client.foo(io), io);
        while ((try vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
        var d = impl.held.?;
        d.finish(io);
        _ = try promise.wait(io);
        promise.deinit(io);
        _ = try d.pipeline(io);
        d.set_pipeline(io);
        try testing.expectEqual(before.slots, (try vat.sync(io)).slots);
    }
}

fn test_pipelined_chain_walks_little(driver: Driver) !void {
    const io = testing.io;
    const n = 64;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    try node.start(io, driver, .{
        .sessions_max = 1,
        .calls_max = n,
        .message_bytes_max = 16 * 1024,
        .caps_max = 16,
    }, &actors);
    defer {
        node.stop(io);
        actors.cancel(io);
        node.deinit();
    }
    const vat = &node.vat;
    const promise = try rpc.new_promise(MoreStuff.Client, vat);
    defer promise.client.raw.release(io);
    var promises: [n]rpc.Promise(MoreStuff.Methods.echo) = undefined;
    var c = promise.client.raw.dup();
    _ = try vat.sync(io);
    rpc.Vat.test_walk_steps.store(0, .monotonic);
    // Each call waits on the one before, down to the unresolved promise.
    for (&promises) |*p| {
        p.* = try send_now(try c.request(io, MoreStuff.Methods.echo), io);
        const next = try p.pipeline().get_cap(io);
        c.release(io);
        c = next.raw;
    }
    _ = try vat.sync(io);
    const steps = rpc.Vat.test_walk_steps.load(.monotonic);
    c.release(io);
    promise.resolver.reject(io, .init(.failed, "done"));
    for (&promises) |*p| {
        _ = p.wait(io) catch {};
        p.deinit(io);
    }
    // A walk per call to the chain's root would take n(n-1)/2 = 2016.
    try testing.expect(steps < 4 * n);
}

test "a chain of pipelined local calls is not walked once per call" {
    for (drivers) |driver| try test_pipelined_chain_walks_little(driver);
}

/// Gives out the capability it was given.
const CapGiver = struct {
    cap: rpc.Client = .{},

    pub const partial = true;

    pub fn get_held(self: *CapGiver, call: rpc.Call(MoreStuff.Methods.get_held)) rpc.Error!void {
        try (try call.results()).set_cap(.{ .raw = self.cap });
    }
};

/// A call whose params name its own answer gets a broken capability, as in
/// `rpc.c++`, which reads them before it records the answer. A pipeline
/// there would put the call's own answer on the walk of each call of a
/// chain, so every call would walk the whole chain.
fn test_self_answer_chain_walks_little(driver: Driver) !void {
    const io = testing.io;
    const n = 64;
    var impl: CapGiver = .{};
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(MoreStuff, &impl), .{
        .sessions_max = 1,
        .calls_max = n + 2,
        .caps_max = 16,
        .message_bytes_max = 16 * 1024,
    });
    defer raw.deinit(io);
    const promise = try rpc.new_promise(TestInterface.Client, &raw.node.vat);
    impl.cap = promise.client.raw;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const boot = try raw.bootstrap_export(io);
    try raw.send_call(io, &minter, .{
        .question = 1,
        .target = boot,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_held.id,
    });
    const id = blk: {
        var reply = try raw.next_return(1);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        break :blk (try (try ret.get_results()).get_cap_table()).get(0).get_sender_promise();
    };
    _ = try raw.sync(io, 0);
    rpc.Vat.test_walk_steps.store(0, .monotonic);
    // Each call waits on the one before, down to the unresolved promise.
    for (2..n + 2) |q| {
        try raw.send_call(io, &minter, .{
            .question = @intCast(q),
            .target = id,
            .interface_id = TestInterface.type_id,
            .method_id = TestInterface.Methods.foo.id,
            .caps = &.{.{ .receiver_answer = @intCast(q) }},
            .promised = if (q == 2) null else @intCast(q - 1),
        });
    }
    _ = try raw.sync(io, 0);
    const steps = rpc.Vat.test_walk_steps.load(.monotonic);
    promise.resolver.reject(io, .init(.failed, "done"));
    _ = try raw.sync(io, 0);
    // A walk per call to the chain's root would take n(n-1)/2 = 2016.
    try testing.expect(steps < 4 * n);
}

test "a chain of calls whose params name their own answers is not walked once per call" {
    for (drivers) |driver| try test_self_answer_chain_walks_little(driver);
}

fn finish_later(io: Io, d: *rpc.Deferred(TestInterface.Methods.foo)) void {
    io.sleep(.fromMilliseconds(30), .awake) catch {};
    d.finish(io);
}

test "one long wait does not keep the waiter spin off" {
    const io = testing.io;
    for (drivers) |driver| {
        var chain: Chain = .{};
        defer chain.deinit(io);
        const vat = try chain.add(io, driver, null);
        var impl: DeferHoldFoo = .{};
        const client = try rpc.local(TestInterface, vat, io, &impl);
        defer client.raw.release(io);
        var promise = try send_now(try client.foo(io), io);
        defer promise.deinit(io);
        while ((try vat.sync(io)).deferred < 1) try io.sleep(.fromMilliseconds(1), .awake);
        var finisher = try io.concurrent(finish_later, .{ io, &impl.held.? });
        _ = try promise.wait(io);
        finisher.await(io);
        // A 30 ms wait counts as no more than twice the spin's bound.
        try testing.expect(vat.wait_ns.load(.monotonic) <= 200 * std.time.ns_per_us);
    }
}

/// Declares `release` and `partial` as an interface's methods would.
const MethodNamedRelease = struct {
    pub fn foo(_: *MethodNamedRelease, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        try (try call.results()).set_x("foo");
    }
    pub fn bar(_: *MethodNamedRelease, _: rpc.Call(TestInterface.Methods.bar)) rpc.Error!void {}
    pub fn baz(_: *MethodNamedRelease, _: rpc.Call(TestInterface.Methods.baz)) rpc.Error!void {}
    pub fn release(_: *MethodNamedRelease, _: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {}
    pub fn partial(_: *MethodNamedRelease, _: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {}
};

test "an impl with methods named release and partial is served" {
    var impl: MethodNamedRelease = .{};
    const server = rpc.Server.of(TestInterface, &impl);
    try testing.expect(server.vtable.release == null);
}

/// Keeps `foo`'s `Call` past its method, and checks it in `bar`, whose
/// context lives at the same address.
const KeepsCall = struct {
    kept: ?rpc.Call(TestInterface.Methods.foo) = null,
    kept_running: ?bool = null,

    pub const partial = true;

    pub fn foo(self: *KeepsCall, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        assert(call.running());
        self.kept = call;
    }

    pub fn bar(self: *KeepsCall, call: rpc.Call(TestInterface.Methods.bar)) rpc.Error!void {
        assert(call.running());
        self.kept_running = self.kept.?.running();
    }
};

test "a Call kept past its method is not running in a later method" {
    const io = testing.io;
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, Pair.options);
    defer vat.deinit();
    var actors: Io.Group = .init;
    defer actors.cancel(io);
    try actors.concurrent(io, rpc.IoDriver.run, .{&vat});
    defer rpc.IoDriver.shutdown(&vat, io);
    var impl: KeepsCall = .{};
    const client = try rpc.local(TestInterface, &vat, io, &impl);
    defer client.raw.release(io);
    inline for (.{ "foo", "bar" }) |name| {
        var request = try @field(TestInterface.Client, name)(client, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        _ = try promise.wait(io);
    }
    try testing.expectEqual(false, impl.kept_running.?);
}

/// Keeps its call's context, and checks it from its release hook, which
/// runs on the actor outside any method.
const CtxKeeper = struct {
    kept: ?*const rpc.Vat.CallContext = null,
    inside: bool = false,
    after: ?bool = null,

    fn server(self: *CtxKeeper) rpc.Server {
        return .{ .ptr = self, .vtable = &.{ .dispatch = dispatch, .release = release } };
    }

    fn dispatch(ptr: *anyopaque, ctx: *rpc.Vat.CallContext) rpc.Error!void {
        const self: *CtxKeeper = @ptrCast(@alignCast(ptr));
        self.kept = ctx;
        self.inside = ctx.running();
    }

    /// `running` reads no memory through the context, gone by now.
    fn release(ptr: *anyopaque) void {
        const self: *CtxKeeper = @ptrCast(@alignCast(ptr));
        self.after = self.kept.?.running();
    }
};

test "a call context runs only while its method does" {
    for (drivers) |driver| {
        const io = testing.io;
        var node: Node = undefined;
        var actors: Io.Group = .init;
        try node.start(io, driver, Pair.options, &actors);
        defer {
            node.stop(io);
            actors.cancel(io);
            node.deinit();
        }
        var keeper: CtxKeeper = .{};
        const cap = try node.vat.local_client(io, keeper.server());
        var promise = try (try node.vat.request_start(io, cap, 1, 0)).send(io);
        _ = try node.vat.sync(io);
        promise.deinit(io);
        cap.release(io);
        _ = try node.vat.sync(io);
        try testing.expect(keeper.inside);
        try testing.expectEqual(false, keeper.after.?);
    }
}

/// A hook that only signals, through a pointer, needs no mutable impl.
const ConstHook = struct {
    released: *bool,

    pub const partial = true;

    pub fn release(self: *const ConstHook) void {
        self.released.* = true;
    }
};

test "a release hook may take *const" {
    var released = false;
    var impl: ConstHook = .{ .released = &released };
    const server = rpc.Server.of(TestInterface, &impl);
    server.vtable.release.?(server.ptr);
    try testing.expect(released);
}

/// A promise the vat exports to two sessions resolves: each must hear of
/// it, not only the first `export_resolved` finds.
fn test_resolve_to_two_sessions(driver: Driver) !void {
    const io = testing.io;
    var a: RawMoreStuff = undefined;
    var options = Pair.options;
    options.sessions_max = 3;
    try a.init(io, driver, options);
    defer a.deinit(io);
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 7 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    const b = try a.second(io);
    defer a.second_end(io, b);
    const c = try a.second(io);
    defer a.second_end(io, c);
    const bootstrap_b = try b.bootstrap_export(io);
    _ = try get_held_promise(b, io, &a.minter, bootstrap_b, 1);
    const bootstrap_c = try c.bootstrap_export(io);
    _ = try get_held_promise(c, io, &a.minter, bootstrap_c, 1);
    try a.raw.send_resolve(io, 7, .{ .sender_hosted = 8 });
    var rb = try b.next_kind(.resolve);
    rb.deinit();
    // B heard, so the actor ran `export_resolved` for every session, and
    // C's Resolve went out before the probe Bootstrap reaches the vat.
    try c.send_bootstrap(io, 5);
    while (true) {
        var m = (try c.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .resolve) break;
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == 5) {
            return error.SecondSessionNeverHeardResolve;
        }
    }
}

test "a promise exported to two sessions resolves for both" {
    for (drivers) |driver| try test_resolve_to_two_sessions(driver);
}

/// `call_held` on a promise of the peer, which the peer then resolves to
/// that call's own answer. `foo` must go out from the method, as from
/// `callHeld` in `test-util.c++`, before the vat reads the `Resolve`: sent
/// later, by the task that finishes the call, it went to the resolution and
/// waited for the answer, which waited for it, and the task never ended,
/// even once the peer was gone.
fn test_call_held_resolved_to_its_own_answer(driver: Driver) !void {
    const io = testing.io;
    var r: RawMoreStuff = undefined;
    try r.init(io, driver, Pair.options);
    defer r.deinit(io);
    // Tasks that call through `expect_foo` run only after the `Resolve`.
    var gate: Io.Event = .unset;
    expect_foo_gate = &gate;
    defer expect_foo_gate = null;
    try r.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 11 }},
    });
    var held = try r.raw.next_return(1);
    held.deinit();
    try r.raw.send_finish(io, 1, false);
    try r.call(io, .{
        .question = 2,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.call_held.id,
    });
    // `foo` reaches promise 11 before the `Return` of a probe sent after
    // `call_held`.
    try r.raw.send_bootstrap(io, 3);
    while (true) {
        var m = (try r.raw.next()) orelse return error.ConnectionClosed;
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() == .call) {
            const target = try (try root.get_call()).get_target();
            try testing.expectEqual(.imported_cap, target.which());
            try testing.expectEqual(11, target.get_imported_cap());
            break;
        }
        if (root.which() == .@"return" and (try root.get_return()).get_answer_id() == 3) {
            return error.FooSentAfterTheMethod;
        }
    }
    try r.raw.send_resolve(io, 11, .{ .receiver_answer = 2 });
    _ = try r.raw.sync(io, 1);
    gate.set(io);
    // `foo` fails with the connection, and so does `call_held`.
    try expect_freed_on_disconnect(io, &r);
}

test "call_held on a promise resolved to its own answer" {
    for (drivers) |driver| try test_call_held_resolved_to_its_own_answer(driver);
}

// WebSocket, as C++'s WebSocketMessageStream frames RPC.

const ws = rpc.websocket;

test "both drivers take rpc.Transport" {
    try testing.expect(rpc.Transport == rpc.IoDriver.Transport);
    if (builtin.os.tag != .linux) return;
    const attach_over = @typeInfo(@TypeOf(rpc.UringDriver.attach_over)).@"fn";
    try testing.expect(rpc.Transport == attach_over.param_types[3].?);
}

test "accept_key matches RFC 6455's example" {
    try testing.expectEqualStrings(
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
        &ws.accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
    );
}

test "a masked frame reads back as written, at each length encoding" {
    const mask: [4]u8 = .{ 0x37, 0xfa, 0x21, 0x3d };
    for ([_]usize{ 0, 5, 125, 126, 65535, 65536 }) |n| {
        const payload = try testing.allocator.alloc(u8, n);
        defer testing.allocator.free(payload);
        for (payload, 0..) |*b, i| b.* = @truncate(i *% 31);
        var sink: Io.Writer.Allocating = .init(testing.allocator);
        defer sink.deinit();
        try ws.write_frame(&sink.writer, .binary, payload, mask);
        var in: Io.Reader = .fixed(sink.written());
        const header = try ws.read_header(&in, .server);
        try testing.expect(header.fin);
        try testing.expectEqual(ws.Opcode.binary, header.opcode);
        try testing.expectEqual(@as(u64, n), header.len);
        const got = try in.take(n);
        ws.apply_mask(got, header.mask.?, 0);
        try testing.expectEqualSlices(u8, payload, got);
    }
}

test "a masked frame goes through a writer without a buffer" {
    const mask: [4]u8 = .{ 0x37, 0xfa, 0x21, 0x3d };
    var payload: [1000]u8 = undefined;
    for (&payload, 0..) |*b, i| b.* = @truncate(i *% 31);
    var bytes: [ws.header_bytes_max + payload.len]u8 = undefined;
    var sink: Io.Writer = .fixed(&bytes);
    var unbuffered: Io.Writer.Hashed(std.hash.Crc32) = .initHasher(&sink, .init(), &.{});
    try ws.write_frame(&unbuffered.writer, .binary, &payload, mask);
    var in: Io.Reader = .fixed(sink.buffered());
    const header = try ws.read_header(&in, .server);
    try testing.expectEqual(@as(u64, payload.len), header.len);
    const got = try in.take(payload.len);
    ws.apply_mask(got, header.mask.?, 0);
    try testing.expectEqualSlices(u8, &payload, got);
}

test "RFC 6455's unmasked and masked Hello frames" {
    var in: Io.Reader = .fixed(&.{ 0x81, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f });
    const plain = try ws.read_header(&in, .client);
    try testing.expectEqual(ws.Opcode.text, plain.opcode);
    try testing.expectEqualStrings("Hello", try in.take(5));

    var masked_bytes = [_]u8{ 0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58 };
    var masked_in: Io.Reader = .fixed(&masked_bytes);
    const masked = try ws.read_header(&masked_in, .server);
    const payload = try masked_in.take(5);
    ws.apply_mask(payload, masked.mask.?, 0);
    try testing.expectEqualStrings("Hello", payload);
}

test "a server refuses an unmasked frame and a client a masked one" {
    var unmasked: Io.Reader = .fixed(&.{ 0x82, 0x00 });
    try testing.expectError(error.ProtocolError, ws.read_header(&unmasked, .server));
    var masked: Io.Reader = .fixed(&.{ 0x82, 0x80, 0, 0, 0, 0 });
    try testing.expectError(error.ProtocolError, ws.read_header(&masked, .client));
}

test "a control frame over 125 bytes or fragmented is refused" {
    var long: Io.Reader = .fixed(&.{ 0x89, 126, 0, 126 });
    try testing.expectError(error.ProtocolError, ws.read_header(&long, .client));
    var fragmented: Io.Reader = .fixed(&.{ 0x09, 0 });
    try testing.expectError(error.ProtocolError, ws.read_header(&fragmented, .client));
}

test "a client and a server complete the handshake" {
    const key = ws.client_key("the sample nonce".*);
    var request: Io.Writer.Allocating = .init(testing.allocator);
    defer request.deinit();
    try ws.write_request(&request.writer, "h", "/", key);
    var request_in: Io.Reader = .fixed(request.written());
    var response: Io.Writer.Allocating = .init(testing.allocator);
    defer response.deinit();
    try ws.accept(&request_in, &response.writer);
    var response_in: Io.Reader = .fixed(response.written());
    try ws.read_response(&response_in, key);
    // An answer to another key is refused.
    var other_in: Io.Reader = .fixed(response.written());
    try testing.expectError(error.HandshakeFailed, ws.read_response(&other_in, ws.client_key(@splat(0))));
}

test "a client refuses an answer that does not upgrade to WebSocket" {
    const key = ws.client_key("the sample nonce".*);
    const accept = ws.accept_key(&key);
    const answers = .{
        "HTTP/1.1 200 OK\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {s}\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: {s}\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: h2c\r\nSec-WebSocket-Accept: {s}\r\n\r\n",
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nbad\r\n" ++
            "Sec-WebSocket-Accept: {s}\r\n\r\n",
        // Cut short before the blank line that ends it.
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {s}\r\n",
    };
    var buffer: [256]u8 = undefined;
    inline for (answers) |answer| {
        var in: Io.Reader = .fixed(try std.fmt.bufPrint(&buffer, answer, .{accept}));
        try testing.expectError(error.HandshakeFailed, ws.read_response(&in, key));
    }
    // Header names and the upgrade's value in any case are fine.
    const fine = "HTTP/1.1 101 Switching Protocols\r\nUPGRADE: WebSocket\r\n" ++
        "sec-websocket-accept: {s}\r\n\r\n";
    var in: Io.Reader = .fixed(try std.fmt.bufPrint(&buffer, fine, .{accept}));
    try ws.read_response(&in, key);
}

test "a server refuses a request that does not upgrade to WebSocket" {
    const requests = [_][]const u8{
        "GET / HTTP/1.1\r\nHost: h\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n",
        // No `Sec-WebSocket-Key`.
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Version: 13\r\n\r\n",
        // RFC 6455 4.2.1: no `Connection: Upgrade`, or a key that is not 16
        // bytes in base64.
        "GET / HTTP/1.1\r\nHost: h\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: keep-alive\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: key\r\nSec-WebSocket-Version: 13\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZSE=\r\nSec-WebSocket-Version: 13\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ!!\r\nSec-WebSocket-Version: 13\r\n\r\n",
        // 16 bytes by its length, with a character outside base64.
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25j!Q==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        // A token that only contains "upgrade".
        "GET / HTTP/1.1\r\nHost: h\r\nConnection: x-upgraded\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
    };
    for (requests) |request| {
        var in: Io.Reader = .fixed(request);
        var out: Io.Writer.Allocating = .init(testing.allocator);
        defer out.deinit();
        try testing.expectError(error.HandshakeFailed, ws.accept(&in, &out.writer));
    }
    // `Connection` is a list of tokens, in any case. KJ's own client sends
    // no `Host` unless its caller sets one, so none is needed.
    var in: Io.Reader = .fixed("GET / HTTP/1.1\r\nConnection: keep-alive, UPGRADE\r\n" ++
        "Upgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" ++
        "Sec-WebSocket-Version: 13\r\n\r\n");
    var out: Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try ws.accept(&in, &out.writer);
    try testing.expect(std.mem.indexOf(u8, out.written(), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") != null);
    // `Connection` may repeat, as HTTP joins it, and either may name it.
    const rest = "Upgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" ++
        "Sec-WebSocket-Version: 13\r\n\r\n";
    const repeated = [_][]const u8{
        "GET / HTTP/1.1\r\nConnection: keep-alive\r\nConnection: Upgrade\r\n" ++ rest,
        "GET / HTTP/1.1\r\nConnection: Upgrade\r\nConnection: keep-alive\r\n" ++ rest,
    };
    for (repeated) |request| {
        var in_repeated: Io.Reader = .fixed(request);
        out.clearRetainingCapacity();
        try ws.accept(&in_repeated, &out.writer);
    }
}

test "a frame with reserved bits, a reserved opcode or a length of 2^63 is refused" {
    const frames = [_][]const u8{
        &.{ 0xc2, 0x80, 0, 0, 0, 0 },
        &.{ 0x83, 0x80, 0, 0, 0, 0 },
        &.{ 0x82, 0xff, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 },
    };
    for (frames) |frame| {
        var in: Io.Reader = .fixed(frame);
        try testing.expectError(error.ProtocolError, ws.read_header(&in, .server));
    }
}

test "a client refuses an answer of another status or with a header twice, as C++" {
    const key = ws.client_key("the sample nonce".*);
    const accept = "Sec-WebSocket-Accept: " ++ ws.accept_key(&key) ++ "\r\n";
    const answers = [_][]const u8{
        "HTTP/1.1 1010 Switching Protocols\r\nUpgrade: websocket\r\n" ++ accept ++ "\r\n",
        // C++ joins the two values, which then match nothing.
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n" ++
            "Sec-WebSocket-Accept: AAAAAAAAAAAAAAAAAAAAAAAAAAA=\r\n" ++ accept ++ "\r\n",
        "HTTP/1.1 101\r\nUpgrade: websocket\r\nUpgrade: websocket\r\n" ++ accept ++ "\r\n",
    };
    for (answers) |answer| {
        var in: Io.Reader = .fixed(answer);
        try testing.expectError(error.HandshakeFailed, ws.read_response(&in, key));
    }
    var in: Io.Reader = .fixed("HTTP/1.1 101\r\nUpgrade: websocket\r\n" ++ accept ++ "\r\n");
    try ws.read_response(&in, key);
}

/// A reader that, as TLS's, adds what it reads a record at a time, and
/// only into room for the whole record: where TLS's would fail an
/// assertion, it fails reading.
const RecordReader = struct {
    interface: Io.Reader,
    data: []const u8,

    const record_bytes = 16 * 1024;

    fn init(buffer: []u8, data: []const u8) RecordReader {
        return .{
            .interface = .{
                .vtable = &.{ .stream = stream, .readVec = read_vec },
                .buffer = buffer,
                .seek = 0,
                .end = 0,
            },
            .data = data,
        };
    }

    fn stream(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        _ = w;
        _ = limit;
        return fill(r);
    }

    fn read_vec(r: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        _ = data;
        return fill(r);
    }

    fn fill(r: *Io.Reader) Io.Reader.Error!usize {
        const reader: *RecordReader = @alignCast(@fieldParentPtr("interface", r));
        if (reader.data.len == 0) return error.EndOfStream;
        const n = @min(record_bytes, reader.data.len);
        if (r.buffer.len - r.end < n) {
            const held = r.buffered();
            @memmove(r.buffer[0..held.len], held);
            r.seek = 0;
            r.end = held.len;
        }
        if (r.buffer.len - r.end < n) return error.ReadFailed;
        @memcpy(r.buffer[r.end..][0..n], reader.data[0..n]);
        r.end += n;
        reader.data = reader.data[n..];
        return 0;
    }
};

test "a WebSocket handshake over TLS's reader skips a long line but refuses a long head" {
    // As `Link`'s buffer for TLS: what is read ahead, and room for a record.
    var buffer: [rpc.IoDriver.read_buffer_bytes + std.crypto.tls.Client.min_buffer_len]u8 = undefined;
    const long: [40000]u8 = @splat('a');
    const key = ws.client_key("the sample nonce".*);
    var answer: RecordReader = .init(&buffer, "HTTP/1.1 101 " ++ long ++ "\r\n\r\n");
    try testing.expectError(error.HandshakeFailed, ws.read_response(&answer.interface, key));

    const request = "GET / HTTP/1.1\r\nHost: h\r\nX-Long: " ++ long ++ "\r\n" ++
        "Upgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    var in: RecordReader = .init(&buffer, request);
    var out: Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    // A long line within the head is skipped, as KJ's server takes it.
    try ws.accept(&in.interface, &out.writer);

    const longer: [ws.head_bytes_max]u8 = @splat('a');
    const too_long = "GET / HTTP/1.1\r\nX-Long: " ++ longer ++ "\r\n\r\n";
    var in_long: RecordReader = .init(&buffer, too_long);
    out.clearRetainingCapacity();
    try testing.expectError(error.HandshakeFailed, ws.accept(&in_long.interface, &out.writer));
}

test "a client refuses an answer whose head goes on past head_bytes_max" {
    const key = ws.client_key("the sample nonce".*);
    var answer: Io.Writer.Allocating = .init(testing.allocator);
    defer answer.deinit();
    try answer.writer.writeAll("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n");
    // Short lines, each within the bound of a line.
    while (answer.written().len <= ws.head_bytes_max) try answer.writer.writeAll("X: y\r\n");
    try answer.writer.writeAll("Sec-WebSocket-Accept: " ++ ws.accept_key(&key) ++ "\r\n\r\n");
    var in: Io.Reader = .fixed(answer.written());
    try testing.expectError(error.HandshakeFailed, ws.read_response(&in, key));
}

test "a client writes no request for a host or path that would break its lines" {
    const key = ws.client_key(@splat(0));
    const cases = [_]struct { []const u8, []const u8 }{
        .{ "h\r\nX-Injected: 1", "/" },
        .{ "h", "/ HTTP/1.1\r\nX-Injected: 1\r\n\r\nGET /" },
        .{ "", "/" },
        .{ "h", "rpc" },
        .{ "h", "" },
        .{ "h h", "/" },
    };
    for (cases) |case| {
        var out: Io.Writer.Allocating = .init(testing.allocator);
        defer out.deinit();
        const result = ws.write_request(&out.writer, case[0], case[1], key);
        try testing.expectError(error.HandshakeFailed, result);
        try testing.expectEqual(0, out.written().len);
    }
}

// std.http's head parser took these as whole heads, and its header
// iterator then failed on them: a client crashed the server.
test "a server refuses an upgrade head that does not end in a blank line" {
    const requests = [_][]const u8{
        "GET  HTTP/1.1\r\nTde\r\na\r\n",
        "GET / HTTP/1.1\r\nx\r\n",
        "GET / HTTP/1.1\r\nUpgrade: websocket\r\n\n\r\n",
    };
    for (requests) |request| {
        var in: Io.Reader = .fixed(request);
        var out: Io.Writer.Allocating = .init(testing.allocator);
        defer out.deinit();
        try testing.expectError(error.HandshakeFailed, ws.accept(&in, &out.writer));
        try testing.expectEqual(0, out.written().len);
    }
}

test "a server refuses an upgrade to another WebSocket version, as C++" {
    const head = "GET / HTTP/1.1\r\nHost: h\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n";
    const requests = [_][]const u8{
        head ++ "\r\n",
        head ++ "Sec-WebSocket-Version: 8\r\n\r\n",
        head ++ "Sec-WebSocket-Version: 13\r\nSec-WebSocket-Version: 13\r\n\r\n",
    };
    for (requests) |request| {
        var in: Io.Reader = .fixed(request);
        var out: Io.Writer.Allocating = .init(testing.allocator);
        defer out.deinit();
        try testing.expectError(error.HandshakeFailed, ws.accept(&in, &out.writer));
    }
}

/// Tests of a `Pair` alone, which the drivers of other transports join
/// over them.
const pair_tests = .{
    test_basic,
    test_pipelining,
    test_large_messages,
    test_release,
    test_retainandrelease,
    test_embargo,
    test_embargo_error,
    test_promise_resolve,
    test_method_throws_exception,
    test_dropping_capability_during_call,
    test_tail_call_cancel,
    test_cancel,
    test_streaming_over_rpc,
    test_streaming_survives_dropped_client,
    test_shutdown_ends_writers,
    test_pool_wait_at_shutdown,
};

test "calls run over WebSocket" {
    for (ws_drivers) |driver| inline for (pair_tests) |run| try run(driver);
}

test "calls run over TLS, and WebSocket over TLS" {
    const tls_drivers: []const Driver = if (builtin.os.tag == .linux)
        &.{ .tls, .wss, .uring_tls, .uring_wss }
    else
        &.{ .tls, .wss };
    for (tls_drivers) |driver| inline for (pair_tests) |run| try run(driver);
}

/// A hand-driven WebSocket client of a vat's server end.
const WsPeer = struct {
    node: Node,
    actors: Io.Group = .init,
    connections: Io.Group = .init,
    stream: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    read_buffer: [4096]u8,
    write_buffer: [4096]u8,
    /// The vat's session for this connection.
    session: u16,

    fn init(peer: *WsPeer, io: Io, driver: Driver, bootstrap: rpc.Server) !void {
        peer.actors = .init;
        peer.connections = .init;
        var options = Pair.options;
        options.bootstrap = bootstrap;
        try peer.node.start(io, driver, options, &peer.actors);
        errdefer {
            peer.node.stop(io);
            peer.connections.cancel(io);
            peer.actors.cancel(io);
            peer.node.deinit();
        }
        const a, const b = try loopback(io);
        peer.stream = a;
        peer.reader = a.reader(io, &peer.read_buffer);
        // The request goes first: on io_uring, `attach_over` waits for it.
        var w = a.writer(io, &peer.write_buffer);
        const key = ws.client_key("0123456789abcdef".*);
        try ws.write_request(&w.interface, "localhost", "/rpc", key);
        try w.interface.flush();
        const transport: rpc.IoDriver.Transport = .{ .websocket = .server };
        peer.session = try peer.node.attach_over(io, &peer.connections, b, transport);
        try ws.read_response(&peer.reader.interface, key);
    }

    fn deinit(peer: *WsPeer, io: Io) void {
        peer.stream.close(io);
        peer.node.stop(io);
        peer.connections.cancel(io);
        peer.actors.cancel(io);
        peer.node.deinit();
    }

    /// Sends one masked frame, with `fin` as given.
    fn send(peer: *WsPeer, io: Io, fin: bool, opcode: ws.Opcode, payload: []const u8) !void {
        const mask: [4]u8 = .{ 1, 2, 3, 4 };
        var w = peer.stream.writer(io, &peer.write_buffer);
        const first: u8 = @as(u8, if (fin) 0x80 else 0) | @backingInt(opcode);
        if (payload.len < 126) {
            try w.interface.writeAll(&.{ first, 0x80 | @as(u8, @intCast(payload.len)) });
        } else {
            const len: u16 = @intCast(payload.len);
            try w.interface.writeAll(&.{ first, 0x80 | 126, @intCast(len >> 8), @truncate(len) });
        }
        try w.interface.writeAll(&mask);
        for (payload, 0..) |b, i| try w.interface.writeByte(b ^ mask[i % 4]);
        try w.interface.flush();
    }

    /// The next frame from the vat, which a server must not mask.
    fn next(peer: *WsPeer) !struct { ws.Opcode, []u8 } {
        const r = &peer.reader.interface;
        const header = try ws.read_header(r, .client);
        return .{ header.opcode, try r.take(@intCast(header.len)) };
    }

    /// Whether the vat sent a close, after any messages such as an
    /// `Abort`, and then hung up.
    fn closed(peer: *WsPeer) !bool {
        while (true) {
            const opcode, _ = try peer.next();
            if (opcode == .close) break;
            if (opcode != .binary) return false;
        }
        _ = peer.reader.interface.takeByte() catch |err| return err == error.EndOfStream;
        return false;
    }
};

fn test_ws_fragments_and_ping(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    defer bytes.deinit();
    try capnp.write_message(&bytes.writer, &msg);
    const frame = bytes.written();
    // A ping between the fragments of one message, as RFC 6455 allows.
    try peer.send(io, false, .binary, frame[0..5]);
    try peer.send(io, true, .ping, "hi");
    try peer.send(io, true, .continuation, frame[5..]);

    const pong, const echo = try peer.next();
    try testing.expectEqual(ws.Opcode.pong, pong);
    try testing.expectEqualStrings("hi", echo);
    const binary, const payload = try peer.next();
    try testing.expectEqual(ws.Opcode.binary, binary);
    var in: Io.Reader = .fixed(payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    defer reply.deinit();
    // A message unmasked wrong would be refused, with an `Abort`.
    const root = try reply.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
    try testing.expectEqual(0, (try root.get_return()).get_answer_id());
    // The whole message is the frame: nothing follows it.
    try testing.expectEqual(0, in.bufferedLen());

    // A close ends the connection, with a close back, as C++'s `end`.
    try peer.send(io, true, .close, "");
    try testing.expect(try peer.closed());
}

fn test_ws_refuses_text(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    try peer.send(io, true, .text, "hello");
    // The connection fails as C++'s `WebSocketMessageStream` fails it.
    const opcode, const payload = try peer.next();
    try testing.expectEqual(ws.Opcode.binary, opcode);
    var in: Io.Reader = .fixed(payload);
    var abort = try capnp.read_message(testing.allocator, &in, .{});
    defer abort.deinit();
    const exception = try (try abort.get_root(rpc.wire.Message)).get_abort();
    try testing.expectEqual(.failed, exception.get_type());
    try testing.expectEqualStrings(
        "Unexpected websocket text message; expected only binary messages.",
        try exception.get_reason(),
    );
    try testing.expect(try peer.closed());
}

/// The vat's next frame is an `Abort` for `reason`, then it closes.
fn expect_ws_abort(peer: *WsPeer, reason: []const u8) !void {
    const opcode, const payload = try peer.next();
    try testing.expectEqual(ws.Opcode.binary, opcode);
    var in: Io.Reader = .fixed(payload);
    var abort = try capnp.read_message(testing.allocator, &in, .{});
    defer abort.deinit();
    const root = try abort.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.abort, root.which());
    try testing.expectEqualStrings(reason, try (try root.get_abort()).get_reason());
    try testing.expect(try peer.closed());
}

/// Frames that break a message's rules end the stream, and a message too
/// large or too small for what it holds is refused, on both drivers.
fn test_ws_refuses_frames(driver: Driver) !void {
    const io = testing.io;
    const too_large = "message too large or with too many segments";
    // A frame header with a 64-bit length of 1 MiB, more than a slot.
    const huge = [_]u8{ 0x82, 0xff, 0, 0, 0, 0, 0, 0x10, 0, 0, 1, 2, 3, 4 };
    // A segment table for 4 words, which the payload lacks.
    const short = [_]u8{ 0, 0, 0, 0, 4, 0, 0, 0 };
    const Case = struct { fin: bool, opcode: ws.Opcode, payload: []const u8, reason: []const u8 };
    const cases = [_][]const Case{
        // A message started before the last one ended.
        &.{
            .{ .fin = false, .opcode = .binary, .payload = "abc", .reason = "" },
            .{ .fin = true, .opcode = .binary, .payload = "def", .reason = "disconnected" },
        },
        &.{.{ .fin = true, .opcode = .continuation, .payload = "abc", .reason = "disconnected" }},
        &.{.{ .fin = true, .opcode = .binary, .payload = "abcd", .reason = too_large }},
        &.{.{ .fin = true, .opcode = .binary, .payload = &short, .reason = too_large }},
        // Too short to give its size.
        &.{.{ .fin = true, .opcode = .binary, .payload = "ab", .reason = too_large }},
    };
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    for (cases) |frames| {
        var peer: WsPeer = undefined;
        try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
        defer peer.deinit(io);
        for (frames) |f| try peer.send(io, f.fin, f.opcode, f.payload);
        try expect_ws_abort(&peer, frames[frames.len - 1].reason);
    }
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    var w = peer.stream.writer(io, &.{});
    try w.interface.writeAll(&huge);
    try expect_ws_abort(&peer, too_large);

    // Fragments that each fit a slot but together do not.
    var parts: WsPeer = undefined;
    try parts.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer parts.deinit(io);
    const part = Pair.options.message_bytes_max / 2 + 8;
    const zeroes: [part]u8 = @splat(0);
    var p = parts.stream.writer(io, &.{});
    for ([_]u8{ 0x02, 0x80 }) |first| {
        var header: [8]u8 = .{ first, 0xfe, 0, 0, 0, 0, 0, 0 };
        std.mem.writeInt(u16, header[2..4], part, .big);
        try p.interface.writeAll(&header);
        try p.interface.writeAll(&zeroes);
    }
    try expect_ws_abort(&parts, too_large);
}

/// As "a burst of calls in one read gets every result on io_uring", over
/// WebSocket: the loop hands the vat no more messages per turn than a
/// std.Io reader reads ahead.
fn test_ws_burst(driver: Driver) !void {
    const io = testing.io;
    var impl: DeferFoo = .{ .hold = false };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    var bootstrap: capnp.MessageBuilder = try .init(testing.allocator);
    defer bootstrap.deinit();
    (try (try bootstrap.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try ws_send_message(&peer, io, &bootstrap);
    _, const payload = try peer.next();
    var in: Io.Reader = .fixed(payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    const results = try (try (try reply.get_root(rpc.wire.Message)).get_return()).get_results();
    const cap = (try results.get_cap_table()).get(0).get_sender_hosted();
    reply.deinit();
    const n = 3 * rpc.Vat.slots_count(Pair.options);
    cork(peer.stream, true);
    for (1..n + 1) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const call = try (try msg.init_root(rpc.wire.Message)).init_call();
        call.set_question_id(@intCast(question));
        call.set_interface_id(TestInterface.type_id);
        call.set_method_id(TestInterface.Methods.foo.id);
        (try call.init_target()).set_imported_cap(cap);
        _ = try (try call.init_params()).get_content().init_struct(0, 0);
        try ws_send_message(&peer, io, &msg);
    }
    cork(peer.stream, false);
    for (1..n + 1) |question| try expect_ws_return(&peer, @intCast(question));
}

test "a burst of calls over WebSocket gets every result" {
    for (ws_drivers) |driver| try test_ws_burst(driver);
}

test "a vat over WebSocket refuses frames that break a message" {
    for (ws_drivers) |driver| try test_ws_refuses_frames(driver);
}

/// A ping whose payload comes in two reads is answered with all of it.
fn test_ws_ping_read_in_parts(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    const payload = "a ping in two parts";
    var frame: [6 + payload.len]u8 = undefined;
    frame[0..6].* = .{ 0x89, 0x80 | payload.len, 1, 2, 3, 4 };
    for (frame[6..], payload, 0..) |*f, b, i| f.* = b ^ @as(u8, @intCast(i % 4 + 1));
    var w = peer.stream.writer(io, &.{});
    try w.interface.writeAll(frame[0..8]);
    _ = try peer.node.vat.sync(io);
    try io.sleep(.fromMilliseconds(20), .awake);
    try w.interface.writeAll(frame[8..]);
    const opcode, const echo = try peer.next();
    try testing.expectEqual(ws.Opcode.pong, opcode);
    try testing.expectEqualStrings(payload, echo);
}

test "a vat over WebSocket answers a ping read in parts" {
    for (ws_drivers) |driver| try test_ws_ping_read_in_parts(driver);
}

/// A hand-driven TLS 1.3 server for a vat's TLS client, which std's TLS
/// lacks: x25519 and AES-128-GCM-SHA256, with a certificate the client
/// does not verify. `flush` encrypts what was written to `out`, and `in`
/// reads what the vat sent.
const TlsVatPeer = struct {
    node: Node,
    actors: Io.Group = .init,
    connections: Io.Group = .init,
    stream: Io.net.Stream,
    net_in: Io.net.Stream.Reader,
    net_in_buffer: [tls.max_ciphertext_record_len]u8,
    out: Io.Writer.Allocating,
    in: Io.Reader,
    in_buffer: [tls.max_ciphertext_record_len]u8,
    /// The keys of what the server writes, then of what the client writes.
    keys: [2]Keys,

    const tls = std.crypto.tls;
    const Aead = std.crypto.aead.aes_gcm.Aes128Gcm;
    const Sha256 = std.crypto.hash.sha2.Sha256;
    const Hkdf = std.crypto.kdf.hkdf.HkdfSha256;
    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
    const Ecdsa = std.crypto.sign.ecdsa.EcdsaP256Sha256;
    const X25519 = std.crypto.dh.X25519;

    const Keys = struct {
        key: [Aead.key_length]u8,
        iv: [Aead.nonce_length]u8,
        seq: u64 = 0,

        fn of(secret: [Hkdf.prk_length]u8) Keys {
            return .{
                .key = tls.hkdfExpandLabel(Hkdf, secret, "key", "", Aead.key_length),
                .iv = tls.hkdfExpandLabel(Hkdf, secret, "iv", "", Aead.nonce_length),
            };
        }

        fn nonce(keys: *Keys) [Aead.nonce_length]u8 {
            var n = keys.iv;
            const seq = std.mem.toBytes(std.mem.nativeToBig(u64, keys.seq));
            for (n[n.len - 8 ..], seq) |*b, s| b.* ^= s;
            keys.seq += 1;
            return n;
        }
    };

    /// Over WebSocket too when `websocket` is set, as its server.
    fn init(peer: *TlsVatPeer, io: Io, driver: Driver, bootstrap: rpc.Server, websocket: bool) !void {
        peer.actors = .init;
        peer.connections = .init;
        var options = Pair.options;
        options.bootstrap = bootstrap;
        try peer.node.start(io, driver, options, &peer.actors);
        errdefer {
            peer.node.stop(io);
            peer.connections.cancel(io);
            peer.actors.cancel(io);
            peer.node.deinit();
        }
        const a, const b = try loopback(io);
        peer.stream = a;
        peer.net_in = a.reader(io, &peer.net_in_buffer);
        peer.out = .init(testing.allocator);
        errdefer peer.out.deinit();
        peer.in = .{
            .buffer = &peer.in_buffer,
            .vtable = &.{ .stream = stream_record, .readVec = read_record },
            .seek = 0,
            .end = 0,
        };
        // The handshakes run together: the client's in the attaching task.
        var accepted = try io.concurrent(handshake, .{ peer, io, websocket });
        var transport: rpc.IoDriver.Transport = .{
            .tls = .{ .host = .no_verification, .ca = .no_verification },
        };
        if (websocket) transport.websocket = .{ .client = .{ .host = "localhost" } };
        _ = switch (driver) {
            .io => rpc.IoDriver.attach_over(&peer.node.vat, io, &peer.connections, b, transport),
            .uring => if (builtin.os.tag == .linux)
                peer.node.uring.attach_over(io, b, transport)
            else
                unreachable,
            .websocket, .uring_websocket, .tls, .uring_tls, .wss, .uring_wss => unreachable,
        } catch |err| {
            _ = accepted.cancel(io) catch {};
            return err;
        };
        try accepted.await(io);
    }

    fn deinit(peer: *TlsVatPeer, io: Io) void {
        peer.stream.close(io);
        peer.node.stop(io);
        peer.connections.cancel(io);
        peer.actors.cancel(io);
        peer.node.deinit();
        peer.out.deinit();
    }

    fn handshake(peer: *TlsVatPeer, io: Io, websocket: bool) !void {
        const r = &peer.net_in.interface;
        var transcript: Sha256 = .init(.{});
        const head = try r.takeArray(5);
        const hello = try r.take(std.mem.readInt(u16, head[3..5], .big));
        transcript.update(hello);
        // The session id, then the client's x25519 key share.
        var at: usize = 4 + 2 + 32;
        const session_id = hello[at + 1 ..][0..32].*;
        at += 1 + 32;
        at += 2 + std.mem.readInt(u16, hello[at..][0..2], .big);
        at += 1 + hello[at];
        at += 2;
        var client_key: ?[32]u8 = null;
        while (at < hello.len) {
            const kind = std.mem.readInt(u16, hello[at..][0..2], .big);
            const len = std.mem.readInt(u16, hello[at + 2 ..][0..2], .big);
            const body = hello[at + 4 ..][0..len];
            at += 4 + len;
            if (kind != @backingInt(tls.ExtensionType.key_share)) continue;
            var i: usize = 2;
            while (i < body.len) {
                const group = std.mem.readInt(u16, body[i..][0..2], .big);
                const n = std.mem.readInt(u16, body[i + 2 ..][0..2], .big);
                const x25519 = @backingInt(tls.NamedGroup.x25519);
                if (group == x25519) client_key = body[i + 4 ..][0..32].*;
                i += 4 + n;
            }
        }
        const kp = X25519.KeyPair.generateDeterministic(@splat(7));
        const shared = try X25519.scalarmult(kp.secret_key, client_key orelse return error.NoKey);

        const server_hello = [_]u8{ 2, 0, 0, 118, 3, 3 } ++ @as([32]u8, @splat(1)) ++ [_]u8{32} ++
            session_id ++ [_]u8{ 0x13, 0x01, 0, 0, 46 } ++ [_]u8{ 0, 0x2b, 0, 2, 3, 4 } ++
            [_]u8{ 0, 0x33, 0, 0x24, 0, 0x1d, 0, 32 } ++ kp.public_key;
        transcript.update(&server_hello);
        var w = peer.stream.writer(io, &.{});
        try w.interface.writeAll(&[_]u8{ 0x16, 3, 3, 0, server_hello.len } ++ server_hello);
        // The client takes the handshake keys at a change of cipher spec.
        try w.interface.writeAll(&.{ 0x14, 3, 3, 0, 1, 1 });

        const zeroes: [32]u8 = @splat(0);
        const empty = tls.emptyHash(Sha256);
        const early = Hkdf.extract(&[1]u8{0}, &zeroes);
        const hs_derived = tls.hkdfExpandLabel(Hkdf, early, "derived", &empty, 32);
        const hs_secret = Hkdf.extract(&hs_derived, &shared);
        const ap_derived = tls.hkdfExpandLabel(Hkdf, hs_secret, "derived", &empty, 32);
        const master = Hkdf.extract(&ap_derived, &zeroes);
        const hello_hash = transcript.peek();
        const server_hs = tls.hkdfExpandLabel(Hkdf, hs_secret, "s hs traffic", &hello_hash, 32);
        var hs_keys: Keys = .of(server_hs);

        const signer = try Ecdsa.KeyPair.generateDeterministic(@splat(9));
        const cert = certificate(signer.public_key.toUncompressedSec1());
        var flight: Io.Writer.Allocating = .init(testing.allocator);
        defer flight.deinit();
        const f = &flight.writer;
        try f.writeAll(&.{ 8, 0, 0, 2, 0, 0 });
        try f.writeAll(&[_]u8{ 11, 0, 0, cert.len + 9, 0, 0, 0, cert.len + 5, 0, 0, cert.len });
        try f.writeAll(&cert);
        try f.writeAll(&.{ 0, 0 });
        transcript.update(flight.written());
        const pad: [64]u8 = @splat(' ');
        const signed = pad ++ "TLS 1.3, server CertificateVerify\x00" ++ transcript.peek();
        var der: [Ecdsa.Signature.der_encoded_length_max]u8 = undefined;
        const sig = (try signer.sign(signed, null)).toDer(&der);
        const verify = [_]u8{ 15, 0, 0, @intCast(4 + sig.len), 4, 3, 0, @intCast(sig.len) };
        try f.writeAll(&verify);
        try f.writeAll(sig);
        transcript.update(flight.written()[flight.written().len - verify.len - sig.len ..]);
        const finished_key = tls.hkdfExpandLabel(Hkdf, server_hs, "finished", "", Hmac.key_length);
        const finished = [_]u8{ 20, 0, 0, 32 } ++ tls.hmac(Hmac, &transcript.peek(), finished_key);
        try f.writeAll(&finished);
        transcript.update(&finished);
        try write_record(&w.interface, &hs_keys, .handshake, flight.written());
        try w.interface.flush();

        const hash = transcript.peek();
        peer.keys = .{
            .of(tls.hkdfExpandLabel(Hkdf, master, "s ap traffic", &hash, 32)),
            .of(tls.hkdfExpandLabel(Hkdf, master, "c ap traffic", &hash, 32)),
        };
        // The client's change of cipher spec and `Finished`, unchecked.
        for (0..2) |_| {
            const h = try r.takeArray(5);
            try r.discardAll(std.mem.readInt(u16, h[3..5], .big));
        }
        if (websocket) {
            try ws.accept(&peer.in, &peer.out.writer);
            try peer.flush(io, false);
        }
    }

    /// A self-signed X.509 certificate for `key`, as little as std parses.
    fn certificate(key: [65]u8) [168]u8 {
        const ecdsa_sha256 = [_]u8{ 0x30, 10, 6, 8, 0x2a, 0x86, 0x48, 0xce, 0x3d, 4, 3, 2 };
        const time = [_]u8{ 0x17, 13 } ++ "250101000000Z".*;
        const tbs = [_]u8{ 0x30, 0x81, 147, 0xa0, 3, 2, 1, 2, 2, 1, 1 } ++ ecdsa_sha256 ++
            [_]u8{ 0x30, 0, 0x30, 30 } ++ time ++ time ++ [_]u8{ 0x30, 0, 0x30, 89, 0x30, 19 } ++
            [_]u8{ 6, 7, 0x2a, 0x86, 0x48, 0xce, 0x3d, 2, 1 } ++
            [_]u8{ 6, 8, 0x2a, 0x86, 0x48, 0xce, 0x3d, 3, 1, 7, 3, 66, 0 } ++ key;
        return [_]u8{ 0x30, 0x81, 165 } ++ tbs ++ ecdsa_sha256 ++ [_]u8{ 3, 1, 0 };
    }

    fn write_record(
        w: *Io.Writer,
        keys: *Keys,
        kind: tls.ContentType,
        bytes: []const u8,
    ) !void {
        var plain: [tls.max_ciphertext_inner_record_len + 1]u8 = undefined;
        assert(bytes.len < plain.len);
        @memcpy(plain[0..bytes.len], bytes);
        plain[bytes.len] = @backingInt(kind);
        const inner = plain[0 .. bytes.len + 1];
        var header: [5]u8 = .{ 0x17, 3, 3, 0, 0 };
        std.mem.writeInt(u16, header[3..5], @intCast(inner.len + Aead.tag_length), .big);
        var cipher: [plain.len]u8 = undefined;
        var tag: [Aead.tag_length]u8 = undefined;
        Aead.encrypt(cipher[0..inner.len], &tag, inner, &header, keys.nonce(), keys.key);
        try w.writeAll(&header);
        try w.writeAll(cipher[0..inner.len]);
        try w.writeAll(&tag);
    }

    /// Sends what was written to `out`, in records, then a `close_notify`
    /// when `close` is set, in one write, and leaves the socket open.
    fn flush(peer: *TlsVatPeer, io: Io, close: bool) !void {
        var wire: Io.Writer.Allocating = .init(testing.allocator);
        defer wire.deinit();
        var rest = peer.out.written();
        while (rest.len > 0) {
            const n = @min(rest.len, tls.max_ciphertext_inner_record_len);
            try write_record(&wire.writer, &peer.keys[0], .application_data, rest[0..n]);
            rest = rest[n..];
        }
        peer.out.clearRetainingCapacity();
        if (close) try write_record(&wire.writer, &peer.keys[0], .alert, &.{ 1, 0 });
        var w = peer.stream.writer(io, &.{});
        try w.interface.writeAll(wire.written());
    }

    fn send_message(peer: *TlsVatPeer, io: Io, msg: *capnp.MessageBuilder) !void {
        try capnp.write_message(&peer.out.writer, msg);
        try peer.flush(io, false);
    }

    /// The next message from the vat, or null once its TLS ended.
    fn next(peer: *TlsVatPeer) !?capnp.Message {
        return capnp.read_message(testing.allocator, &peer.in, .{}) catch |err| switch (err) {
            error.EndOfStream => null,
            else => err,
        };
    }

    fn stream_record(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        _ = w;
        _ = limit;
        return read_record(r, &.{});
    }

    /// Decrypts the vat's next record into the buffer. A `close_notify`
    /// ends the stream.
    fn read_record(r: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        _ = data;
        const peer: *TlsVatPeer = @alignCast(@fieldParentPtr("in", r));
        const net = &peer.net_in.interface;
        const head = (try net.takeArray(5)).*;
        const len = std.mem.readInt(u16, head[3..5], .big);
        if (len < Aead.tag_length + 1) return error.ReadFailed;
        const record = try net.take(len);
        const cipher = record[0 .. len - Aead.tag_length];
        const tag = record[cipher.len..][0..Aead.tag_length].*;
        const held = r.buffered();
        @memmove(r.buffer[0..held.len], held);
        r.seek = 0;
        r.end = held.len;
        assert(r.end + cipher.len <= r.buffer.len);
        const plain = r.buffer[r.end..][0..cipher.len];
        const keys = &peer.keys[1];
        Aead.decrypt(plain, cipher, tag, &head, keys.nonce(), keys.key) catch {
            return error.ReadFailed;
        };
        const kind: tls.ContentType = @fromBackingInt(plain[plain.len - 1]);
        switch (kind) {
            .application_data => r.end += plain.len - 1,
            .alert => return error.EndOfStream,
            else => return error.ReadFailed,
        }
        return 0;
    }
};

/// Every message sent before a TLS `close_notify` reaches the vat, as on
/// TCP before the peer half-closes: the one after a turn's batch too.
fn test_tls_messages_before_close_notify(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: TlsVatPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl), false);
    defer peer.deinit(io);
    // One more than the vat takes in a turn, in one write with the end.
    const sent = Pair.options.calls_max + 1;
    for (0..sent) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const bootstrap = try (try msg.init_root(rpc.wire.Message)).init_bootstrap();
        bootstrap.set_question_id(@intCast(question));
        try capnp.write_message(&peer.out.writer, &msg);
    }
    try peer.flush(io, true);
    for (0..sent) |question| {
        var reply = (try peer.next()) orelse return error.ConnectionClosed;
        defer reply.deinit();
        const root = try reply.get_root(rpc.wire.Message);
        try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
        try testing.expectEqual(question, (try root.get_return()).get_answer_id());
    }
}

/// A WebSocket frame cut short by the end of TLS ends the connection,
/// though the peer keeps its socket open: nothing more can come.
fn test_wss_ends_mid_frame(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: TlsVatPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl), true);
    defer peer.deinit(io);
    // The first byte of a binary frame's header.
    try peer.out.writer.writeByte(0x82);
    try peer.flush(io, true);
    const vat = &peer.node.vat;
    for (0..settle_rounds_max) |_| {
        if ((try vat.sync(io)).sessions == 0) return;
        try settle_pause(io);
    }
    return error.TestUnexpectedResult;
}

test "a vat over WebSocket over TLS ends when TLS ends mid-frame" {
    for (drivers) |driver| try test_wss_ends_mid_frame(driver);
}

/// Bootstraps a `TestStreaming` server over TLS and sends `count` stream
/// calls at once: one runs, the next wait for it, and those after
/// `calls_max` park the reader.
fn tls_stream_calls(io: Io, peer: *TlsVatPeer, impl: *const TestStreamingImpl, count: u32) !void {
    var bootstrap: capnp.MessageBuilder = try .init(testing.allocator);
    defer bootstrap.deinit();
    (try (try bootstrap.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try peer.send_message(io, &bootstrap);
    var reply = (try peer.next()) orelse return error.ConnectionClosed;
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    const cap = (try (try ret.get_results()).get_cap_table()).get(0).get_sender_hosted();
    reply.deinit();
    for (1..count + 1) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const call = try (try msg.init_root(rpc.wire.Message)).init_call();
        call.set_question_id(@intCast(question));
        call.set_interface_id(Streaming.type_id);
        call.set_method_id(StreamI.id);
        (try call.init_target()).set_imported_cap(cap);
        _ = try (try call.init_params()).get_content().init_struct(0, 0);
        try capnp.write_message(&peer.out.writer, &msg);
    }
    try peer.flush(io, false);
    const vat = &peer.node.vat;
    try wait_running(io, vat, impl);
    while ((try vat.sync(io)).parked == 0) try settle_pause(io);
}

/// A peer whose calls stall the vat and that then ends its TLS, as kj's
/// `shutdownWrite` does, without closing the socket, ends the stall, as a
/// TCP peer's half-close does.
fn test_tls_close_notify_ends_a_stall(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var peer: TlsVatPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(Streaming, &impl), false);
    defer peer.deinit(io);
    const vat = &peer.node.vat;
    try tls_stream_calls(io, &peer, &impl, Pair.options.calls_max + 1);

    try peer.flush(io, true);
    // The vat drops the parked call as it aborts the session.
    const ended = for (0..settle_rounds_max) |_| {
        if ((try vat.sync(io)).parked == 0) break true;
        try settle_pause(io);
    } else false;
    while (impl.running()) {
        impl.fulfill(io);
        _ = try vat.sync(io);
    }
    try testing.expect(ended);
}

/// Calls held back over TLS go once the calls before them end, while the
/// vat reads on for the peer's end.
fn test_tls_held_calls_go(driver: Driver) !void {
    const io = testing.io;
    var impl: TestStreamingImpl = .{};
    var peer: TlsVatPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(Streaming, &impl), false);
    defer peer.deinit(io);
    const vat = &peer.node.vat;
    const count = Pair.options.calls_max + 3;
    try tls_stream_calls(io, &peer, &impl, count);
    for (1..count + 1) |question| {
        try wait_running(io, vat, &impl);
        impl.fulfill(io);
        var reply = (try peer.next()) orelse return error.ConnectionClosed;
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        try testing.expectEqual(question, ret.get_answer_id());
    }
}

test "calls held back over TLS go once they may" {
    for (drivers) |driver| try test_tls_held_calls_go(driver);
}

test "a vat over TLS sees a close_notify while reading is held back" {
    for (drivers) |driver| try test_tls_close_notify_ends_a_stall(driver);
}

test "a vat over TLS reads every message before a close_notify" {
    for (drivers) |driver| try test_tls_messages_before_close_notify(driver);
}

// A Bootstrap and, in the same write, a TLS alert std fails on
// (user_canceled, which RFC 8446 has precede close_notify): the Bootstrap
// was decrypted before the alert failed, and is answered, as one before a
// close_notify or a reset is.
test "a vat over TLS answers a message before an alert that fails TLS" {
    for (drivers) |driver| {
        const io = testing.io;
        var count: Counter = .init(0);
        var impl: TestInterfaceImpl = .{ .call_count = &count };
        var peer: TlsVatPeer = undefined;
        try peer.init(io, driver, rpc.Server.of(TestInterface, &impl), false);
        defer peer.deinit(io);
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
        try capnp.write_message(&peer.out.writer, &msg);
        var wire: Io.Writer.Allocating = .init(testing.allocator);
        defer wire.deinit();
        try TlsVatPeer.write_record(&wire.writer, &peer.keys[0], .application_data, peer.out.written());
        peer.out.clearRetainingCapacity();
        // A warning-level user_canceled alert.
        try TlsVatPeer.write_record(&wire.writer, &peer.keys[0], .alert, &.{ 1, 90 });
        var w = peer.stream.writer(io, &.{});
        try w.interface.writeAll(wire.written());
        var reply = (try peer.next()) orelse return error.ConnectionClosed;
        defer reply.deinit();
        const root = try reply.get_root(rpc.wire.Message);
        if (root.which() == .abort) {
            std.debug.print("{t}: Abort: {s}\n", .{ driver, try (try root.get_abort()).get_reason() });
        }
        try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
    }
}

/// A message read while every slot is taken goes to the vat once one is
/// free, without waiting for the peer to send more.
fn test_ws_waits_for_a_slot(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    const vat = &peer.node.vat;

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    defer bytes.deinit();
    try capnp.write_message(&bytes.writer, &msg);

    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    // The actor spills the slots it holds at the end of each turn.
    for (0..2) |_| {
        _ = try vat.sync(io);
        while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    }
    try peer.send(io, true, .binary, bytes.written());
    // The vat reads the message and finds no slot for it.
    try io.sleep(.fromMilliseconds(100), .awake);
    for (taken.items) |s| vat.slots_free.put(io, s);
    // Wakes the actor, as a command that frees a slot would.
    _ = try vat.sync(io);

    try expect_ws_return(&peer, 0);
}

/// The vat's next frame is a `Return` for `answer`.
fn expect_ws_return(peer: *WsPeer, answer: u32) !void {
    const opcode, const payload = try peer.next();
    try testing.expectEqual(ws.Opcode.binary, opcode);
    var in: Io.Reader = .fixed(payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    defer reply.deinit();
    const root = try reply.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
    try testing.expectEqual(answer, (try root.get_return()).get_answer_id());
}

/// A frame's payload read in parts is unmasked from where each part
/// starts in it.
fn test_ws_payload_read_in_parts(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    defer bytes.deinit();
    try capnp.write_message(&bytes.writer, &msg);
    const payload = bytes.written();
    assert(payload.len < 126);
    const mask: [4]u8 = .{ 1, 2, 3, 4 };
    var frame: [2 + 4 + 125]u8 = undefined;
    frame[0..6].* = .{ 0x82, 0x80 | @as(u8, @intCast(payload.len)), 1, 2, 3, 4 };
    for (frame[6..][0..payload.len], payload, 0..) |*f, b, i| f.* = b ^ mask[i % 4];
    // The payload's first part ends 5 bytes in, off the mask's period.
    const split = 6 + 5;
    var w = peer.stream.writer(io, &.{});
    try w.interface.writeAll(frame[0..split]);
    _ = try peer.node.vat.sync(io);
    try io.sleep(.fromMilliseconds(20), .awake);
    try w.interface.writeAll(frame[split .. 6 + payload.len]);
    try expect_ws_return(&peer, 0);
}

test "a vat over WebSocket unmasks a payload read in parts" {
    for (ws_drivers) |driver| try test_ws_payload_read_in_parts(driver);
}

/// A payload larger than the socket buffer, its parts arriving apart and
/// off the mask's period, is unmasked from where each starts: on io_uring
/// the parts after the first go straight into the message's slot.
fn test_ws_large_payload_read_in_parts(driver: Driver) !void {
    const io = testing.io;
    var impl: LargeImpl = .{};
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(t.TestExtends, &impl));
    defer peer.deinit(io);
    var bootstrap: capnp.MessageBuilder = try .init(testing.allocator);
    defer bootstrap.deinit();
    (try (try bootstrap.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try ws_send_message(&peer, io, &bootstrap);
    _, const reply_payload = try peer.next();
    var in: Io.Reader = .fixed(reply_payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    const results = try (try (try reply.get_root(rpc.wire.Message)).get_return()).get_results();
    const cap = (try results.get_cap_table()).get(0).get_sender_hosted();
    reply.deinit();

    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const call = try (try msg.init_root(rpc.wire.Message)).init_call();
    call.set_question_id(1);
    call.set_interface_id(t.TestExtends.type_id);
    call.set_method_id(t.TestExtends.Methods.corge.id);
    (try call.init_target()).set_imported_cap(cap);
    // A `TestAllTypes` with only its data field, the reader's defaults
    // standing in for the rest.
    const params: t.TestAllTypes.Builder = .{
        ._b = try (try call.init_params()).get_content().init_struct(0, 2),
    };
    LargeImpl.fill(try params.init_data_field(LargeImpl.bytes), 7);
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    defer bytes.deinit();
    try capnp.write_message(&bytes.writer, &msg);
    const payload = bytes.written();
    const mask: [4]u8 = .{ 0x5a, 0xc3, 0x91, 0x27 };
    const frame = try testing.allocator.alloc(u8, 8 + payload.len);
    defer testing.allocator.free(frame);
    frame[0..2].* = .{ 0x82, 0x80 | 126 };
    std.mem.writeInt(u16, frame[2..4], @intCast(payload.len), .big);
    frame[4..8].* = mask;
    for (frame[8..], payload, 0..) |*f, b, i| f.* = b ^ mask[i % 4];
    // Each part ends off the mask's period.
    const splits = [_]usize{ 8 + 5, 8 + 5 + 20_003, frame.len };
    var w = peer.stream.writer(io, &.{});
    var at: usize = 0;
    for (splits) |end| {
        try w.interface.writeAll(frame[at..end]);
        at = end;
        _ = try peer.node.vat.sync(io);
        try io.sleep(.fromMilliseconds(20), .awake);
    }
    const opcode, const ret_payload = try peer.next();
    try testing.expectEqual(ws.Opcode.binary, opcode);
    var ret_in: Io.Reader = .fixed(ret_payload);
    var ret = try capnp.read_message(testing.allocator, &ret_in, .{});
    defer ret.deinit();
    const root = try (try ret.get_root(rpc.wire.Message)).get_return();
    try testing.expectEqual(1, root.get_answer_id());
    try testing.expectEqual(rpc.wire.Return.Which.results, root.which());
}

test "a vat over WebSocket unmasks a large payload read in parts" {
    for (ws_drivers) |driver| try test_ws_large_payload_read_in_parts(driver);
}

/// Sends `msg` as one masked binary frame.
fn ws_send_message(peer: *WsPeer, io: Io, msg: *capnp.MessageBuilder) !void {
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    defer bytes.deinit();
    try capnp.write_message(&bytes.writer, msg);
    try peer.send(io, true, .binary, bytes.written());
}

/// Nothing follows the vat's close, not even the answer to a ping that
/// came while the close waited to go out.
fn test_ws_no_pong_after_close(driver: Driver) !void {
    const io = testing.io;
    var impl: LargeImpl = .{};
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(t.TestExtends, &impl));
    defer peer.deinit(io);
    var bootstrap: capnp.MessageBuilder = try .init(testing.allocator);
    defer bootstrap.deinit();
    (try (try bootstrap.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try ws_send_message(&peer, io, &bootstrap);
    _, const payload = try peer.next();
    var in: Io.Reader = .fixed(payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    const results = try (try (try reply.get_root(rpc.wire.Message)).get_return()).get_results();
    const cap = (try results.get_cap_table()).get(0).get_sender_hosted();
    reply.deinit();

    // The vat's writes wait on this side's reads, with little buffered.
    const small: c_int = 2048;
    const socket = std.posix.SOL.SOCKET;
    const vat_fd = peer.node.uring.connections[peer.session].fd;
    const peer_fd = peer.stream.socket.handle;
    try std.posix.setsockopt(vat_fd, socket, std.posix.SO.SNDBUF, std.mem.asBytes(&small));
    try std.posix.setsockopt(peer_fd, socket, std.posix.SO.RCVBUF, std.mem.asBytes(&small));
    // Large results, then a violation, read together: the results, the
    // `Abort` and the close go in one write.
    cork(peer.stream, true);
    for (1..Pair.options.calls_max) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const call = try (try msg.init_root(rpc.wire.Message)).init_call();
        call.set_question_id(@intCast(question));
        call.set_interface_id(t.TestExtends.type_id);
        call.set_method_id(t.TestExtends.Methods.grault.id);
        (try call.init_target()).set_imported_cap(cap);
        _ = try (try call.init_params()).get_content().init_struct(0, 0);
        try ws_send_message(&peer, io, &msg);
    }
    var violation: capnp.MessageBuilder = try .init(testing.allocator);
    defer violation.deinit();
    const ret = try (try violation.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(1234);
    ret.set_canceled();
    try ws_send_message(&peer, io, &violation);
    cork(peer.stream, false);
    // While the write waits, the vat reads a ping.
    _ = try peer.node.vat.sync(io);
    try peer.send(io, true, .ping, "late");
    try io.sleep(.fromMilliseconds(50), .awake);

    const r = &peer.reader.interface;
    while (true) {
        const header = try ws.read_header(r, .client);
        try r.discardAll(@intCast(header.len));
        if (header.opcode == .close) break;
    }
    try testing.expectError(error.EndOfStream, r.takeByte());
}

/// What a std.Io vat over WebSocket sent after its close, with pings
/// coming all along as its writer ends the connection. The pings it never
/// read make its hang-up a reset, which may drop what this side had yet
/// to read, the close too: the round then shows nothing.
fn ws_sent_after_close(io: Io) !enum { nothing, more, reset } {
    var impl: LargeImpl = .{};
    var peer: WsPeer = undefined;
    try peer.init(io, .websocket, rpc.Server.of(t.TestExtends, &impl));
    defer peer.deinit(io);
    var bootstrap: capnp.MessageBuilder = try .init(testing.allocator);
    defer bootstrap.deinit();
    (try (try bootstrap.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try ws_send_message(&peer, io, &bootstrap);
    _, const payload = try peer.next();
    var in: Io.Reader = .fixed(payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    const results = try (try (try reply.get_root(rpc.wire.Message)).get_return()).get_results();
    const cap = (try results.get_cap_table()).get(0).get_sender_hosted();
    reply.deinit();
    // Large results, then a violation, which ends the connection.
    cork(peer.stream, true);
    for (1..Pair.options.calls_max) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const call = try (try msg.init_root(rpc.wire.Message)).init_call();
        call.set_question_id(@intCast(question));
        call.set_interface_id(t.TestExtends.type_id);
        call.set_method_id(t.TestExtends.Methods.grault.id);
        (try call.init_target()).set_imported_cap(cap);
        _ = try (try call.init_params()).get_content().init_struct(0, 0);
        try ws_send_message(&peer, io, &msg);
    }
    var violation: capnp.MessageBuilder = try .init(testing.allocator);
    defer violation.deinit();
    const ret = try (try violation.init_root(rpc.wire.Message)).init_return();
    ret.set_answer_id(1234);
    ret.set_canceled();
    var stop: std.atomic.Value(bool) = .init(false);
    var pinger = try io.concurrent(ping_flood, .{ io, peer.stream, &stop });
    defer {
        stop.store(true, .release);
        pinger.await(io);
    }
    try io.sleep(.fromMilliseconds(1), .awake);
    try ws_send_message(&peer, io, &violation);
    cork(peer.stream, false);
    const r = &peer.reader.interface;
    while (true) {
        const header = ws.read_header(r, .client) catch return .reset;
        r.discardAll(@intCast(header.len)) catch return .reset;
        if (header.opcode == .close) break;
    }
    _ = ws.read_header(r, .client) catch return .nothing;
    return .more;
}

/// Sends empty masked pings until `stop`, or the connection ends.
fn ping_flood(io: Io, stream: Io.net.Stream, stop: *std.atomic.Value(bool)) void {
    const frame = [_]u8{ 0x89, 0x80, 1, 2, 3, 4 };
    var w = stream.writer(io, &.{});
    while (!stop.load(.acquire)) w.interface.writeAll(&frame) catch return;
}

// The reader answered a ping under the write lock, which it could take
// after the writer wrote the close and before it hung up. The window is
// short: many rounds find it.
test "a std.Io vat over WebSocket sends no pong after its close" {
    var late: u32 = 0;
    var seen: u32 = 0;
    for (0..500) |_| switch (try ws_sent_after_close(testing.io)) {
        .nothing => seen += 1,
        .more => late += 1,
        .reset => {},
    };
    try testing.expectEqual(0, late);
    // Most rounds see the close.
    try testing.expect(seen >= 250);
}

test "a vat over WebSocket on io_uring sends nothing after its close" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try test_ws_no_pong_after_close(.uring_websocket);
}

const ws_drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .websocket, .uring_websocket } else &.{.websocket};

test "a connection answering a ping its peer does not read ends when canceled" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, .websocket, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    const fd = peer.stream.socket.handle;
    const receive_bytes: c_int = 4096;
    try std.posix.setsockopt(fd, std.posix.SOL.SOCKET, std.posix.SO.RCVBUF, std.mem.asBytes(&receive_bytes));
    var frame_bytes: [ws.header_bytes_max + ws.control_bytes_max]u8 = undefined;
    var frame: Io.Writer = .fixed(&frame_bytes);
    const payload: [ws.control_bytes_max]u8 = @splat('p');
    try ws.write_frame(&frame, .ping, &payload, .{ 1, 2, 3, 4 });
    // Pings, never reading a pong, until the vat reads no more: its reader
    // is stalled writing a pong.
    var sent: usize = 0;
    var idle: u32 = 0;
    while (idle < 50) {
        const bytes = frame.buffered();
        const at = sent % bytes.len;
        const n = std.os.linux.sendto(fd, bytes[at..].ptr, bytes.len - at, std.os.linux.MSG.DONTWAIT, null, 0);
        if (std.os.linux.errno(n) == .SUCCESS) {
            sent += n;
            idle = 0;
            continue;
        }
        try testing.expectEqual(.AGAIN, std.os.linux.errno(n));
        idle += 1;
        try io.sleep(.fromMilliseconds(5), .awake);
    }
    // Hangs unless the canceled reader ends the connection.
    peer.connections.cancel(io);
}

test "a vat over WebSocket reads a message once a slot is free" {
    for (ws_drivers) |driver| try test_ws_waits_for_a_slot(driver);
}

test "a vat over WebSocket reads a fragmented message and answers a ping" {
    for (ws_drivers) |driver| try test_ws_fragments_and_ping(driver);
}

/// A message larger than io_uring's 16 KiB read ahead, which that driver
/// reads straight into its slot, sent in one frame or as fragments, with a
/// ping between them or not: each part lands at its offset in the slot.
fn test_ws_large_fragments(driver: Driver, split: usize, ping: bool) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var peer: WsPeer = undefined;
    try peer.init(io, driver, rpc.Server.of(TestInterface, &impl));
    defer peer.deinit(io);
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    var bytes: Io.Writer.Allocating = .init(testing.allocator);
    defer bytes.deinit();
    try capnp.write_message(&bytes.writer, &msg);
    // One segment, padded with zero words to 40 KiB: still a Bootstrap.
    const small = bytes.written();
    const big = try testing.allocator.alloc(u8, 40 * 1024);
    defer testing.allocator.free(big);
    @memset(big, 0);
    @memcpy(big[0..small.len], small);
    std.mem.writeInt(u32, big[4..8], @intCast((big.len - 8) / 8), .little);
    if (split >= big.len) {
        try peer.send(io, true, .binary, big);
    } else {
        try peer.send(io, false, .binary, big[0..split]);
        if (ping) try peer.send(io, true, .ping, "hi");
        try peer.send(io, true, .continuation, big[split..]);
        if (ping) {
            const pong, _ = try peer.next();
            try testing.expectEqual(ws.Opcode.pong, pong);
        }
    }
    const binary, const payload = try peer.next();
    try testing.expectEqual(ws.Opcode.binary, binary);
    var in: Io.Reader = .fixed(payload);
    var reply = try capnp.read_message(testing.allocator, &in, .{});
    defer reply.deinit();
    const root = try reply.get_root(rpc.wire.Message);
    try testing.expectEqual(rpc.wire.Message.Which.@"return", root.which());
    try testing.expectEqual(0, (try root.get_return()).get_answer_id());
}

test "a vat over WebSocket reads a large message in fragments" {
    for (ws_drivers) |driver| {
        try test_ws_large_fragments(driver, std.math.maxInt(usize), false);
        try test_ws_large_fragments(driver, 30000, false);
        try test_ws_large_fragments(driver, 30000, true);
        try test_ws_large_fragments(driver, 100, false);
        try test_ws_large_fragments(driver, 20000, true);
    }
}

test "a vat over WebSocket refuses a text message" {
    for (ws_drivers) |driver| try test_ws_refuses_text(driver);
}

// What a transport points to need stay valid only until `attach_over`
// returns: its handshakes ran by then.
fn test_transport_freed_after_attach(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var pair: Pair = undefined;
    pair.actors = .init;
    pair.connections = .init;
    var server_options = Pair.options;
    server_options.bootstrap = rpc.Server.of(TestInterface, &impl);
    try pair.server.start(io, driver, server_options, &pair.actors);
    try pair.client.start(io, driver, Pair.options, &pair.actors);
    defer pair.deinit(io);
    const a, const b = try loopback(io);
    const server: rpc.Transport = .{ .websocket = .server };
    const args = .{ &pair.server, io, &pair.connections, b, server };
    var accepted = try io.concurrent(Node.attach_over, args);
    var host = "localhost".*;
    var path = "/rpc".*;
    const ws_client: rpc.Transport.WebSocket = .{ .client = .{ .host = &host, .path = &path } };
    const client: rpc.Transport = .{ .websocket = ws_client };
    pair.client_session = pair.client.attach_over(io, &pair.connections, a, client) catch |err| {
        _ = accepted.cancel(io) catch {};
        return err;
    };
    // As if freed: a handshake still to run would send neither.
    @memset(&host, '\n');
    @memset(&path, '\n');
    pair.server_session = try accepted.await(io);
    const cap = try pair.bootstrap(io, TestInterface);
    defer cap.raw.release(io);
    try expect_foo(io, cap);
}

test "a transport need stay valid only until attach_over returns" {
    for (ws_drivers) |driver| try test_transport_freed_after_attach(driver);
}

// A failed handshake returns an error, and the stream stays the caller's,
// open: on both drivers.
fn test_failed_handshake_leaves_the_stream(driver: Driver) !void {
    const io = testing.io;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var node: Node = undefined;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    var buffer: [64]u8 = undefined;
    var w = a.writer(io, &buffer);
    try w.interface.writeAll("NOT AN UPGRADE\r\n\r\n");
    try w.interface.flush();
    const server: rpc.Transport = .{ .websocket = .server };
    try testing.expectError(error.Disconnected, node.attach_over(io, &connections, b, server));
    // Still open: what the caller writes on it arrives, after the refusal.
    var bw = b.writer(io, &buffer);
    try bw.interface.writeAll("still open");
    try bw.interface.flush();
    var read_buffer: [128]u8 = undefined;
    var r = a.reader(io, &read_buffer);
    // As many bytes as "still open" first, so a missing refusal fails.
    try testing.expectEqualStrings(ws.refusal[0..10], try r.interface.take(10));
    try testing.expectEqualStrings(ws.refusal[10..], try r.interface.take(ws.refusal.len - 10));
    try testing.expectEqualStrings("still open", try r.interface.take(10));
}

test "a failed handshake returns an error and leaves the stream open" {
    for (ws_drivers) |driver| try test_failed_handshake_leaves_the_stream(driver);
}

test "an attach canceled in its handshake fails Canceled and leaves the stream" {
    for (ws_drivers) |driver| try test_canceled_handshake(driver);
}

fn test_canceled_handshake(driver: Driver) !void {
    const io = testing.io;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var options = Pair.options;
    options.sessions_max = 1;
    var node: Node = undefined;
    try node.start(io, driver, options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    // The peer sends no request: the handshake waits until canceled.
    const server: rpc.Transport = .{ .websocket = .server };
    var attaching = try io.concurrent(Node.attach_over, .{ &node, io, &connections, b, server });
    try io.sleep(.fromMilliseconds(20), .awake);
    try testing.expectError(error.Canceled, attaching.cancel(io));
    var buffer: [64]u8 = undefined;
    var bw = b.writer(io, &buffer);
    try bw.interface.writeAll("still open");
    try bw.interface.flush();
    var read_buffer: [64]u8 = undefined;
    var r = a.reader(io, &read_buffer);
    try testing.expectEqualStrings("still open", try r.interface.take(10));
    // The session went back: the one there is serves the next peer.
    for (0..5000) |_| {
        const c, const d = try loopback(io);
        defer c.close(io);
        const attached = switch (driver) {
            .websocket => rpc.IoDriver.attach_or_refuse(&node.vat, io, &connections, d, .{}),
            .uring_websocket => if (builtin.os.tag == .linux) node.uring.attach_or_refuse(io, d, .{}) else unreachable,
            else => unreachable,
        };
        if (attached) |_| return else |err| {
            try testing.expectEqual(error.Overloaded, err);
            d.close(io);
        }
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.SessionNeverFreed;
}

test "masking matches a byte at a time at every offset and length" {
    const mask: [4]u8 = .{ 0x37, 0xfa, 0x21, 0x3d };
    var bytes: [100]u8 = undefined;
    for (&bytes, 0..) |*b, i| b.* = @truncate(i *% 7);
    for (0..4) |offset| for (0..bytes.len) |len| {
        var got = bytes;
        ws.apply_mask(got[0..len], mask, offset);
        for (got[0..len], bytes[0..len], 0..) |g, b, i| {
            try testing.expectEqual(b ^ mask[(offset + i) % 4], g);
        }
        try testing.expectEqualSlices(u8, bytes[len..], got[len..]);
    };
}

// TLS, as kj's TlsContext serves it to a client.

/// The server end of TLS 1.3, as much of one as the std library's client
/// needs, which has no server: x25519, ChaCha20-Poly1305, and a
/// self-signed P-256 certificate for localhost, which the client takes
/// unchecked.
const TlsPeer = struct {
    stream: Io.net.Stream,
    reader: Io.net.Stream.Reader,
    writer: Io.net.Stream.Writer,
    /// What the client writes, and what this end writes, once the
    /// handshake is done.
    in: Keys,
    out: Keys,
    /// The KeyUpdates `read` took from the client.
    key_updates: u32,
    /// How much of `certificate` the handshake sends: less is a hostile
    /// server's.
    certificate_len: usize,
    /// When not 0, the handshake sends `rsa_certificate`, then a
    /// CertificateVerify of this many zero bytes, as a hostile server would.
    rsa_signature_len: usize,
    read_buffer: [tls.max_ciphertext_record_len]u8,
    write_buffer: [tls.max_ciphertext_record_len]u8,
    /// The two directions run in tasks of their own: each has its buffers.
    opened: [tls.max_ciphertext_len]u8,
    inner: [tls.max_ciphertext_len]u8,
    sealed: [tls.max_ciphertext_len]u8,

    const tls = std.crypto.tls;
    const Aead = std.crypto.aead.chacha_poly.ChaCha20Poly1305;
    const Hash = std.crypto.hash.sha2.Sha256;
    const Hkdf = std.crypto.kdf.hkdf.HkdfSha256;
    const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
    const Ecdsa = std.crypto.sign.ecdsa.EcdsaP256Sha256;
    const X25519 = std.crypto.dh.X25519;

    /// What a client of this peer sets as its `Transport.tls`.
    const tls_client: rpc.Transport.Tls = .{ .host = .no_verification, .ca = .no_verification };
    const transport: rpc.Transport = .{ .tls = tls_client };

    /// A self-signed certificate for localhost, until 2126, and its key.
    const certificate = hex(
        "308201963082013ba00302010202147e6bbe8f4dc97c4090064c55867d322f62459f06300a06082a" ++
            "8648ce3d04030230143112301006035504030c096c6f63616c686f73743020170d32363132323230" ++
            "39323133355a180f32313236313132383039323133355a30143112301006035504030c096c6f6361" ++
            "6c686f73743059301306072a8648ce3d020106082a8648ce3d030107034200047343aaf9bab3d2c8" ++
            "2a3b42ebf5401e38b20408534fbb7713b89dc93708fd8210570e29726a738ff5008d0351d616b345" ++
            "74b283e99a5c4b8aade846517684a462a3693067301d0603551d0e041604140dd48311b12c7164f0" ++
            "86e2e0920c5e964bf41f04301f0603551d230418301680140dd48311b12c7164f086e2e0920c5e96" ++
            "4bf41f04300f0603551d130101ff040530030101ff30140603551d11040d300b82096c6f63616c68" ++
            "6f7374300a06082a8648ce3d0403020349003046022100e70c17c7d27922019074e4af6170bbf0a2" ++
            "458239b33469f22f2022c2ebfd1ca9022100fb91cb6215d5d2829d25806c24c08b3af7389a4fe1d2" ++
            "3ead4140cae53a789823",
    );
    /// A self-signed certificate for localhost with a 1024-bit RSA key, whose
    /// private key this end does without: what it signs is garbage.
    const rsa_certificate = hex(
        "308202063082016fa00302010202145fbbfd696ddf51bd49a590214aa5a1512c0250cd300d06092a" ++
            "864886f70d01010b050030143112301006035504030c096c6f63616c686f73743020170d32363132" ++
            "32343232343631335a180f32313236313133303232343631335a30143112301006035504030c096c" ++
            "6f63616c686f737430819f300d06092a864886f70d010101050003818d0030818902818100bc2c66" ++
            "19deb12fe5ddd45501f170b69ff827aaa2b2f9bb7b4ed1ecbe14449dc9fe222faf35e1c3c1850fb7" ++
            "fd3b41bdc1e0d91d7f37920ca8082ead8bc24beaafa05b27d0d8079c131746694819dbfe0e676bc2" ++
            "e57463604fb80d81d0fcdd8afc6b9d2281ceaced815ec5ceda3684bfbcc753edc4c47b93838f918a" ++
            "6689dfbcdd0203010001a3533051301d0603551d0e04160414cc4d811c4e7a0dc83d99c35c28ba54" ++
            "c0a6816f33301f0603551d23041830168014cc4d811c4e7a0dc83d99c35c28ba54c0a6816f33300f" ++
            "0603551d130101ff040530030101ff300d06092a864886f70d01010b0500038181005ac6ad80e3c3" ++
            "90cf3421538ec893b25ef3e525a02fd6ca54f3c42c75d381d38d4ef219eea0c4ae98dadf06387bcc" ++
            "ec8bcc57165c587b0357c264dceac48b3ef2e509ed7fcf596e9d2f84788dc2bde99728a44b87573b" ++
            "a19b24c3d6d7d4ad0190c3a6ca0e96aa5b72281f5cefb84b63d0cf111c785fb6ed723d920fc4a4d2" ++
            "c286",
    );
    const secret_key = hex("05ee7b1c8a010e2bebf5fd780d3495bc882adbfef9e7e8e628adadb3cfbd4cc7");

    fn hex(comptime digits: []const u8) [digits.len / 2]u8 {
        comptime {
            @setEvalBranchQuota(10 * digits.len);
            var bytes: [digits.len / 2]u8 = undefined;
            _ = std.fmt.hexToBytes(&bytes, digits) catch unreachable;
            return bytes;
        }
    }

    /// One direction's traffic keys, and the sequence number of its next
    /// record.
    const Keys = struct {
        secret: [Hash.digest_length]u8,
        key: [Aead.key_length]u8,
        iv: [Aead.nonce_length]u8,
        sequence: u64 = 0,

        fn init(secret: [Hash.digest_length]u8) Keys {
            return .{
                .secret = secret,
                .key = tls.hkdfExpandLabel(Hkdf, secret, "key", "", Aead.key_length),
                .iv = tls.hkdfExpandLabel(Hkdf, secret, "iv", "", Aead.nonce_length),
            };
        }

        /// The keys after a KeyUpdate.
        fn updated(keys: Keys) Keys {
            const n = Hash.digest_length;
            return .init(tls.hkdfExpandLabel(Hkdf, keys.secret, "traffic upd", "", n));
        }

        /// The next record's nonce.
        fn next(keys: *Keys) [Aead.nonce_length]u8 {
            var nonce = keys.iv;
            var sequence: [8]u8 = undefined;
            std.mem.writeInt(u64, &sequence, keys.sequence, .big);
            for (nonce[nonce.len - 8 ..], sequence) |*b, s| b.* ^= s;
            keys.sequence += 1;
            return nonce;
        }
    };

    fn init(peer: *TlsPeer, io: Io, stream: Io.net.Stream) void {
        peer.stream = stream;
        peer.key_updates = 0;
        peer.certificate_len = certificate.len;
        peer.rsa_signature_len = 0;
        peer.reader = stream.reader(io, &peer.read_buffer);
        peer.writer = stream.writer(io, &peer.write_buffer);
    }

    /// Runs the server's side of the handshake.
    fn handshake(peer: *TlsPeer, io: Io) !void {
        var transcript: Hash = .init(.{});
        const r = &peer.reader.interface;
        const header = (try r.takeArray(tls.record_header_len)).*;
        if (header[0] != @backingInt(tls.ContentType.handshake)) return error.TlsUnexpectedMessage;
        const hello = try r.take(std.mem.readInt(u16, header[3..5], .big));
        transcript.update(hello);
        // The client's session id and x25519 share are all this end needs.
        var fields: Io.Reader = .fixed(hello);
        try fields.discardAll(4 + 2 + 32);
        var session_id: [32]u8 = undefined;
        const session_id_len = try fields.takeByte();
        try fields.readSliceAll(session_id[0..session_id_len]);
        try fields.discardAll(try fields.takeInt(u16, .big));
        try fields.discardAll(try fields.takeByte());
        var extensions: Io.Reader = .fixed(try fields.take(try fields.takeInt(u16, .big)));
        var client_share: ?[X25519.public_length]u8 = null;
        while (extensions.bufferedLen() > 0) {
            const kind = try extensions.takeInt(u16, .big);
            const body = try extensions.take(try extensions.takeInt(u16, .big));
            if (kind != @backingInt(tls.ExtensionType.key_share)) continue;
            var shares: Io.Reader = .fixed(body[2..]);
            while (shares.bufferedLen() > 0) {
                const group = try shares.takeInt(u16, .big);
                const key = try shares.take(try shares.takeInt(u16, .big));
                if (group != @backingInt(tls.NamedGroup.x25519)) continue;
                client_share = key[0..X25519.public_length].*;
            }
        }
        var secret: [X25519.secret_length]u8 = undefined;
        io.random(&secret);
        const shared = try X25519.scalarmult(secret, client_share orelse return error.TlsIllegalParameter);

        var random: [32]u8 = undefined;
        io.random(&random);
        var server_hello_bytes: [128]u8 = undefined;
        var w: Io.Writer = .fixed(&server_hello_bytes);
        try w.writeAll(&.{ @backingInt(tls.HandshakeType.server_hello), 0, 0, 0, 3, 3 });
        try w.writeAll(&random);
        try w.writeByte(session_id_len);
        try w.writeAll(session_id[0..session_id_len]);
        try w.writeInt(u16, @backingInt(tls.CipherSuite.CHACHA20_POLY1305_SHA256), .big);
        try w.writeByte(0);
        try w.writeInt(u16, 6 + 8 + X25519.public_length, .big);
        try w.writeInt(u16, @backingInt(tls.ExtensionType.supported_versions), .big);
        try w.writeInt(u16, 2, .big);
        try w.writeInt(u16, @backingInt(tls.ProtocolVersion.tls_1_3), .big);
        try w.writeInt(u16, @backingInt(tls.ExtensionType.key_share), .big);
        try w.writeInt(u16, 4 + X25519.public_length, .big);
        try w.writeInt(u16, @backingInt(tls.NamedGroup.x25519), .big);
        try w.writeInt(u16, X25519.public_length, .big);
        try w.writeAll(&X25519.recoverPublicKey(secret));
        const server_hello = w.buffered();
        std.mem.writeInt(u24, server_hello[1..4], @intCast(server_hello.len - 4), .big);
        transcript.update(server_hello);
        try peer.write_clear(.handshake, server_hello);
        // The std client switches to the handshake's keys only here.
        try peer.write_clear(.change_cipher_spec, &.{1});

        const zeroes: [Hash.digest_length]u8 = @splat(0);
        const empty = tls.emptyHash(Hash);
        const early_secret = Hkdf.extract(&.{0}, &zeroes);
        const early_derived = tls.hkdfExpandLabel(Hkdf, early_secret, "derived", &empty, Hash.digest_length);
        const handshake_secret = Hkdf.extract(&early_derived, &shared);
        const derived = tls.hkdfExpandLabel(Hkdf, handshake_secret, "derived", &empty, Hash.digest_length);
        const master_secret = Hkdf.extract(&derived, &zeroes);
        const hello_hash = transcript.peek();
        const server_secret =
            tls.hkdfExpandLabel(Hkdf, handshake_secret, "s hs traffic", &hello_hash, Hash.digest_length);
        var keys: Keys = .init(server_secret);

        const extensions_none = [_]u8{ @backingInt(tls.HandshakeType.encrypted_extensions), 0, 0, 2, 0, 0 };
        transcript.update(&extensions_none);
        try peer.write_sealed(&keys, .handshake, &extensions_none);

        const sent = if (peer.rsa_signature_len != 0)
            &rsa_certificate
        else
            certificate[0..peer.certificate_len];
        const certificate_max = @max(certificate.len, rsa_certificate.len);
        var certificate_bytes: [1 + 3 + 1 + 3 + 3 + certificate_max + 2]u8 = undefined;
        var certificate_message: Io.Writer = .fixed(&certificate_bytes);
        try certificate_message.writeByte(@backingInt(tls.HandshakeType.certificate));
        try certificate_message.writeInt(u24, @intCast(1 + 3 + 3 + sent.len + 2), .big);
        try certificate_message.writeByte(0);
        try certificate_message.writeInt(u24, @intCast(3 + sent.len + 2), .big);
        try certificate_message.writeInt(u24, @intCast(sent.len), .big);
        try certificate_message.writeAll(sent);
        try certificate_message.writeInt(u16, 0, .big);
        transcript.update(certificate_message.buffered());
        try peer.write_sealed(&keys, .handshake, certificate_message.buffered());

        const pad: [64]u8 = @splat(' ');
        const signed = pad ++ "TLS 1.3, server CertificateVerify\x00".* ++ transcript.peek();
        const key_pair: Ecdsa.KeyPair = try .fromSecretKey(try .fromBytes(secret_key));
        var der: [Ecdsa.Signature.der_encoded_length_max]u8 = undefined;
        const zeroes_max: [512]u8 = @splat(0);
        const rsa = peer.rsa_signature_len != 0;
        const signature = if (rsa)
            zeroes_max[0..peer.rsa_signature_len]
        else
            (try key_pair.sign(&signed, null)).toDer(&der);
        const scheme: tls.SignatureScheme = if (rsa) .rsa_pss_rsae_sha256 else .ecdsa_secp256r1_sha256;
        var verify_bytes: [8 + zeroes_max.len]u8 = undefined;
        var verify: Io.Writer = .fixed(&verify_bytes);
        try verify.writeByte(@backingInt(tls.HandshakeType.certificate_verify));
        try verify.writeInt(u24, @intCast(4 + signature.len), .big);
        try verify.writeInt(u16, @backingInt(scheme), .big);
        try verify.writeInt(u16, @intCast(signature.len), .big);
        try verify.writeAll(signature);
        transcript.update(verify.buffered());
        try peer.write_sealed(&keys, .handshake, verify.buffered());

        const finished_key = tls.hkdfExpandLabel(Hkdf, server_secret, "finished", "", Hmac.key_length);
        const finished = .{@backingInt(tls.HandshakeType.finished)} ++
            tls.int(u24, Hmac.mac_length) ++ tls.hmac(Hmac, &transcript.peek(), finished_key);
        transcript.update(&finished);
        try peer.write_sealed(&keys, .handshake, &finished);
        try peer.writer.interface.flush();

        const traffic_hash = transcript.peek();
        const c_ap = tls.hkdfExpandLabel(Hkdf, master_secret, "c ap traffic", &traffic_hash, Hash.digest_length);
        const s_ap = tls.hkdfExpandLabel(Hkdf, master_secret, "s ap traffic", &traffic_hash, Hash.digest_length);
        peer.in = .init(c_ap);
        peer.out = .init(s_ap);
        // The client's ChangeCipherSpec, then its Finished, which this end
        // takes unchecked.
        while (true) {
            const record = (try r.takeArray(tls.record_header_len)).*;
            try r.discardAll(std.mem.readInt(u16, record[3..5], .big));
            if (record[0] == @backingInt(tls.ContentType.application_data)) break;
        }
    }

    fn write_clear(peer: *TlsPeer, kind: tls.ContentType, bytes: []const u8) !void {
        const w = &peer.writer.interface;
        try w.writeAll(&(.{@backingInt(kind)} ++ tls.int(u16, 0x0303)));
        try w.writeInt(u16, @intCast(bytes.len), .big);
        try w.writeAll(bytes);
    }

    /// Writes `bytes` as one record of `kind`, encrypted with `keys`.
    fn write_sealed(peer: *TlsPeer, keys: *Keys, kind: tls.ContentType, bytes: []const u8) !void {
        return peer.write_padded(keys, kind, bytes, 0);
    }

    /// `write_sealed`, with `padding` zero bytes after the inner content
    /// type, which TLS 1.3 allows.
    fn write_padded(
        peer: *TlsPeer,
        keys: *Keys,
        kind: tls.ContentType,
        bytes: []const u8,
        padding: usize,
    ) !void {
        assert(bytes.len + padding <= tls.max_ciphertext_inner_record_len);
        const inner = peer.inner[0 .. bytes.len + 1 + padding];
        @memcpy(inner[0..bytes.len], bytes);
        inner[bytes.len] = @backingInt(kind);
        @memset(inner[bytes.len + 1 ..], 0);
        var header: [tls.record_header_len]u8 = .{ @backingInt(tls.ContentType.application_data), 3, 3, 0, 0 };
        std.mem.writeInt(u16, header[3..5], @intCast(inner.len + Aead.tag_length), .big);
        const sealed = peer.sealed[0..inner.len];
        var tag: [Aead.tag_length]u8 = undefined;
        Aead.encrypt(sealed, &tag, inner, &header, keys.next(), keys.key);
        const w = &peer.writer.interface;
        try w.writeAll(&header);
        try w.writeAll(sealed);
        try w.writeAll(&tag);
    }

    /// The next application data the client sent, or null after its
    /// close_notify.
    fn read(peer: *TlsPeer) !?[]const u8 {
        const r = &peer.reader.interface;
        while (true) {
            const header = (try r.takeArray(tls.record_header_len)).*;
            const record = try r.take(std.mem.readInt(u16, header[3..5], .big));
            if (record.len < Aead.tag_length) return error.TlsRecordOverflow;
            const n = record.len - Aead.tag_length;
            const plain = peer.opened[0..n];
            const tag = record[n..][0..Aead.tag_length].*;
            try Aead.decrypt(plain, record[0..n], tag, &header, peer.in.next(), peer.in.key);
            const inner = std.mem.trimEnd(u8, plain, "\x00");
            if (inner.len == 0) return error.TlsDecodeError;
            const content = inner[0 .. inner.len - 1];
            switch (@as(tls.ContentType, @fromBackingInt(inner[inner.len - 1]))) {
                .application_data => return content,
                .alert => return if (std.mem.eql(u8, content, &tls.close_notify_alert)) null else error.TlsAlert,
                // The client answers `key_update`, under its old keys.
                .handshake => {
                    const kind = @backingInt(tls.HandshakeType.key_update);
                    const update_not_requested = [_]u8{ kind, 0, 0, 1, 0 };
                    if (!std.mem.eql(u8, content, &update_not_requested))
                        return error.TlsUnexpectedMessage;
                    peer.in = peer.in.updated();
                    peer.key_updates += 1;
                },
                else => {},
            }
        }
    }

    /// Sends `bytes` to the client.
    fn write(peer: *TlsPeer, bytes: []const u8) !void {
        var rest = bytes;
        while (rest.len > 0) {
            const n = @min(rest.len, tls.max_ciphertext_inner_record_len);
            try peer.write_sealed(&peer.out, .application_data, rest[0..n]);
            rest = rest[n..];
        }
        try peer.writer.interface.flush();
    }

    /// Sends a KeyUpdate that asks the client to update its keys too, and
    /// sends with new keys from then on.
    fn key_update(peer: *TlsPeer) !void {
        const update_requested = 1;
        const message = .{ @backingInt(tls.HandshakeType.key_update), 0, 0, 1, update_requested };
        try peer.write_sealed(&peer.out, .handshake, &message);
        try peer.writer.interface.flush();
        peer.out = peer.out.updated();
    }

    fn close_notify(peer: *TlsPeer) !void {
        try peer.write_sealed(&peer.out, .alert, &tls.close_notify_alert);
        try peer.writer.interface.flush();
    }
};

/// Ends a client's TLS, and carries what is inside to and from `plain`:
/// what the client sends, until its close_notify or its hang-up, which
/// end what goes to `plain`; and what `plain` sends, until its hang-up,
/// which ends what goes to the client, after a close_notify unless
/// `ending` is `.truncate`.
const TlsProxy = struct {
    peer: TlsPeer,
    plain: Io.net.Stream,
    ending: enum { close_notify, truncate },
    /// The directions still carried: the last to end closes both streams.
    running: std.atomic.Value(u8),

    fn init(
        proxy: *TlsProxy,
        io: Io,
        stream: Io.net.Stream,
        plain: Io.net.Stream,
        ending: @FieldType(TlsProxy, "ending"),
    ) void {
        proxy.peer.init(io, stream);
        proxy.plain = plain;
        proxy.ending = ending;
        proxy.running = .init(2);
    }

    /// Runs the handshake, then carries both directions, the other in a
    /// task of `group`.
    fn run(proxy: *TlsProxy, io: Io, group: *Io.Group) void {
        proxy.peer.handshake(io) catch {
            proxy.close(io);
            return;
        };
        group.concurrent(io, down, .{ proxy, io }) catch {
            proxy.close(io);
            return;
        };
        proxy.up(io);
    }

    /// From the client to `plain`.
    fn up(proxy: *TlsProxy, io: Io) void {
        var buffer: [4096]u8 = undefined;
        var w = proxy.plain.writer(io, &buffer);
        while (true) {
            const bytes = (proxy.peer.read() catch break) orelse break;
            w.interface.writeAll(bytes) catch break;
            w.interface.flush() catch break;
        }
        proxy.plain.shutdown(io, .send) catch {};
        proxy.done(io);
    }

    /// From `plain` to the client.
    fn down(proxy: *TlsProxy, io: Io) void {
        var buffer: [tls_record_bytes]u8 = undefined;
        var r = proxy.plain.reader(io, &buffer);
        while (true) {
            const bytes = r.interface.peekGreedy(1) catch break;
            proxy.peer.write(bytes) catch break;
            r.interface.toss(bytes.len);
        }
        if (proxy.ending == .close_notify) proxy.peer.close_notify() catch {};
        proxy.peer.stream.shutdown(io, .send) catch {};
        proxy.done(io);
    }

    const tls_record_bytes = std.crypto.tls.max_ciphertext_inner_record_len;

    fn done(proxy: *TlsProxy, io: Io) void {
        if (proxy.running.fetchSub(1, .acq_rel) == 1) proxy.close(io);
    }

    fn close(proxy: *TlsProxy, io: Io) void {
        proxy.peer.stream.close(io);
        proxy.plain.close(io);
    }
};

/// A `TestInterface` whose first `foo` calls wait until the test finishes
/// them.
const HoldingFoo = struct {
    held: [2]rpc.Deferred(TestInterface.Methods.foo) = undefined,
    count: u32 = 0,

    pub const partial = true;

    pub fn foo(self: *HoldingFoo, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        if (self.count < self.held.len) {
            self.held[self.count] = call.defer_return();
            self.count += 1;
            return;
        }
        try (try call.results()).set_x("foo");
    }
};

fn write_foo(w: *Io.Writer, question: u32, target: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const call = try (try msg.init_root(rpc.wire.Message)).init_call();
    call.set_question_id(question);
    call.set_interface_id(TestInterface.Methods.foo.interface_id);
    call.set_method_id(TestInterface.Methods.foo.id);
    (try call.init_target()).set_imported_cap(target);
    _ = try call.init_params();
    try capnp.write_message(w, &msg);
}

// A peer that hangs up without TLS's close_notify after the vat's reader
// was held back, and its watch for the peer's end canceled, still gets the
// replies to all it sent, then the `Abort`: as a peer that half-closes in
// the clear.
fn test_tls_truncated_after_held_read(driver: Driver) !void {
    const io = testing.io;
    var impl: HoldingFoo = .{};
    var options = Pair.options;
    options.calls_max = impl.held.len;
    options.bootstrap = rpc.Server.of(TestInterface, &impl);
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var node: Node = undefined;
    try node.start(io, driver, options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    const c, const d = try loopback(io);
    defer d.close(io);
    var proxy: TlsProxy = undefined;
    proxy.init(io, b, c, .truncate);
    try connections.concurrent(io, TlsProxy.run, .{ &proxy, io, &connections });
    _ = try node.attach_over(io, &connections, a, TlsPeer.transport);

    var read_buffer: [4096]u8 = undefined;
    var reader = d.reader(io, &read_buffer);
    var write_buffer: [4096]u8 = undefined;
    var writer = d.writer(io, &write_buffer);
    var bootstrap: capnp.MessageBuilder = try .init(testing.allocator);
    defer bootstrap.deinit();
    (try (try bootstrap.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(0);
    try capnp.write_message(&writer.interface, &bootstrap);
    try writer.interface.flush();
    var reply = try capnp.read_message(testing.allocator, &reader.interface, .{});
    const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
    const target = (try (try ret.get_results()).get_cap_table()).get(0).get_sender_hosted();
    reply.deinit();

    // The calls held fill `calls_max`, so the next waits. The reader, held
    // back at the call after it, watches the connection.
    const calls = impl.held.len + 2;
    for (1..calls) |question| try write_foo(&writer.interface, @intCast(question), target);
    try writer.interface.flush();
    _ = try settle_raw(io, &node.vat, calls, impl.held.len);
    try write_foo(&writer.interface, calls, target);
    try writer.interface.flush();
    // Until the watch waits for more.
    try io.sleep(.fromMilliseconds(50), .awake);
    for (&impl.held) |*held| {
        try (try held.results(io)).set_x("foo");
        held.finish(io);
    }
    var returns: u32 = 0;
    var aborts: u32 = 0;
    while (returns < calls) try count_reply(&reader.interface, &returns, &aborts);
    // One more call, then the end, which the proxy passes on without a
    // close_notify.
    try write_foo(&writer.interface, 1 + calls, target);
    try writer.interface.flush();
    try d.shutdown(io, .send);
    while (count_reply(&reader.interface, &returns, &aborts)) |_| {} else |_| {}
    try testing.expectEqual(calls + 1, returns);
    try testing.expectEqual(1, aborts);
}

/// Reads the next message, counting it if a `Return` or an `Abort`.
fn count_reply(r: *Io.Reader, returns: *u32, aborts: *u32) !void {
    var m = try capnp.read_message(testing.allocator, r, .{});
    defer m.deinit();
    switch ((try m.get_root(rpc.wire.Message)).which()) {
        .@"return" => returns.* += 1,
        .abort => aborts.* += 1,
        else => {},
    }
}

test "a TLS peer that hangs up without close_notify gets its replies and the Abort" {
    const tls_drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .tls, .uring_tls } else &.{.tls};
    for (tls_drivers) |driver| try test_tls_truncated_after_held_read(driver);
}

/// A TLS peer of a vat that sends it Bootstraps, each followed by a
/// KeyUpdate, so the vat writes `Return`s while its reader updates the keys
/// it writes with. It decrypts what the vat sends until its close_notify.
const KeyUpdater = struct {
    peer: TlsPeer,
    rounds: u32,
    /// Set once `read_vat` ends; then `read_err` and `records_updated` hold.
    read_done: std.atomic.Value(bool) = .init(false),
    read_err: ?anyerror = null,
    /// Application data records the vat sent after a KeyUpdate of its own.
    records_updated: u32 = 0,

    fn run(updater: *KeyUpdater, io: Io, group: *Io.Group) void {
        updater.peer.handshake(io) catch return;
        group.concurrent(io, read_vat, .{updater}) catch return;
        var bytes: [256]u8 = undefined;
        for (0..updater.rounds) |question| {
            var w: Io.Writer = .fixed(&bytes);
            write_bootstrap_finish(&w, @intCast(question)) catch return;
            updater.peer.write(w.buffered()) catch return;
            updater.peer.key_update() catch return;
        }
        updater.peer.close_notify() catch {};
    }

    fn write_bootstrap_finish(w: *Io.Writer, question: u32) !void {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(question);
        try capnp.write_message(w, &msg);
        var finish: capnp.MessageBuilder = try .init(testing.allocator);
        defer finish.deinit();
        const f = try (try finish.init_root(rpc.wire.Message)).init_finish();
        f.set_question_id(question);
        f.set_release_result_caps(true);
        try capnp.write_message(w, &finish);
    }

    fn read_vat(updater: *KeyUpdater) void {
        defer updater.read_done.store(true, .release);
        while (updater.peer.read()) |bytes| {
            _ = bytes orelse return;
            if (updater.peer.key_updates > 0) updater.records_updated += 1;
        } else |err| updater.read_err = err;
    }
};

/// A TLS server that sends one sealed handshake record of `body`, then
/// `padding` zero bytes, once the handshake is done.
const ShortRecordServer = struct {
    peer: TlsPeer,
    body: []const u8,
    padding: usize,

    fn run(server: *ShortRecordServer, io: Io) void {
        server.peer.handshake(io) catch return;
        const peer = &server.peer;
        peer.write_padded(&peer.out, .handshake, server.body, server.padding) catch return;
        peer.writer.interface.flush() catch {};
    }
};

// std 0.17.1's TLS client read a handshake record's 4-byte header without
// checking the record held one: a server crashed the client's process.
// The session now ends instead.
test "a TLS server's handshake record shorter than its header ends the session" {
    const tls_drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .tls, .uring_tls } else &.{.tls};
    const records = [_]struct { []const u8, usize }{
        .{ &.{}, 0 },
        .{ &.{ 4, 0 }, 0 },
        // TLS 1.3's padding hides the body's length from the record header.
        .{ &.{}, 32 },
        // An empty new_session_ticket, then one byte.
        .{ &.{ 4, 0, 0, 0, 4 }, 0 },
        .{ &.{ 4, 0, 0 }, 0 },
    };
    for (tls_drivers) |driver| for (records) |record| {
        try test_tls_short_record(driver, record[0], record[1], true);
    };
}

test "a TLS server's empty new_session_ticket keeps the session" {
    const tls_drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .tls, .uring_tls } else &.{.tls};
    for (tls_drivers) |driver| try test_tls_short_record(driver, &.{ 4, 0, 0, 0 }, 0, false);
}

/// The server sends `body` as one handshake record: the session `ends`,
/// or stays.
fn test_tls_short_record(driver: Driver, body: []const u8, padding: usize, ends: bool) !void {
    const io = testing.io;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var node: Node = undefined;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    // Freed after its task ends, which may still be in `flush`.
    const server = try testing.allocator.create(ShortRecordServer);
    defer testing.allocator.destroy(server);
    var server_task: Io.Group = .init;
    defer {
        server_task.cancel(io);
        b.close(io);
    }
    server.* = .{ .peer = undefined, .body = body, .padding = padding };
    server.peer.init(io, b);
    try server_task.concurrent(io, ShortRecordServer.run, .{ server, io });
    _ = try node.attach_over(io, &connections, a, TlsPeer.transport);
    if (!ends) {
        for (0..20) |_| {
            try testing.expectEqual(1, (try node.vat.sync(io)).sessions);
            try settle_pause(io);
        }
        return;
    }
    for (0..settle_rounds_max) |_| {
        if ((try node.vat.sync(io)).sessions == 0) return;
        try settle_pause(io);
    }
    return error.NotSettled;
}

// std 0.17.1's certificate parser reads a DER element's header and length
// without checking them against the bytes it has: a server, or anyone on the
// path, crashed the client's process with a short certificate, whatever the
// client's `ca` and `host`. The handshake now fails instead.
test "a TLS server's truncated certificate fails the handshake" {
    const tls_drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .tls, .uring_tls } else &.{.tls};
    for (tls_drivers) |driver| for ([_]usize{ 1, 100, 200 }) |len| {
        try test_tls_truncated_certificate(driver, len);
    };
}

fn test_tls_truncated_certificate(driver: Driver, certificate_len: usize) !void {
    return test_tls_hostile_certificate(driver, certificate_len, 0);
}

// std 0.17.1's RSA signature check copied a server's CertificateVerify
// signature into a buffer the size of the key's modulus, unchecked: a
// signature longer than the modulus crashed the client's process. The
// handshake now fails instead.
test "a TLS server's signature longer than its RSA key fails the handshake" {
    const tls_drivers: []const Driver = if (builtin.os.tag == .linux) &.{ .tls, .uring_tls } else &.{.tls};
    // The key's modulus is 128 bytes; the shorter signature only fails to verify.
    for (tls_drivers) |driver| for ([_]usize{ 1, 128, 129, 512 }) |len| {
        try test_tls_hostile_certificate(driver, TlsPeer.certificate.len, len);
    };
}

/// The server sends `certificate_len` bytes of its certificate, or its RSA
/// certificate and a CertificateVerify of `rsa_signature_len` bytes: the
/// handshake fails.
fn test_tls_hostile_certificate(
    driver: Driver,
    certificate_len: usize,
    rsa_signature_len: usize,
) !void {
    const io = testing.io;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var node: Node = undefined;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    const peer = try testing.allocator.create(TlsPeer);
    defer testing.allocator.destroy(peer);
    var server_task: Io.Group = .init;
    defer {
        server_task.cancel(io);
        b.close(io);
    }
    peer.init(io, b);
    peer.certificate_len = certificate_len;
    peer.rsa_signature_len = rsa_signature_len;
    const serve = struct {
        fn handshake(server: *TlsPeer, server_io: Io) void {
            server.handshake(server_io) catch {};
        }
    }.handshake;
    try server_task.concurrent(io, serve, .{ peer, io });
    const got = node.attach_over(io, &connections, a, TlsPeer.transport);
    try testing.expectError(error.Disconnected, got);
}

// std's TLS client is not for a reader and a writer in tasks of their own:
// reading a KeyUpdate rewrites the keys and sequence number writing uses.
// test/run.sh runs this under ThreadSanitizer, which sees any race.
test "a TLS peer's KeyUpdate races no write of the std.Io driver" {
    try test_tls_key_update(.tls);
}

test "a TLS peer's KeyUpdate is answered on io_uring" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    try test_tls_key_update(.uring_tls);
}

/// The peer sends KeyUpdate(update_requested) between Bootstraps: the vat
/// answers each under its old keys before it writes under new ones.
fn test_tls_key_update(driver: Driver) !void {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .call_count = &count };
    var options = Pair.options;
    options.bootstrap = rpc.Server.of(TestInterface, &impl);
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    var node: Node = undefined;
    try node.start(io, driver, options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const a, const b = try loopback(io);
    // The peer's tasks end before its stream closes.
    var peer_tasks: Io.Group = .init;
    defer {
        peer_tasks.cancel(io);
        b.close(io);
    }
    var updater: KeyUpdater = .{ .peer = undefined, .rounds = 200 };
    updater.peer.init(io, b);
    try peer_tasks.concurrent(io, KeyUpdater.run, .{ &updater, io, &peer_tasks });
    const session = try node.attach_over(io, &connections, a, TlsPeer.transport);
    // The vat answered every Bootstrap, and read every KeyUpdate.
    for (0..settle_rounds_max) |_| {
        const u = try node.vat.sync(io);
        if (u.frames_received == 2 * updater.rounds) break;
        try settle_pause(io);
    } else return error.NotSettled;
    _ = session;
    // The vat answered each KeyUpdate under its old keys before it wrote
    // under new ones, until its close_notify.
    for (0..settle_rounds_max) |_| {
        if (updater.read_done.load(.acquire)) break;
        try settle_pause(io);
    } else return error.NotSettled;
    try testing.expectEqual(null, updater.read_err);
    try testing.expect(updater.peer.key_updates > 0);
    try testing.expect(updater.records_updated > 0);
}

/// A shutdown ends a transport's handshake with a silent client, which on
/// io_uring runs on a session not yet open, at once instead of when the
/// client hangs up.
fn test_shutdown_ends_handshake(driver: Driver) !void {
    const io = testing.io;
    var node: Node = undefined;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    try node.start(io, driver, Pair.options, &actors);
    defer {
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    const c, const d = try loopback(io);
    defer c.close(io);
    defer d.close(io);
    var hang_up = try io.concurrent(hang_up_later, .{ io, c });
    defer hang_up.await(io);
    const transport: rpc.Transport = .{ .websocket = .server };
    var attaching = try io.concurrent(Node.attach_over, .{ &node, io, &connections, d, transport });
    try io.sleep(.fromMilliseconds(100), .awake);
    const start = Io.Clock.awake.now(io).nanoseconds;
    switch (driver) {
        .websocket => rpc.IoDriver.shutdown(&node.vat, io),
        else => node.stop(io),
    }
    try testing.expectError(error.Disconnected, attaching.await(io));
    const elapsed = Io.Clock.awake.now(io).nanoseconds - start;
    try testing.expect(elapsed < 500 * std.time.ns_per_ms);
}

test "a vat shutdown ends a transport handshake in progress" {
    try test_shutdown_ends_handshake(.websocket);
    if (builtin.os.tag == .linux) try test_shutdown_ends_handshake(.uring_websocket);
}

/// A teardown in `run_aborts` lifts an embargo, whose held call reaches a
/// local method that ends with a tail call. The tail call must run before
/// the command ends: `run_deferred` asserts nothing is left.
fn wait_for_call(b: *Raw, arrived: *std.atomic.Value(u32)) void {
    while (true) {
        var m = (b.next() catch null) orelse {
            arrived.store(2, .release);
            return;
        };
        defer m.deinit();
        const root = m.get_root(rpc.wire.Message) catch return;
        if (root.which() == .call) break;
    }
    arrived.store(1, .release);
}

fn test_tail_call_in_teardown(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.sessions_max = 2;
    var a: RawMoreStuff = undefined;
    try a.init(io, driver, options);
    defer a.deinit(io);
    a.impl.echo_mode = .tail;
    const b = try a.second(io);
    defer a.second_end(io, b);
    const bootstrap_b = try b.bootstrap_export(io);
    const vat = &a.raw.node.vat;

    // The vat holds X, promise 5 of A, and exports it to B.
    try a.call(io, .{
        .question = 1,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.hold.id,
        .caps = &.{.{ .sender_promise = 5 }},
    });
    var held = try a.raw.next_return(1);
    held.deinit();
    const x_at_b = try get_held_promise(b, io, &a.minter, bootstrap_b, 1);
    // B calls X, which the vat forwards to A.
    try b.send_call(io, &a.minter, .{
        .question = 3,
        .target = x_at_b,
        .interface_id = TestInterface.type_id,
        .method_id = TestInterface.Methods.foo.id,
    });
    _ = try a.raw.next_call();
    // X resolves to the vat's own bootstrap: calls to X wait behind an
    // embargo on A's session.
    try a.raw.send_resolve(io, 5, .{ .receiver_hosted = a.bootstrap });
    try a.raw.send_bootstrap(io, 8);
    var probe = try a.raw.next_return(8);
    probe.deinit();
    // B's echo on X waits behind the embargo. Its method tail-calls `echo`
    // on B's capability 40.
    try b.send_call(io, &a.minter, .{
        .question = 4,
        .target = x_at_b,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.echo.id,
        .caps = &.{.{ .sender_hosted = 40 }},
    });
    try b.send_bootstrap(io, 9);
    probe = try b.next_return(9);
    probe.deinit();
    // A's deferred `never_return`, and a sender-loopback disembargo on its
    // answer, which waits for it.
    try a.call(io, .{
        .question = 10,
        .target = 0,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.never_return.id,
        .caps = &.{.{ .sender_hosted = 30 }},
    });
    try a.raw.send_disembargo(io, .{ .sender_loopback = .{ .question = 10, .id = 55 } });
    _ = try settle_raw(io, vat, a.raw.frames_sent + b.frames_sent, 1);
    try testing.expect(a.impl.never != null);

    var arrived: std.atomic.Value(u32) = .init(0);
    var waiter = try io.concurrent(wait_for_call, .{ b, &arrived });
    defer waiter.cancel(io);
    // Finishing it resolves the answer to no capability of A: the
    // reflection fails, A aborts in `run_aborts`, its teardown lifts the
    // embargo, and B's echo runs and starts its tail call.
    a.impl.never.?.finish(io);
    a.impl.never = null;
    var waited_ms: u32 = 0;
    while (arrived.load(.acquire) == 0 and waited_ms < 2000) : (waited_ms += 10) {
        try io.sleep(.fromMilliseconds(10), .awake);
    }
    try testing.expectEqual(1, arrived.load(.acquire));
}

test "a tail call a teardown starts runs before the command ends" {
    for (drivers) |driver| try test_tail_call_in_teardown(driver);
}

test "a slot an unparked Finish frees retries a session parked for one" {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    defer impl.deinit();
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    options.bootstrap = rpc.Server.of(MoreStuff, &impl);
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, options);
    defer vat.deinit();
    impl.vat = &vat;
    // Session C's replies are written, but their reports are held back.
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    var d: HandDriver = .{ .vat = &vat, .session = try vat.session_take(io), .stream = b, .reader = undefined };
    d.reader = b.reader(io, &d.read_buffer);
    vat.apply(.{ .open = .{ .session = d.session } });
    var peer: Raw = .{ .node = undefined, .stream = a, .reader = undefined, .session = d.session };
    peer.reader = a.reader(io, &peer.read_buffer);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try peer.send_bootstrap(io, 0);
    try d.read(io);
    try d.write(io, false, 64);
    const target = try peer.return_export(0);
    try peer.send_finish(io, 0, false);
    try d.read(io);
    const s = &vat.sessions[d.session];
    for (1..options.calls_max + 1) |question| {
        try peer.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = target,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        try d.read(io);
    }
    var q: u32 = 100;
    while (s.slots_unwritten + s.answers_pending < vat.unwritten_limit) : (q += 1) {
        try send_provide(&peer, io, q, target);
        try d.read(io);
    }
    try d.write(io, true, options.calls_max);
    // C's Finish of question 1, whose result holds a slot, parks.
    try peer.send_finish(io, 1, false);
    try d.read(io);
    try testing.expect(s.parked.head != std.math.maxInt(u32));
    // Other peers' answers hold every other slot.
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    defer for (taken.items) |i| vat.slots_free.put(io, i);
    while (vat.slots_free.try_take()) |i| try taken.append(testing.allocator, i);
    // Session A's unimplemented message parks for a slot.
    const a2, const b2 = try loopback(io);
    defer a2.close(io);
    defer b2.close(io);
    var d2: HandDriver = .{ .vat = &vat, .session = try vat.session_take(io), .stream = b2, .reader = undefined };
    d2.reader = b2.reader(io, &d2.read_buffer);
    vat.apply(.{ .open = .{ .session = d2.session } });
    var peer2: Raw = .{ .node = undefined, .stream = a2, .reader = undefined, .session = d2.session };
    peer2.reader = a2.reader(io, &peer2.read_buffer);
    try send_provide(&peer2, io, 1, 0);
    try d2.read(io);
    const s2 = &vat.sessions[d2.session];
    try testing.expect(s2.parked.head != std.math.maxInt(u32));
    // Only the report of Return 1 arrives: C goes on, and its Finish frees
    // the slot in the same command, which A then takes.
    vat.apply(d.held[0]);
    d.step(io);
    try testing.expect(s2.parked.head == std.math.maxInt(u32));
    for (d.held[1..d.held_count]) |c| vat.apply(c);
    d.held_count = 0;
    d.step(io);
}

/// Sends a `Provide`, which the vat answers as unimplemented.
fn send_provide(peer: *Raw, io: Io, question: u32, target: u32) !void {
    var msg: capnp.MessageBuilder = try .init(testing.allocator);
    defer msg.deinit();
    const provide = try (try msg.init_root(rpc.wire.Message)).init_provide();
    provide.set_question_id(question);
    (try provide.init_target()).set_imported_cap(target);
    try peer.send_message(io, &msg);
}

/// With as few slots as `init` allows and one shared slot free, two peers'
/// calls are each read into the session's own read slot and deferred. The
/// first call's results take the free slot; the second's wait for the
/// second peer's `Finish`es, which its reader must have a slot to read:
/// a call must not keep the session's own (`reserve_move`), or the
/// server's task waits for good. Each call is answered or refused.
fn test_finishes_with_one_slot_free(driver: Driver) !void {
    const io = testing.io;
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    var impl: DeferEchoes = .{};
    var raw: Raw = undefined;
    try raw.init_options(io, driver, rpc.Server.of(MoreStuff, &impl), options);
    defer raw.deinit(io);
    const vat = &raw.node.vat;
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    const a, const b = try loopback(io);
    rpc.no_delay(a);
    var other: Raw = .{ .node = undefined, .stream = a, .reader = undefined, .session = undefined };
    other.reader = a.reader(io, &other.read_buffer);
    other.session = try raw.node.attach(io, &raw.connections, b);
    defer other.stream.close(io);
    const ids = [2]u32{ try raw.bootstrap_export(io), try other.bootstrap_export(io) };
    try raw.send_finish(io, 0, false);
    try other.send_finish(io, 0, false);
    var frames: u64 = 4;
    // The second peer keeps three responses.
    for (1..4) |q| {
        try other.send_bootstrap(io, @intCast(q));
        frames += 1;
        var reply = try other.next_return(@intCast(q));
        reply.deinit();
    }
    while ((try vat.sync(io)).frames_received < frames) try io.sleep(.fromMilliseconds(1), .awake);
    while (@atomicLoad(u32, &vat.slots_cached, .monotonic) > 0) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    // Every other shared slot held, as other peers' answers would.
    var taken: std.ArrayList(u32) = .empty;
    defer taken.deinit(testing.allocator);
    defer for (taken.items) |s| vat.slots_free.put(io, s);
    while (vat.slots_free.try_take()) |s| try taken.append(testing.allocator, s);
    try testing.expect(taken.items.len > 1);
    vat.slots_free.put(io, taken.pop().?);
    for ([2]*Raw{ &raw, &other }, ids) |p, id| {
        try p.send_call(io, &minter, .{
            .question = 100,
            .target = id,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.echo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        frames += 1;
        while ((try vat.sync(io)).frames_received < frames) try io.sleep(.fromMilliseconds(1), .awake);
    }
    var done: std.atomic.Value(bool) = .init(false);
    var finisher = try io.concurrent(DeferEchoes.finish_all_task, .{ &impl, io, &done });
    defer finisher.await(io);
    for (1..4) |q| try other.send_finish(io, @intCast(q), true);
    for (0..2000) |_| {
        if (done.load(.acquire)) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else {
        for (taken.items) |s| vat.slots_free.put(io, s);
        taken.clearRetainingCapacity();
        return error.FinishesUnread;
    }
    for ([2]*Raw{ &raw, &other }) |p| {
        var reply = try p.next_return(100);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        if (ret.which() == .results) continue;
        try testing.expectEqual(.overloaded, (try ret.get_exception()).get_type());
    }
}

test "a call read into a session's own slot leaves its reader one" {
    for (drivers) |driver| try test_finishes_with_one_slot_free(driver);
}

/// Defers each `echo`, and returns its capability once told to: results
/// holding a capability keep their slot until the peer's `Finish`.
const DeferEchoes = struct {
    held: [8]rpc.Deferred(MoreStuff.Methods.echo) = undefined,
    count: u32 = 0,
    mutex: Io.Mutex = .init,

    pub const partial = true;

    pub fn echo(self: *DeferEchoes, call: rpc.Call(MoreStuff.Methods.echo)) rpc.Error!void {
        self.mutex.lockUncancelable(testing.io);
        defer self.mutex.unlock(testing.io);
        self.held[self.count] = call.defer_return();
        self.count += 1;
    }

    fn finish_all_task(self: *DeferEchoes, io: Io, done: *std.atomic.Value(bool)) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.held[0..self.count]) |*d| {
            const cap = (d.params() catch unreachable).get_cap() catch unreachable;
            (d.results(io) catch unreachable).set_cap(cap) catch unreachable;
            d.finish(io);
        }
        self.count = 0;
        done.store(true, .release);
    }
};

/// A reader of `SlotStack.take_or` in a task of its own, with its own
/// reserve, as a std.Io session's reader waits for a slot.
const SlotReader = struct {
    reserve: std.atomic.Value(u32) = .init(std.math.maxInt(u32)),
    ended: std.atomic.Value(bool) = .init(false),
    r: rpc.Vat.SlotStack.Reader = .{},
    /// The slot it took, `null_got` for none, or `waiting`.
    got: std.atomic.Value(u32) = .init(waiting),

    const waiting = std.math.maxInt(u32) - 1;
    const null_got = std.math.maxInt(u32) - 2;

    fn run(p: *SlotReader, st: *rpc.Vat.SlotStack, io: Io) void {
        const got = st.take_or(io, &p.reserve, &p.ended, &p.r) catch return;
        p.got.store(got orelse null_got, .release);
    }

    fn wait_queued(p: *SlotReader, st: *rpc.Vat.SlotStack, io: Io) !void {
        for (0..2000) |_| {
            st.mutex.lockUncancelable(io);
            const queued = p.r.queued;
            st.mutex.unlock(io);
            if (queued) return;
            try io.sleep(.fromMilliseconds(1), .awake);
        } else return error.NotQueued;
    }

    fn wait_got(p: *SlotReader, io: Io) !u32 {
        for (0..2000) |_| {
            const got = p.got.load(.acquire);
            if (got != waiting) return got;
            try io.sleep(.fromMilliseconds(1), .awake);
        } else return error.ReaderNotWoken;
    }
};

test "a slot a task puts back wakes a reader waiting for one" {
    const io = testing.io;
    var below: [8]u32 = undefined;
    var st: rpc.Vat.SlotStack = .{ .below = &below };
    var p: SlotReader = .{};
    var task = try io.concurrent(SlotReader.run, .{ &p, &st, io });
    defer task.cancel(io);
    try p.wait_queued(&st, io);
    st.put(io, 3);
    try testing.expectEqual(3, try p.wait_got(io));
}

test "a reader woken for a slot that leaves with its own passes the wake on" {
    const io = testing.io;
    var below: [8]u32 = undefined;
    var st: rpc.Vat.SlotStack = .{ .below = &below };
    var first: SlotReader = .{};
    var second: SlotReader = .{};
    var a = try io.concurrent(SlotReader.run, .{ &first, &st, io });
    defer a.cancel(io);
    try first.wait_queued(&st, io);
    var b = try io.concurrent(SlotReader.run, .{ &second, &st, io });
    defer b.cancel(io);
    try second.wait_queued(&st, io);
    // The first reader's own slot frees with no wake of its own yet: the
    // put wakes it, and it takes its own, leaving slot 5 to the second.
    first.reserve.store(100, .seq_cst);
    st.put(io, 5);
    try testing.expectEqual(100, try first.wait_got(io));
    try testing.expectEqual(5, try second.wait_got(io));
}

test "closing the slots wakes every waiting reader" {
    const io = testing.io;
    var below: [8]u32 = undefined;
    var st: rpc.Vat.SlotStack = .{ .below = &below };
    var readers: [2]SlotReader = .{ .{}, .{} };
    var a = try io.concurrent(SlotReader.run, .{ &readers[0], &st, io });
    defer a.cancel(io);
    var b = try io.concurrent(SlotReader.run, .{ &readers[1], &st, io });
    defer b.cancel(io);
    for (&readers) |*p| try p.wait_queued(&st, io);
    st.close(io);
    for (&readers) |*p| try testing.expectEqual(SlotReader.null_got, try p.wait_got(io));
}

test "a session's own slot wakes its reader, not the first waiting" {
    const io = testing.io;
    var below: [8]u32 = undefined;
    var st: rpc.Vat.SlotStack = .{ .below = &below };
    var first: SlotReader = .{};
    var second: SlotReader = .{};
    var a = try io.concurrent(SlotReader.run, .{ &first, &st, io });
    defer a.cancel(io);
    try first.wait_queued(&st, io);
    var b = try io.concurrent(SlotReader.run, .{ &second, &st, io });
    defer b.cancel(io);
    try second.wait_queued(&st, io);
    // As `reserve_put` frees the second reader's own slot.
    second.reserve.store(100, .seq_cst);
    st.wake(io, &second.r);
    try testing.expectEqual(100, try second.wait_got(io));
    try testing.expectEqual(SlotReader.waiting, first.got.load(.acquire));
}

// As "returns parked while replies are held go on with answers full", with
// a call and then a `Release` of its target parked behind the returns. Once
// the replies are written, the returns go on while answers are still full,
// so the call parks again: the `Release` behind it must stay parked too,
// or it is handled before the call it follows (E-order).
test "frames behind a call that parks again stay parked behind it" {
    const io = testing.io;
    var count: Counter = .init(0);
    var impl: TestMoreStuffImpl = .{ .io = io, .call_count = &count };
    defer impl.deinit();
    var options = Pair.options;
    options.slots_max = rpc.Vat.slots_min(options);
    options.bootstrap = rpc.Server.of(MoreStuff, &impl);
    var vat: rpc.Vat = undefined;
    try vat.init(testing.allocator, io, options);
    defer vat.deinit();
    impl.vat = &vat;
    const a, const b = try loopback(io);
    defer a.close(io);
    defer b.close(io);
    var d: HandDriver = .{ .vat = &vat, .session = try vat.session_take(io), .stream = b, .reader = undefined };
    d.reader = b.reader(io, &d.read_buffer);
    vat.apply(.{ .open = .{ .session = d.session } });
    var peer: Raw = .{ .node = undefined, .stream = a, .reader = undefined, .session = d.session };
    peer.reader = a.reader(io, &peer.read_buffer);
    var minter: Minter = undefined;
    try minter.init(io);
    defer minter.deinit();
    try peer.send_bootstrap(io, 0);
    try d.read(io);
    try d.write(io, false, 64);
    const target = try peer.return_export(0);
    try peer.send_finish(io, 0, false);
    try d.read(io);
    const calls = options.calls_max;
    for (1..calls + 1) |question| {
        try peer.send_call(io, &minter, .{
            .question = @intCast(question),
            .target = target,
            .interface_id = MoreStuff.type_id,
            .method_id = MoreStuff.Methods.call_foo.id,
            .caps = &.{.{ .sender_hosted = 7 }},
        });
        try d.read(io);
        try d.write(io, question == calls, 64);
    }
    const s = &vat.sessions[d.session];
    var callbacks: [Pair.options.calls_max]u32 = undefined;
    for (callbacks[0..calls]) |*q| q.* = try peer.next_call();
    try peer.send_return_caps(io, &minter, callbacks[0], &.{});
    try peer.send_call(io, &minter, .{
        .question = 50,
        .target = target,
        .interface_id = MoreStuff.type_id,
        .method_id = MoreStuff.Methods.get_null.id,
    });
    {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        const release = try (try msg.init_root(rpc.wire.Message)).init_release();
        release.set_id(target);
        release.set_reference_count(1);
        try peer.send_message(io, &msg);
    }
    // The return, the call and the release park behind the held replies.
    for (0..3) |_| try d.read(io);
    var parked: u32 = 0;
    var at = s.parked.head;
    while (at != std.math.maxInt(u32)) : (at = vat.slots[at].next) parked += 1;
    try testing.expectEqual(3, parked);
    d.release(io);
    parked = 0;
    at = s.parked.head;
    while (at != std.math.maxInt(u32)) : (at = vat.slots[at].next) parked += 1;
    // The call parked again, and the release behind it.
    try testing.expectEqual(2, parked);
    for (callbacks[1..calls]) |q| try peer.send_return_caps(io, &minter, q, &.{});
    // Read as slots free: the tasks ending the calls take some meanwhile.
    var unread: u32 = calls - 1;
    for (0..2000) |_| {
        d.step(io);
        try d.write(io, false, 64);
        if (unread > 0) {
            if (d.read(io)) unread -= 1 else |err| if (err != error.NoSlot) return err;
        }
        if (unread == 0 and s.answers_pending == 0 and s.parked.head == std.math.maxInt(u32) and
            vat.handles.load(.acquire) == 0) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.CallsStalled;
}

/// Each event of a session carries the context it was attached with, the
/// `open` too, which can come before `attach_over` returns the session.
fn test_session_context(driver: Driver) !void {
    const io = testing.io;
    var events: SessionEvents = .{};
    var options = Pair.options;
    options.on_session = .{ .context = &events, .call = SessionEvents.record };
    var node: Node = undefined;
    var actors: Io.Group = .init;
    var connections: Io.Group = .init;
    try node.start(io, driver, options, &actors);
    defer {
        node.stop(io);
        connections.cancel(io);
        actors.cancel(io);
        node.deinit();
    }
    var names = [2]u8{ 'a', 'b' };
    var sessions: [2]u16 = undefined;
    var peers: [2]Io.net.Stream = undefined;
    for (&names, &sessions, &peers) |*name, *session, *peer| {
        const a, const b = try loopback(io);
        peer.* = a;
        const transport: rpc.Transport = .{ .context = name };
        session.* = switch (driver) {
            .io => try rpc.IoDriver.attach_over(&node.vat, io, &connections, b, transport),
            .uring => if (builtin.os.tag == .linux) try node.uring.attach_over(io, b, transport) else unreachable,
            else => unreachable,
        };
    }
    defer peers[1].close(io);
    // The first peer goes: its session aborts and closes.
    peers[0].close(io);
    while ((try node.vat.metrics(io)).sessions_open > 1 or events.count < 4) {
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    for (events.events[0..events.count]) |e| {
        const i: usize = if (e.session == sessions[0]) 0 else 1;
        try testing.expectEqual(sessions[i], e.session);
        try testing.expectEqual(@as(?*anyopaque, &names[i]), e.context);
    }
}

test "a session's events carry the context it was attached with" {
    for (drivers) |driver| try test_session_context(driver);
}

/// A message the vat does not handle, of exactly `message_bytes_max`, is
/// echoed as `unimplemented`, as C++ echoes it, though the echo is larger.
fn test_echo_at_the_limit(driver: Driver) !void {
    const io = testing.io;
    var raw: Raw = undefined;
    try raw.init(io, driver, null);
    defer raw.deinit(io);
    const max = Pair.options.message_bytes_max;
    var blob: u32 = max - 256;
    var sent = false;
    // One segment, as a far pointer the echo's copy drops would make room.
    const buffer = try testing.allocator.alignedAlloc(u8, .@"8", max);
    defer testing.allocator.free(buffer);
    for (0..4) |_| {
        var msg: capnp.MessageBuilder = try .init_buffer(testing.allocator, buffer);
        defer msg.deinit();
        const provide = try (try msg.init_root(rpc.wire.Message)).init_provide();
        provide.set_question_id(1);
        (try provide.init_target()).set_imported_cap(0);
        const data = try testing.allocator.alloc(u8, blob);
        defer testing.allocator.free(data);
        @memset(data, 0xa5);
        try provide.get_recipient().set_data(data);
        var out: std.Io.Writer.Allocating = .init(testing.allocator);
        defer out.deinit();
        try capnp.write_message(&out.writer, &msg);
        const size: u32 = @intCast(out.written().len);
        try testing.expectEqual(0, std.mem.readInt(u32, out.written()[0..4], .little));
        if (size == max) {
            try raw.send_message(io, &msg);
            sent = true;
            break;
        }
        blob = blob + max - size;
    }
    try testing.expect(sent);
    var echo = try raw.next_kind(.unimplemented);
    defer echo.deinit();
    const inner = try (try echo.get_root(rpc.wire.Message)).get_unimplemented();
    try testing.expectEqual(1, (try inner.get_provide()).get_question_id());
    try testing.expectEqual(1, (try raw.node.vat.metrics(io)).sessions_open);
}

test "a message the vat does not handle at the size limit is echoed" {
    for (drivers) |driver| try test_echo_at_the_limit(driver);
}

/// A session's exception reasons are indexed in u16: options with
/// `calls_max + caps_max` near or past 65535 still start, and an exception
/// keeps its reason.
fn test_reasons_fill_u16(driver: Driver) !void {
    const io = testing.io;
    for ([_]u16{ 65535 - 16, 65535 }) |caps| {
        var options = Pair.options;
        options.sessions_max = 1;
        options.calls_max = 16;
        options.caps_max = caps;
        try testing.expectEqual(null, rpc.Vat.options_error(options));
        var r: RawMoreStuff = undefined;
        try r.init(io, driver, options);
        defer r.deinit(io);
        try r.call(io, .{
            .question = 1,
            .target = 0,
            .interface_id = MoreStuff.type_id,
            .method_id = 999,
        });
        var reply = try r.raw.next_return(1);
        defer reply.deinit();
        const ret = try (try reply.get_root(rpc.wire.Message)).get_return();
        const e = try ret.get_exception();
        try testing.expectEqualStrings("method not implemented", try e.get_reason());
    }
}

test "options whose reasons fill u16 start, and exceptions keep their reasons" {
    for (drivers) |driver| try test_reasons_fill_u16(driver);
}

test "options_error names the rule options break, as init would" {
    try testing.expectEqual(null, rpc.Vat.options_error(Pair.options));
    const Case = struct { rpc.Options, []const u8 };
    const bytes_rule = "message_bytes_max must be at least 16 KiB and a multiple of 8";
    var cases = [_]Case{
        .{ Pair.options, bytes_rule },
        .{ Pair.options, bytes_rule },
        .{ Pair.options, "sessions_max out of range" },
        .{ Pair.options, "sessions_max out of range" },
        .{ Pair.options, "calls_max must be positive" },
        .{ Pair.options, "caps_max must be positive" },
        .{ Pair.options, "caps_per_message_max must be positive" },
    };
    cases[0][0].message_bytes_max = 16 * 1024 - 8;
    cases[1][0].message_bytes_max = 16 * 1024 + 4;
    cases[2][0].sessions_max = 0;
    cases[3][0].sessions_max = std.math.maxInt(u16) - 1;
    cases[4][0].calls_max = 0;
    cases[5][0].caps_max = 0;
    cases[6][0].caps_per_message_max = 0;
    for (cases) |c| try testing.expectEqualStrings(c[1], rpc.Vat.options_error(c[0]) orelse "null");
    var o = Pair.options;
    o.slots_max = rpc.Vat.slots_min(o) - 1;
    try testing.expectEqualStrings("slots_max is below slots_min(options)", rpc.Vat.options_error(o).?);
    o = Pair.options;
    o.sessions_max = 60000;
    o.calls_max = 1000;
    o.caps_max = 60000;
    try testing.expectEqualStrings("the options need tables or slots past u32 sizes", rpc.Vat.options_error(o).?);
    var vat: rpc.Vat = undefined;
    try testing.expectError(error.OutOfMemory, vat.init(testing.allocator, testing.io, o));
    // A session's records ring is a power of two past its records.
    o = Pair.options;
    o.sessions_max = 1;
    o.calls_max = 65535;
    o.caps_max = 1;
    o.caps_per_message_max = 16384;
    try testing.expectEqualStrings("the options need tables or slots past u32 sizes", rpc.Vat.options_error(o).?);
    // A slot holds `message_bytes_max` and the echo's 16 bytes.
    for ([_]u32{ 0xFFFF_FFF0, 0xFFFF_FFF8 }) |bytes| {
        o = Pair.options;
        o.message_bytes_max = bytes;
        try testing.expectEqualStrings("the options need tables or slots past u32 sizes", rpc.Vat.options_error(o).?);
        try testing.expectError(error.OutOfMemory, vat.init(testing.allocator, testing.io, o));
    }
}
