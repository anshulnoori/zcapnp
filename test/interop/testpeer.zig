//! The Zig side of test/interop/testpeer.c++: it serves TestMoreStuff as the
//! C++ reference's TestMoreStuffImpl does, for the methods the scenarios
//! use, or runs those scenarios as a client.
//!
//!     testpeer server [--uring] 127.0.0.1:0   prints "Listening on port N..."
//!     testpeer client [--uring] 127.0.0.1:N   prints PASS for each scenario
//!     testpeer tail-server, testpeer tail-client   the same, for
//!                                     TestTailCallerImpl
//!     testpeer pipeline-server, testpeer pipeline-client   the same, for
//!                                     TestPipelineImpl
//!     testpeer stream-server, testpeer stream-client   the same, for
//!                                     TestStreaming
//!
//! The scenarios are ports of rpc-test.c++ cases: Basic, Embargo,
//! PromiseResolve, CallBrokenPromise, EmbargoNull, SendTwice, and a method
//! that throws; against a tail caller, TailCall and TailCallCancel; and
//! against a pipeline server, "RPC context.setPipeline"; and against a
//! streaming server, a long stream under flow control and a stream call
//! that fails.
//!
//! On either driver, either role runs over WebSocket or TLS too, as
//! testpeer.c++ does: see `transport_from_env`.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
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
const TestCallOrder = t.TestCallOrder;
const MoreStuff = t.TestMoreStuff;
const TestPipeline = t.TestPipeline;
const TestExtends = t.TestExtends;
const TailCaller = t.TestTailCaller;
const TailCallee = t.TestTailCallee;
const Streaming = t.TestStreaming;
const Counter = std.atomic.Value(u32);

const options: rpc.Options = .{
    .sessions_max = 4,
    .calls_max = 8,
    .message_bytes_max = 64 * 1024,
};

const Driver = enum { io, uring };

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3 or args.len > 4) return usage();
    const uring = args.len == 4 and std.mem.eql(u8, args[2], "--uring");
    const driver: Driver = if (uring) .uring else .io;
    if (args.len == 4 and driver != .uring) return usage();
    const address = try parse_address(args[args.len - 1]);
    const mode = args[1];
    transport = try transport_from_env(init, std.mem.endsWith(u8, mode, "server"));
    defer ca_bundle.deinit(init.gpa);
    if (std.mem.eql(u8, mode, "server")) {
        var impl: TestMoreStuffImpl = .{ .io = io };
        return serve(io, address, driver, rpc.Server.of(MoreStuff, &impl));
    }
    if (std.mem.eql(u8, mode, "client")) return run_client(io, address, driver);
    if (std.mem.eql(u8, mode, "tail-server")) {
        var impl: TestTailCallerImpl = .{ .io = io };
        return serve(io, address, driver, rpc.Server.of(TailCaller, &impl));
    }
    if (std.mem.eql(u8, mode, "tail-client")) return run_tail_client(io, address, driver);
    if (std.mem.eql(u8, mode, "pipeline-server")) {
        var node: Node = .{ .driver = driver };
        var impl: TestPipelineImpl = .{ .io = io, .vat = &node.vat };
        return serve_node(io, address, &node, rpc.Server.of(TestPipeline, &impl));
    }
    if (std.mem.eql(u8, mode, "pipeline-client")) return run_pipeline_client(io, address, driver);
    if (std.mem.eql(u8, mode, "stream-server")) {
        var impl: StreamingServer = .{ .io = io };
        return serve(io, address, driver, rpc.Server.of(Streaming, &impl));
    }
    if (std.mem.eql(u8, mode, "stream-client")) return run_stream_client(io, address, driver);
    return usage();
}

/// What `Node.attach` runs over, from `transport_from_env`.
var transport: rpc.IoDriver.Transport = .{};
var ca_bundle: std.crypto.Certificate.Bundle = .empty;
var ca_lock: Io.RwLock = .init;

/// The transport testpeer.c++ reads: $TESTPEER_TRANSPORT is unset for plain
/// TCP, or "ws", "tls" or "wss". A client trusts the certificate in
/// $TESTPEER_TLS_CA, issued for "localhost". TLS has no server here: Zig's
/// std library has only its client.
fn transport_from_env(init: std.process.Init, server: bool) !rpc.IoDriver.Transport {
    const name = init.environ_map.get("TESTPEER_TRANSPORT") orelse return .{};
    const tls = std.mem.eql(u8, name, "tls") or std.mem.eql(u8, name, "wss");
    const ws = std.mem.eql(u8, name, "ws") or std.mem.eql(u8, name, "wss");
    if (!tls and !ws) return error.Usage;
    var chosen: rpc.IoDriver.Transport = .{};
    if (ws) chosen.websocket = if (server) .server else .{ .client = .{ .host = "localhost" } };
    if (tls) {
        if (server) return error.Unsupported;
        const path = init.environ_map.get("TESTPEER_TLS_CA") orelse return error.Usage;
        const now = Io.Timestamp.now(init.io, .real);
        try ca_bundle.addCertsFromFilePath(init.gpa, init.io, now, .cwd(), path);
        chosen.tls = .{
            .host = .{ .explicit = "localhost" },
            .ca = .{ .bundle = .{ .gpa = init.gpa, .io = init.io, .lock = &ca_lock, .bundle = &ca_bundle } },
        };
    }
    return chosen;
}

fn usage() error{Usage} {
    std.debug.print(
        "usage: testpeer MODE [--uring] HOST:PORT\n",
        .{},
    );
    return error.Usage;
}

fn parse_address(text: []const u8) !Io.net.IpAddress {
    const colon = std.mem.findScalarLast(u8, text, ':') orelse return error.Usage;
    const port = try std.fmt.parseInt(u16, text[colon + 1 ..], 10);
    return Io.net.IpAddress.parse(text[0..colon], port);
}

/// A vat run by either driver.
const Node = struct {
    vat: rpc.Vat = undefined,
    driver: Driver,
    uring: if (builtin.os.tag == .linux) rpc.UringDriver else void = undefined,
    actors: Io.Group = .init,
    connections: Io.Group = .init,

    fn start(node: *Node, io: Io, o: rpc.Options) !void {
        try node.vat.init(std.heap.page_allocator, io, o);
        switch (node.driver) {
            .io => try node.actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
            .uring => if (builtin.os.tag == .linux) {
                try node.uring.init(&node.vat, std.heap.page_allocator);
                try node.actors.concurrent(io, run_uring, .{&node.uring});
            } else return error.Unsupported,
        }
    }

    fn run_uring(driver: *rpc.UringDriver) void {
        driver.run() catch |err| std.debug.panic("io_uring driver failed: {t}", .{err});
    }

    fn attach_or_close(node: *Node, io: Io, stream: Io.net.Stream) void {
        _ = node.attach(io, stream) catch |err| {
            std.debug.print("refused a connection: {t}\n", .{err});
            stream.close(io);
        };
    }

    fn stop(node: *Node, io: Io) void {
        if (builtin.os.tag == .linux and node.driver == .uring) node.uring.shutdown(io);
        node.connections.cancel(io);
        node.actors.cancel(io);
    }

    fn attach(node: *Node, io: Io, stream: Io.net.Stream) !u16 {
        return switch (node.driver) {
            .io => rpc.IoDriver.attach_over(&node.vat, io, &node.connections, stream, transport),
            .uring => if (builtin.os.tag == .linux) node.uring.attach_over(io, stream, transport) else unreachable,
        };
    }
};

/// `TestInterfaceImpl` in `test-util.c++`.
const TestInterfaceImpl = struct {
    count: *Counter,

    pub const partial = true;

    pub fn foo(self: *TestInterfaceImpl, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = self.count.fetchAdd(1, .monotonic);
        const params = try call.params();
        if (params.get_i() != 123 or !params.get_j()) return error.Failed;
        try (try call.results()).set_x("foo");
    }
};

/// `TestCallOrderImpl` in `test-util.c++`.
const TestCallOrderImpl = struct {
    count: u32 = 0,

    pub fn get_call_sequence(
        self: *TestCallOrderImpl,
        call: rpc.Call(TestCallOrder.Methods.get_call_sequence),
    ) rpc.Error!void {
        (try call.results()).set_n(self.count);
        self.count += 1;
    }
};

// ---------------------------------------------------------------------------
// Server

/// `TestMoreStuffImpl` in `test-util.c++`, for the methods the scenarios
/// use. A method that calls another capability defers its return and
/// finishes in a task, since methods run on the actor and must not wait.
const TestMoreStuffImpl = struct {
    io: Io,
    call_count: u32 = 0,
    held: rpc.Client = .{},
    tasks: Io.Group = .init,

    pub const partial = true;
    const Self = @This();
    const M = MoreStuff.Methods;

    pub fn get_call_sequence(
        self: *Self,
        call: rpc.Call(TestCallOrder.Methods.get_call_sequence),
    ) rpc.Error!void {
        (try call.results()).set_n(self.call_count);
        self.call_count += 1;
    }

    pub fn call_foo(self: *Self, call: rpc.Call(M.call_foo)) rpc.Error!void {
        self.call_count += 1;
        try self.spawn_foo(call.defer_return(), (try (try call.params()).get_cap()).raw.dup());
    }

    /// Calls to a promise wait for it to resolve, so this is `call_foo`.
    pub fn call_foo_when_resolved(self: *Self, call: rpc.Call(M.call_foo_when_resolved)) rpc.Error!void {
        self.call_count += 1;
        try self.spawn_foo(call.defer_return(), (try (try call.params()).get_cap()).raw.dup());
    }

    pub fn hold(self: *Self, call: rpc.Call(M.hold)) rpc.Error!void {
        self.call_count += 1;
        const cap = (try (try call.params()).get_cap()).raw.dup();
        self.held.release(self.io);
        self.held = cap;
    }

    pub fn call_held(self: *Self, call: rpc.Call(M.call_held)) rpc.Error!void {
        self.call_count += 1;
        try self.spawn_foo(call.defer_return(), self.held.dup());
    }

    pub fn get_held(self: *Self, call: rpc.Call(M.get_held)) rpc.Error!void {
        self.call_count += 1;
        try (try call.results()).set_cap(.{ .raw = self.held });
    }

    pub fn echo(self: *Self, call: rpc.Call(M.echo)) rpc.Error!void {
        self.call_count += 1;
        try (try call.results()).set_cap(try (try call.params()).get_cap());
    }

    pub fn get_null(self: *Self, call: rpc.Call(M.get_null)) rpc.Error!void {
        _ = self;
        _ = try call.results();
    }

    pub fn throw_exception(self: *Self, call: rpc.Call(M.throw_exception)) rpc.Error!void {
        _ = self;
        _ = call;
        return error.Failed;
    }

    fn spawn_foo(self: *Self, deferred: anytype, cap: rpc.Client) rpc.Error!void {
        const finish = FooFinish(@TypeOf(deferred)).run;
        self.tasks.concurrent(self.io, finish, .{ self, deferred, cap }) catch {
            cap.release(self.io);
            var failing = deferred;
            failing.fail(self.io, .init(.overloaded, "no task"));
        };
    }

    /// Calls `foo(123, true)` on a capability, expects "foo", and returns
    /// "bar" from a deferred call.
    fn FooFinish(comptime D: type) type {
        return struct {
            fn run(self: *Self, deferred: D, cap: rpc.Client) Io.Cancelable!void {
                var d = deferred;
                defer cap.release(self.io);
                call_foo_on(self.io, .{ .raw = cap }) catch
                    return d.fail(self.io, .init(.failed, "foo failed"));
                const results = d.results(self.io) catch
                    return d.fail(self.io, .init(.failed, "results"));
                results.set_s("bar") catch return d.fail(self.io, .init(.failed, "s"));
                d.finish(self.io);
            }
        };
    }
};

fn call_foo_on(io: Io, cap: TestInterface.Client) !void {
    var request = try cap.foo(io);
    (try request.params()).set_i(123);
    (try request.params()).set_j(true);
    var promise = try request.send(io);
    defer promise.deinit(io);
    const response = try promise.wait(io);
    if (!std.mem.eql(u8, "foo", try (try response.results()).get_x())) return error.Failed;
}

/// `TestTailCallerImpl` in `test-util.c++`: tail-calls `foo` on its callee.
const TestTailCallerImpl = struct {
    io: Io,

    pub fn foo(self: *TestTailCallerImpl, call: rpc.Call(TailCaller.Methods.foo)) rpc.Error!void {
        const params = try call.params();
        const callee = (try params.get_callee()).raw;
        var request = try call.tail_request(callee, TailCallee.Methods.foo);
        errdefer request.deinit(self.io);
        const tail_params = try request.params();
        tail_params.set_i(params.get_i());
        try tail_params.set_t("from TestTailCaller");
        call.tail_call(&request);
    }
};

/// `TestExtendsImpl` in `test-util.c++`, for `foo` and `grault`.
const TestExtendsImpl = struct {
    pub const partial = true;

    pub fn foo(self: *TestExtendsImpl, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = self;
        const params = try call.params();
        if (params.get_i() != 321 or params.get_j()) return error.Failed;
        try (try call.results()).set_x("bar");
    }

    pub fn grault(
        self: *TestExtendsImpl,
        call: rpc.Call(TestExtends.Methods.grault),
    ) rpc.Error!void {
        _ = self;
        const results = try call.results();
        results.set_int32_field(-12345678);
        try results.set_text_field("foo");
    }
};

/// `TestPipelineImpl` in `test-util.c++`, for `getCapPipelineOnly`: it sets
/// a pipeline whose `outBox.cap` is a `TestExtendsImpl`, and never returns.
/// The deferred calls stay open until the process ends.
const TestPipelineImpl = struct {
    io: Io,
    vat: *rpc.Vat,
    extends: TestExtendsImpl = .{},

    pub const partial = true;

    pub fn get_cap_pipeline_only(
        self: *TestPipelineImpl,
        call: rpc.Call(TestPipeline.Methods.get_cap_pipeline_only),
    ) rpc.Error!void {
        const extends = rpc.Server.of(TestExtends, &self.extends);
        const client = try self.vat.local_client(self.io, extends);
        defer client.release(self.io);
        try (try (try call.pipeline()).init_out_box()).set_cap(.{ .raw = client });
        call.set_pipeline();
        _ = call.defer_return();
    }
};

/// testpeer.c++'s `StreamingServer`: each stream call ends from a task, so
/// the calls after it wait, and `do_stream_j(0)` fails, which fails every
/// later call.
const StreamingServer = struct {
    io: Io,
    i_sum: u32 = 0,
    j_sum: u32 = 0,
    tasks: Io.Group = .init,

    const Self = @This();
    const M = Streaming.Methods;

    pub fn do_stream_i(self: *Self, call: rpc.Call(M.do_stream_i)) rpc.Error!void {
        const i = (try call.params()).get_i();
        return self.finish_later(call.defer_return(), &self.i_sum, i);
    }

    pub fn do_stream_j(self: *Self, call: rpc.Call(M.do_stream_j)) rpc.Error!void {
        const j = (try call.params()).get_j();
        if (j == 0) return error.Failed;
        return self.finish_later(call.defer_return(), &self.j_sum, j);
    }

    pub fn finish_stream(self: *Self, call: rpc.Call(M.finish_stream)) rpc.Error!void {
        const results = try call.results();
        results.set_total_i(self.i_sum);
        results.set_total_j(self.j_sum);
    }

    /// Adds `value` to `sum` and finishes the call, from a task. The next
    /// call starts only after, so the sums need no lock.
    fn finish_later(self: *Self, deferred: anytype, sum: *u32, value: u32) rpc.Error!void {
        const D = @TypeOf(deferred);
        const Task = struct {
            fn run(io: Io, d: D, s: *u32, v: u32) Io.Cancelable!void {
                var finishing = d;
                s.* += v;
                finishing.finish(io);
            }
        };
        self.tasks.concurrent(self.io, Task.run, .{ self.io, deferred, sum, value }) catch {
            var failing = deferred;
            failing.fail(self.io, .init(.overloaded, "no task to finish the call"));
        };
    }
};

fn serve(io: Io, address: Io.net.IpAddress, driver: Driver, bootstrap: rpc.Server) !void {
    var node: Node = .{ .driver = driver };
    return serve_node(io, address, &node, bootstrap);
}

/// Serves `bootstrap` on `node`, for a server that needs its vat.
fn serve_node(io: Io, address: Io.net.IpAddress, node: *Node, bootstrap: rpc.Server) !void {
    var o = options;
    o.bootstrap = bootstrap;
    try node.start(io, o);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    try out.interface.print("Listening on port {d}...\n", .{listener.socket.address.getPort()});
    try out.interface.flush();
    // A server: it runs until the process is killed.
    while (true) {
        const stream = try listener.accept(io);
        // Its own task: on io_uring the handshakes run in the attaching
        // task, and a slow one must not hold back the next accept.
        node.connections.concurrent(io, Node.attach_or_close, .{ node, io, stream }) catch
            stream.close(io);
    }
}

// ---------------------------------------------------------------------------
// Client

fn run_client(io: Io, address: Io.net.IpAddress, driver: Driver) !void {
    var node: Node = .{ .driver = driver };
    try node.start(io, options);
    defer node.stop(io);
    const stream = try address.connect(io, .{ .mode = .stream });
    const session = try node.attach(io, stream);
    const client: MoreStuff.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer client.raw.release(io);
    var out_buffer: [256]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    const Scenario = struct {
        name: []const u8,
        run: *const fn (*rpc.Vat, Io, MoreStuff.Client) anyerror!void,
    };
    const scenarios = [_]Scenario{
        .{ .name = "basic", .run = basic },
        .{ .name = "embargo", .run = embargo },
        .{ .name = "promise resolve", .run = promise_resolve },
        .{ .name = "broken promise", .run = broken_promise },
        .{ .name = "embargo null", .run = embargo_null },
        .{ .name = "send twice", .run = send_twice },
        .{ .name = "exception", .run = exception },
    };
    for (scenarios) |scenario| {
        scenario.run(&node.vat, io, client) catch |err| {
            std.debug.print("FAIL {s}: {t}\n", .{ scenario.name, err });
            return err;
        };
        try out.interface.print("PASS {s}\n", .{scenario.name});
        try out.interface.flush();
    }
}

fn run_tail_client(io: Io, address: Io.net.IpAddress, driver: Driver) !void {
    var node: Node = .{ .driver = driver };
    try node.start(io, options);
    defer node.stop(io);
    const stream = try address.connect(io, .{ .mode = .stream });
    const session = try node.attach(io, stream);
    const caller: TailCaller.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer caller.raw.release(io);
    var out_buffer: [256]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    const Scenario = struct {
        name: []const u8,
        run: *const fn (*rpc.Vat, Io, TailCaller.Client) anyerror!void,
    };
    const scenarios = [_]Scenario{
        .{ .name = "tail call", .run = tail_call },
        .{ .name = "tail call cancel", .run = tail_call_cancel },
    };
    for (scenarios) |scenario| {
        scenario.run(&node.vat, io, caller) catch |err| {
            std.debug.print("FAIL {s}: {t}\n", .{ scenario.name, err });
            return err;
        };
        try out.interface.print("PASS {s}\n", .{scenario.name});
        try out.interface.flush();
    }
}

fn run_pipeline_client(io: Io, address: Io.net.IpAddress, driver: Driver) !void {
    var node: Node = .{ .driver = driver };
    try node.start(io, options);
    defer node.stop(io);
    const stream = try address.connect(io, .{ .mode = .stream });
    const session = try node.attach(io, stream);
    const client: TestPipeline.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer client.raw.release(io);
    set_pipeline(io, client) catch |err| {
        std.debug.print("FAIL set pipeline: {t}\n", .{err});
        return err;
    };
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    try out.interface.print("PASS set pipeline\n", .{});
    try out.interface.flush();
}

/// "RPC context.setPipeline": calls pipelined on a call that never returns
/// reach the capability its method put in the pipeline.
fn set_pipeline(io: Io, client: TestPipeline.Client) !void {
    var promise = try send_now(try client.get_cap_pipeline_only(io), io);
    defer promise.deinit(io);
    const cap = try promise.pipeline().get_out_box().get_cap(io);
    defer cap.raw.release(io);
    var foo = try cap.foo(io);
    (try foo.params()).set_i(321);
    var foo_promise = try foo.send(io);
    defer foo_promise.deinit(io);
    const extends: TestExtends.Client = .{ .raw = cap.raw };
    var grault_promise = try send_now(try extends.grault(io), io);
    defer grault_promise.deinit(io);
    const response = try foo_promise.wait(io);
    if (!std.mem.eql(u8, "bar", try (try response.results()).get_x())) return error.Failed;
    const grault = try grault_promise.wait(io);
    if ((try grault.results()).get_int32_field() != -12345678) return error.Failed;
    // The original call never completes.
    if (promise.failure() != null) return error.Failed;
}

/// `TestTailCalleeImpl` in `test-util.c++`: echoes its params, with a fresh
/// call order capability.
const TestTailCalleeImpl = struct {
    io: Io,
    vat: *rpc.Vat,
    count: Counter = .init(0),
    order: TestCallOrderImpl = .{},

    pub fn foo(self: *TestTailCalleeImpl, call: rpc.Call(TailCallee.Methods.foo)) rpc.Error!void {
        _ = self.count.fetchAdd(1, .monotonic);
        const params = try call.params();
        const results = try call.results();
        results.set_i(@bitCast(params.get_i()));
        try results.set_t(try params.get_t());
        const c = try self.vat.local_client(self.io, rpc.Server.of(TestCallOrder, &self.order));
        defer c.release(self.io);
        try results.set_c(.{ .raw = c });
    }
};

/// `TestHangingTailCallee` in `rpc-test.c++`: never returns, until the
/// client sees it canceled and fails it.
const HangingTailCallee = struct {
    count: Counter = .init(0),
    deferred: ?rpc.Deferred(TailCallee.Methods.foo) = null,

    pub fn foo(self: *HangingTailCallee, call: rpc.Call(TailCallee.Methods.foo)) rpc.Error!void {
        self.deferred = call.defer_return();
        _ = self.count.fetchAdd(1, .release);
    }
};

/// `Rpc.TailCall`.
fn tail_call(vat: *rpc.Vat, io: Io, caller: TailCaller.Client) !void {
    var callee_impl: TestTailCalleeImpl = .{ .io = io, .vat = vat };
    const callee = try vat.local_client(io, rpc.Server.of(TailCallee, &callee_impl));
    var request = try caller.foo(io);
    (try request.params()).set_i(456);
    try (try request.params()).set_callee(.{ .raw = callee });
    callee.release(io);
    var promise = try request.send(io);
    defer promise.deinit(io);
    const c = try promise.pipeline().get_c(io);
    defer c.raw.release(io);
    var call0 = try call_sequence(io, c, 0);
    const response = try promise.wait(io);
    const results = try response.results();
    if (results.get_i() != 456) return error.Failed;
    if (!std.mem.eql(u8, "from TestTailCaller", try results.get_t())) return error.Failed;
    var call1 = try call_sequence(io, c, 1);
    if (try sequence_of(io, &call0) != 0) return error.OutOfOrder;
    if (try sequence_of(io, &call1) != 1) return error.OutOfOrder;
    var call2 = try call_sequence(io, try results.get_c(), 2);
    if (try sequence_of(io, &call2) != 2) return error.OutOfOrder;
    if (callee_impl.count.load(.monotonic) != 1) return error.Failed;
}

/// `Rpc.TailCallCancel`: dropping the call cancels its tail call here.
fn tail_call_cancel(vat: *rpc.Vat, io: Io, caller: TailCaller.Client) !void {
    var callee_impl: HangingTailCallee = .{};
    const callee = try vat.local_client(io, rpc.Server.of(TailCallee, &callee_impl));
    var request = try caller.foo(io);
    try (try request.params()).set_callee(.{ .raw = callee });
    callee.release(io);
    var promise = try request.send(io);
    try wait_until(io, &callee_impl, false);
    promise.deinit(io);
    try wait_until(io, &callee_impl, true);
    if (callee_impl.count.load(.monotonic) != 1) return error.Failed;
    callee_impl.deferred.?.fail(io, .init(.failed, "canceled"));
}

/// Waits up to ten seconds for the callee to be called, or canceled.
fn wait_until(io: Io, callee: *HangingTailCallee, canceled: bool) !void {
    for (0..10_000) |_| {
        if (callee.count.load(.acquire) == 1) {
            if (callee.deferred.?.is_canceled() == canceled) return;
        }
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.Timeout;
}

fn call_sequence(io: Io, cap: TestCallOrder.Client, expected: u32) !rpc.Promise(TestCallOrder.Methods.get_call_sequence) {
    var request = try cap.get_call_sequence(io);
    (try request.params()).set_expected(expected);
    return request.send(io);
}

fn sequence_of(io: Io, promise: *rpc.Promise(TestCallOrder.Methods.get_call_sequence)) !u32 {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    return (try response.results()).get_n();
}

/// Waits for a `getCallSequence` on the bootstrap: everything sent before
/// it has reached the server.
fn round_trip(io: Io, client: MoreStuff.Client) !void {
    var promise = try call_sequence(io, .{ .raw = client.raw }, 0);
    _ = try sequence_of(io, &promise);
}

fn expect_bar(io: Io, promise: anytype) !void {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    if (!std.mem.eql(u8, "bar", try (try response.results()).get_s())) return error.Failed;
}

fn basic(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .count = &count };
    const cap = try vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    var request = try client.call_foo(io);
    try (try request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var promise = try request.send(io);
    try expect_bar(io, &promise);
    if (count.load(.monotonic) != 1) return error.Failed;
}

fn embargo(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    var order: TestCallOrderImpl = .{};
    const cap = try vat.local_client(io, rpc.Server.of(TestCallOrder, &order));
    var early = try call_sequence(io, .{ .raw = client.raw }, 0);
    var echo_request = try client.echo(io);
    try (try echo_request.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var echo = try echo_request.send(io);
    defer echo.deinit(io);
    const pipeline = try echo.pipeline().get_cap(io);
    defer pipeline.raw.release(io);
    var calls: [6]rpc.Promise(TestCallOrder.Methods.get_call_sequence) = undefined;
    calls[0] = try call_sequence(io, pipeline, 0);
    calls[1] = try call_sequence(io, pipeline, 1);
    _ = try sequence_of(io, &early);
    calls[2] = try call_sequence(io, pipeline, 2);
    _ = try echo.wait(io);
    calls[3] = try call_sequence(io, pipeline, 3);
    calls[4] = try call_sequence(io, pipeline, 4);
    calls[5] = try call_sequence(io, pipeline, 5);
    for (&calls, 0..) |*call, i| {
        if (try sequence_of(io, call) != i) return error.OutOfOrder;
    }
}

fn promise_resolve(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    const promise = try rpc.new_promise(TestInterface.Client, vat);
    var request = try client.call_foo(io);
    try (try request.params()).set_cap(promise.client);
    var request2 = try client.call_foo_when_resolved(io);
    try (try request2.params()).set_cap(promise.client);
    promise.client.raw.release(io);
    var call = try request.send(io);
    var call2 = try request2.send(io);
    try round_trip(io, client);
    var chained: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .count = &chained };
    const local = try vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    promise.resolver.resolve(io, .{ .raw = local });
    local.release(io);
    try expect_bar(io, &call);
    try expect_bar(io, &call2);
    if (chained.load(.monotonic) != 2) return error.Failed;
}

fn broken_promise(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    const promise = try rpc.new_promise(TestInterface.Client, vat);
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
    try round_trip(io, client);
    promise.resolver.reject(io, .init(.failed, "foo"));
    if (call.wait(io)) |_| return error.Failed else |_| {}
    try round_trip(io, client);
}

fn embargo_null(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    _ = vat;
    var promise = try send_now(try client.get_null(io), io);
    defer promise.deinit(io);
    const cap = try promise.pipeline().get_null_cap(io);
    defer cap.raw.release(io);
    var call0 = try call_sequence(io, .{ .raw = cap.raw }, 0);
    _ = try promise.wait(io);
    var call1 = try call_sequence(io, .{ .raw = cap.raw }, 1);
    if (sequence_of(io, &call0)) |_| return error.Failed else |_| {}
    if (sequence_of(io, &call1)) |_| return error.Failed else |_| {}
    try round_trip(io, client);
}

fn send_twice(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    var count: Counter = .init(0);
    var impl: TestInterfaceImpl = .{ .count = &count };
    const cap = try vat.local_client(io, rpc.Server.of(TestInterface, &impl));
    var request = try client.call_foo(io);
    var request2 = try client.call_foo(io);
    try (try request.params()).set_cap(.{ .raw = cap });
    try (try request2.params()).set_cap(.{ .raw = cap });
    cap.release(io);
    var call = try request.send(io);
    var call2 = try request2.send(io);
    try expect_bar(io, &call);
    try expect_bar(io, &call2);
    if (count.load(.monotonic) != 2) return error.Failed;
}

fn exception(vat: *rpc.Vat, io: Io, client: MoreStuff.Client) !void {
    _ = vat;
    var promise = try send_now(try client.throw_exception(io), io);
    defer promise.deinit(io);
    if (promise.wait(io)) |_| return error.Failed else |_| {}
    try round_trip(io, client);
}

// ---------------------------------------------------------------------------
// Streaming client

/// Stream calls in the long stream, as in testpeer.c++.
const stream_count = 1000;

fn run_stream_client(io: Io, address: Io.net.IpAddress, driver: Driver) !void {
    var node: Node = .{ .driver = driver };
    try node.start(io, options);
    defer node.stop(io);
    const stream = try address.connect(io, .{ .mode = .stream });
    const session = try node.attach(io, stream);
    const client: Streaming.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer client.raw.release(io);
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    const Scenario = struct {
        name: []const u8,
        run: *const fn (Io, Streaming.Client) anyerror!void,
    };
    // The failure breaks the server's capability, so it goes last.
    const scenarios = [_]Scenario{
        .{ .name = "stream", .run = stream_all },
        .{ .name = "stream failure", .run = stream_failure },
    };
    for (scenarios) |scenario| {
        scenario.run(io, client) catch |err| {
            std.debug.print("FAIL {s}: {t}\n", .{ scenario.name, err });
            return err;
        };
        try out.interface.print("PASS {s}\n", .{scenario.name});
        try out.interface.flush();
    }
}

/// Streams `do_stream_i(1)` to `do_stream_i(stream_count)` under flow
/// control, then checks the server ran them all before `finish_stream`.
fn stream_all(io: Io, client: Streaming.Client) !void {
    var total: u32 = 0;
    for (1..stream_count + 1) |n| {
        const i: u32 = @intCast(n);
        var request = try client.do_stream_i(io);
        (try request.params()).set_i(i);
        try request.send_stream(io);
        total += i;
    }
    var finish = try send_now(try client.finish_stream(io), io);
    defer finish.deinit(io);
    const response = try finish.wait(io);
    const results = try response.results();
    if (results.get_total_i() != total or results.get_total_j() != 0) return error.WrongTotal;
}

/// `do_stream_j(0)` fails on the server, and so do the calls after it.
fn stream_failure(io: Io, client: Streaming.Client) !void {
    var request = try client.do_stream_j(io);
    (try request.params()).set_j(0);
    // The window may let it go on before the server fails it.
    request.send_stream(io) catch {};
    var finish = try send_now(try client.finish_stream(io), io);
    defer finish.deinit(io);
    if (finish.wait(io)) |_| return error.FinishSucceeded else |_| {}
    var again = try client.do_stream_i(io);
    (try again.params()).set_i(1);
    if (again.send_stream(io)) |_| return error.StreamSucceeded else |_| {}
}
