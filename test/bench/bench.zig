//! The RPC benchmark peer: a `Bench` server, or a client that measures one
//! workload against a server and prints one line of results. `bench.c++`
//! is the C++ peer with the same command line and output.
//!
//!     bench server [--uring] [--large] ADDRESS
//!     bench client [--uring] [--large] ADDRESS latency CALLS
//!     bench client [--uring] [--large] ADDRESS rate DEPTH CALLS
//!     bench client [--uring] [--large] ADDRESS payload BYTES DEPTH CALLS
//!     bench idle ADDRESS COUNT
//!
//! `idle` opens COUNT connections that send nothing and holds them, so a
//! server can be measured while it serves idle peers; give that server
//! `--sessions=N` to admit them, which allows 16 calls in flight each.
//!
//! ADDRESS is `HOST:PORT` for TCP or `unix:PATH`. A server prints
//! `Listening on port N...` or `Listening...` once it accepts. `--large`
//! sizes message slots for 1 MiB payloads, and both sides must agree on it.
//! `--ws` runs the connection over WebSocket; a client's `--tls` and
//! `--wss` run it over TLS, and WebSocket over TLS, to a server that
//! terminates TLS with a certificate for "localhost" signed by the one in
//! $BENCH_TLS_CA.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const Io = std.Io;
const capnp = @import("capnp");
const rpc = capnp.rpc;
const Bench = @import("bench").Bench;

const Ping = Bench.Methods.ping;
const Push = Bench.Methods.push;

/// Calls in flight at most, and the slots for them.
const depth_max = 256;

/// Small messages: room for 256 calls in flight each way on one connection.
const options_small: rpc.Options = .{
    .sessions_max = 1,
    .calls_max = depth_max,
    .message_bytes_max = 16 * 1024,
    .caps_max = 16,
};

/// Messages up to 2 MiB, with few in flight.
const options_large: rpc.Options = .{
    .sessions_max = 1,
    .calls_max = 8,
    .message_bytes_max = 2 * 1024 * 1024,
    .caps_max = 16,
};

const Driver = enum { io, uring };

/// What `Node.attach` runs over, from the flags.
var transport: rpc.IoDriver.Transport = .{};
var ca_bundle: std.crypto.Certificate.Bundle = .empty;
var ca_lock: Io.RwLock = .init;

const Address = union(enum) { ip: Io.net.IpAddress, unix: Io.net.UnixAddress };

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    // Flags may come anywhere; the rest is the mode, address, and workload.
    var driver: Driver = .io;
    var options = options_small;
    var tls = false;
    var ws = false;
    var rest: [8][]const u8 = undefined;
    var count: usize = 0;
    for (args[1..]) |arg| {
        if (std.mem.eql(u8, arg, "--uring")) {
            driver = .uring;
        } else if (std.mem.startsWith(u8, arg, "--sessions=")) {
            const n = std.fmt.parseInt(u16, arg["--sessions=".len..], 10) catch return usage();
            if (n == 0) return usage();
            options.sessions_max = n;
            options.calls_max = 16;
        } else if (std.mem.eql(u8, arg, "--large")) {
            options = options_large;
        } else if (std.mem.eql(u8, arg, "--ws")) {
            ws = true;
        } else if (std.mem.eql(u8, arg, "--tls")) {
            tls = true;
        } else if (std.mem.eql(u8, arg, "--wss")) {
            ws = true;
            tls = true;
        } else if (std.mem.startsWith(u8, arg, "--") or count == rest.len) {
            return usage();
        } else {
            rest[count] = arg;
            count += 1;
        }
    }
    if (count < 2) return usage();
    const mode = rest[0];
    const address = try parse_address(rest[1]);
    const server = std.mem.eql(u8, mode, "server");
    if (ws) transport.websocket = if (server) .server else .{ .client = .{ .host = "localhost" } };
    if (tls) {
        if (server) return usage();
        const path = init.environ_map.get("BENCH_TLS_CA") orelse return usage();
        const now = Io.Timestamp.now(io, .real);
        try ca_bundle.addCertsFromFilePath(init.gpa, io, now, .cwd(), path);
        transport.tls = .{
            .host = .{ .explicit = "localhost" },
            .ca = .{ .bundle = .{
                .gpa = init.gpa,
                .io = io,
                .lock = &ca_lock,
                .bundle = &ca_bundle,
            } },
        };
    }
    defer ca_bundle.deinit(init.gpa);
    if (std.mem.eql(u8, mode, "server")) return serve(io, address, driver, options);
    if (std.mem.eql(u8, mode, "idle")) {
        if (count != 3) return usage();
        return idle(io, address, try std.fmt.parseInt(u32, rest[2], 10));
    }
    if (std.mem.eql(u8, mode, "client")) {
        return run_client(io, address, driver, options, rest[2..count]);
    }
    return usage();
}

fn usage() error{Usage} {
    std.debug.print("usage: see the comment at the top of test/bench/bench.zig\n", .{});
    return error.Usage;
}

fn parse_address(text: []const u8) !Address {
    if (std.mem.startsWith(u8, text, "unix:")) {
        return .{ .unix = try Io.net.UnixAddress.init(text["unix:".len..]) };
    }
    const colon = std.mem.findScalarLast(u8, text, ':') orelse return error.Usage;
    const port = try std.fmt.parseInt(u16, text[colon + 1 ..], 10);
    return .{ .ip = try Io.net.IpAddress.parse(text[0..colon], port) };
}

/// A vat run by either driver.
const Node = struct {
    vat: rpc.Vat = undefined,
    driver: Driver,
    uring: if (builtin.os.tag == .linux) rpc.UringDriver else void = undefined,
    actors: Io.Group = .init,
    connections: Io.Group = .init,

    fn start(node: *Node, io: Io, options: rpc.Options) !void {
        try node.vat.init(std.heap.page_allocator, io, options);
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

    fn attach(node: *Node, io: Io, stream: Io.net.Stream) !u16 {
        return switch (node.driver) {
            .io => rpc.IoDriver.attach_over(&node.vat, io, &node.connections, stream, transport),
            .uring => if (builtin.os.tag == .linux)
                node.uring.attach_over(io, stream, transport)
            else
                unreachable,
        };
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
};

// ---------------------------------------------------------------------------
// Server

const BenchImpl = struct {
    pub fn ping(self: *BenchImpl, call: rpc.Call(Ping)) rpc.Error!void {
        _ = self;
        (try call.results()).set_n((try call.params()).get_n());
    }

    pub fn push(self: *BenchImpl, call: rpc.Call(Push)) rpc.Error!void {
        _ = self;
        const data = try (try call.params()).get_data();
        (try call.results()).set_size(data.len);
    }
};

fn serve(io: Io, address: Address, driver: Driver, options: rpc.Options) !void {
    var impl: BenchImpl = .{};
    var o = options;
    o.bootstrap = rpc.Server.of(Bench, &impl);
    var node: Node = .{ .driver = driver };
    try node.start(io, o);
    var listener = switch (address) {
        .ip => |*a| try a.listen(io, .{ .reuse_address = true }),
        .unix => |*a| try a.listen(io, .{}),
    };
    defer listener.deinit(io);
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    switch (address) {
        .ip => try out.interface.print(
            "Listening on port {d}...\n",
            .{listener.socket.address.getPort()},
        ),
        .unix => try out.interface.writeAll("Listening...\n"),
    }
    try out.interface.flush();
    // A server: it runs until the process is killed.
    while (true) {
        const stream = try listener.accept(io);
        // Its own task: on io_uring the handshakes run in the attaching
        // task, and a slow one must not hold back the next accept.
        node.connections.concurrent(io, Node.attach_or_close, .{ &node, io, stream }) catch
            stream.close(io);
    }
}

// ---------------------------------------------------------------------------
// Client

fn run_client(
    io: Io,
    address: Address,
    driver: Driver,
    options: rpc.Options,
    args: []const []const u8,
) !void {
    if (args.len < 2) return usage();
    var node: Node = .{ .driver = driver };
    try node.start(io, options);
    defer node.stop(io);
    const stream = switch (address) {
        .ip => |*a| try a.connect(io, .{ .mode = .stream }),
        .unix => |*a| try a.connect(io),
    };
    const session = try node.attach(io, stream);
    const bench: Bench.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer bench.raw.release(io);

    var out_buffer: [256]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    const w = &out.interface;
    const number = std.fmt.parseInt;
    const workload = args[0];
    if (std.mem.eql(u8, workload, "latency")) {
        try latency(io, w, bench, try number(u32, args[1], 10));
    } else if (std.mem.eql(u8, workload, "rate") and args.len == 3) {
        try rate(io, w, bench, try number(u32, args[1], 10), try number(u32, args[2], 10));
    } else if (std.mem.eql(u8, workload, "payload") and args.len == 4) {
        const bytes = try number(u32, args[1], 10);
        const depth = try number(u32, args[2], 10);
        try payload(io, w, bench, bytes, depth, try number(u32, args[3], 10));
    } else return usage();
    if (builtin.os.tag == .linux and driver == .uring) {
        try w.print("registered={}\n", .{node.uring.registered});
    }
    try w.flush();
    // The measurement is done: exit without the teardown, whose cost and
    // any hang in it belong to no workload.
    std.process.exit(0);
}

/// Opens `count` connections that send nothing, says so, and holds them
/// until the process is killed: a server's idle peers.
fn idle(io: Io, address: Address, count: u32) !void {
    for (0..count) |_| {
        _ = switch (address) {
            .ip => |*a| try a.connect(io, .{ .mode = .stream }),
            .unix => |*a| try a.connect(io),
        };
    }
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    try out.interface.print("idle {d}\n", .{count});
    try out.interface.flush();
    while (true) try io.sleep(.fromSeconds(3600), .awake);
}

fn now_ns(io: Io) i96 {
    return Io.Clock.awake.now(io).nanoseconds;
}

fn ping_send(io: Io, bench: Bench.Client, n: u64) !rpc.Promise(Ping) {
    var request = try bench.ping(io);
    (try request.params()).set_n(n);
    return request.send(io);
}

fn ping_wait(io: Io, promise: *rpc.Promise(Ping), n: u64) !void {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    if ((try response.results()).get_n() != n) return error.WrongAnswer;
}

/// Warms up, so connection setup and first-touch page faults stay out of
/// the numbers.
fn warm_up(io: Io, bench: Bench.Client) !void {
    for (0..1000) |i| {
        var p = try ping_send(io, bench, i);
        try ping_wait(io, &p, i);
    }
}

/// One call in flight: each call's round trip.
fn latency(io: Io, w: *Io.Writer, bench: Bench.Client, calls: u32) !void {
    try warm_up(io, bench);
    const samples = try std.heap.page_allocator.alloc(u64, calls);
    defer std.heap.page_allocator.free(samples);
    var total: u128 = 0;
    for (samples, 0..) |*sample, i| {
        const start = now_ns(io);
        var p = try ping_send(io, bench, i);
        try ping_wait(io, &p, i);
        sample.* = @intCast(now_ns(io) - start);
        total += sample.*;
    }
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    try w.print("latency calls={d} p50_ns={d} p99_ns={d} mean_ns={d}\n", .{
        calls,
        samples[samples.len / 2],
        samples[samples.len * 99 / 100],
        total / calls,
    });
}

/// `depth` calls in flight: a new one goes out as the oldest returns.
fn rate(io: Io, w: *Io.Writer, bench: Bench.Client, depth: u32, calls: u32) !void {
    if (depth == 0 or depth > depth_max or calls < depth) return error.Usage;
    try warm_up(io, bench);
    var window: [depth_max]rpc.Promise(Ping) = undefined;
    const start = now_ns(io);
    for (0..calls) |i| {
        const slot = i % depth;
        if (i >= depth) try ping_wait(io, &window[slot], i - depth);
        window[slot] = try ping_send(io, bench, i);
    }
    for (calls - depth..calls) |i| try ping_wait(io, &window[i % depth], i);
    const elapsed_ns: u64 = @intCast(now_ns(io) - start);
    try w.print("rate depth={d} calls={d} calls_per_s={d}\n", .{
        depth,
        calls,
        @as(u64, calls) * std.time.ns_per_s / elapsed_ns,
    });
}

fn push_send(io: Io, bench: Bench.Client, data: []const u8) !rpc.Promise(Push) {
    var request = try bench.push(io);
    try (try request.params()).set_data(data);
    return request.send(io);
}

fn push_wait(io: Io, promise: *rpc.Promise(Push), bytes: u64) !void {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    if ((try response.results()).get_size() != bytes) return error.WrongAnswer;
}

/// `depth` calls of `bytes` of data in flight.
fn payload(io: Io, w: *Io.Writer, bench: Bench.Client, bytes: u32, depth: u32, calls: u32) !void {
    if (depth == 0 or depth > 8 or calls < depth) return error.Usage;
    const data = try std.heap.page_allocator.alloc(u8, bytes);
    defer std.heap.page_allocator.free(data);
    for (data, 0..) |*b, i| b.* = @truncate(i);
    try warm_up(io, bench);
    var window: [8]rpc.Promise(Push) = undefined;
    const start = now_ns(io);
    for (0..calls) |i| {
        const slot = i % depth;
        if (i >= depth) try push_wait(io, &window[slot], bytes);
        window[slot] = try push_send(io, bench, data);
    }
    for (calls - depth..calls) |i| try push_wait(io, &window[i % depth], bytes);
    const elapsed_ns: u64 = @intCast(now_ns(io) - start);
    const total_bytes = @as(u64, bytes) * calls;
    try w.print("payload bytes={d} depth={d} calls={d} mib_per_s={d}\n", .{
        bytes,
        depth,
        calls,
        total_bytes * std.time.ns_per_s / elapsed_ns / (1024 * 1024),
    });
}
