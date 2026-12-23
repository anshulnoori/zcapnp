//! An RPC soak test: a `Soak` server, and a client that keeps many sessions
//! busy for a long time and prints one line of measurements per interval.
//!
//!     soak server [--uring] [--ws] ADDRESS SESSIONS [INTERVAL_S]
//!     soak client [--uring] [--ws] ADDRESS SESSIONS SECONDS [INTERVAL_S]
//!
//! Each of the client's SESSIONS connections runs three tasks at once:
//! steady calls (one `ping`, then 1 ms of sleep), pipelined calls (4
//! `getCap`s, a `ping` on each result's pipeline, then 5 ms of sleep), and
//! streaming (32 `put`s of 4 KiB, a `total`, then 20 ms of sleep). One more
//! task churns a connection once a second: connect, attach, bootstrap, ping,
//! disconnect, and wait until the vat freed the session. Both sides print
//! their RSS, open fds, and the vat's `Usage` each interval; the client also
//! prints the calls done and failed and the latency percentiles of each
//! kind. `--ws` runs every connection over WebSocket. The server takes
//! SESSIONS plus 8 sessions. Linux only: it reads /proc for its RSS.
//! `run.sh` runs both sides and judges the result.

const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;
const capnp = @import("capnp");
const rpc = capnp.rpc;
const Soak = @import("soak").Soak;

const Ping = Soak.Methods.ping;
const GetCap = Soak.Methods.get_cap;
const Put = Soak.Methods.put;
const Total = Soak.Methods.total;

/// What every connection runs over, from the flags.
var transport: rpc.Transport = .{};

const Driver = enum { io, uring };

fn options(sessions: u16) rpc.Options {
    return .{
        .sessions_max = sessions,
        .calls_max = 16,
        .message_bytes_max = 16 * 1024,
        .caps_max = 64,
    };
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    var driver: Driver = .io;
    var ws = false;
    var rest: [8][]const u8 = undefined;
    var count: usize = 0;
    for (args[1..]) |arg| {
        if (std.mem.eql(u8, arg, "--uring")) {
            driver = .uring;
        } else if (std.mem.eql(u8, arg, "--ws")) {
            ws = true;
        } else if (std.mem.startsWith(u8, arg, "--") or count == rest.len) {
            return usage();
        } else {
            rest[count] = arg;
            count += 1;
        }
    }
    if (count < 3) return usage();
    const mode = rest[0];
    const address = try Io.net.IpAddress.parseLiteral(rest[1]);
    const sessions = try std.fmt.parseInt(u16, rest[2], 10);
    const server = std.mem.eql(u8, mode, "server");
    if (ws) {
        transport.websocket = if (server) .server else .{ .client = .{ .host = "localhost" } };
    }
    if (server) {
        const interval = if (count >= 4) try std.fmt.parseInt(u32, rest[3], 10) else 10;
        return serve(io, address, driver, sessions, interval);
    }
    if (std.mem.eql(u8, mode, "client") and count >= 4) {
        const seconds = try std.fmt.parseInt(u32, rest[3], 10);
        const interval = if (count >= 5) try std.fmt.parseInt(u32, rest[4], 10) else 10;
        return run_client(io, address, driver, sessions, seconds, interval);
    }
    return usage();
}

fn usage() error{Usage} {
    std.debug.print("usage: see the comment at the top of soak.zig\n", .{});
    return error.Usage;
}

/// A vat run by either driver.
const Node = struct {
    vat: rpc.Vat = undefined,
    driver: Driver,
    uring: rpc.UringDriver = undefined,
    actors: Io.Group = .init,
    connections: Io.Group = .init,

    fn start(node: *Node, io: Io, o: rpc.Options) !void {
        try node.vat.init(std.heap.page_allocator, io, o);
        switch (node.driver) {
            .io => try node.actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
            .uring => {
                try node.uring.init(&node.vat, std.heap.page_allocator);
                try node.actors.concurrent(io, run_uring, .{&node.uring});
            },
        }
    }

    fn run_uring(driver: *rpc.UringDriver) void {
        driver.run() catch |err| std.debug.panic("io_uring driver failed: {t}", .{err});
    }

    fn attach(node: *Node, io: Io, stream: Io.net.Stream) !u16 {
        return switch (node.driver) {
            .io => rpc.IoDriver.attach_over(&node.vat, io, &node.connections, stream, transport),
            .uring => node.uring.attach_over(io, stream, transport),
        };
    }

    fn attach_or_close(node: *Node, io: Io, stream: Io.net.Stream) void {
        _ = node.attach(io, stream) catch |err| {
            std.debug.print("attach failed: {t}\n", .{err});
            stream.close(io);
        };
    }
};

// ---------------------------------------------------------------------------
// Process measurements

/// Resident memory, from /proc/self/statm.
fn rss_kib() u64 {
    var buf: [256]u8 = undefined;
    const rc = linux.open("/proc/self/statm", .{ .ACCMODE = .RDONLY }, 0);
    if (linux.errno(rc) != .SUCCESS) return 0;
    const fd: linux.fd_t = @intCast(rc);
    defer _ = linux.close(fd);
    const n = linux.read(fd, &buf, buf.len);
    if (linux.errno(n) != .SUCCESS) return 0;
    var it = std.mem.tokenizeScalar(u8, buf[0..n], ' ');
    _ = it.next();
    const pages = std.fmt.parseInt(u64, it.next() orelse return 0, 10) catch return 0;
    return pages * 4;
}

/// Open file descriptors below 8192.
fn open_fds() u32 {
    var n: u32 = 0;
    for (0..8192) |fd| {
        if (linux.errno(linux.fcntl(@intCast(fd), linux.F.GETFD, 0)) == .SUCCESS) n += 1;
    }
    return n;
}

fn print_usage_fields(u: rpc.Vat.Usage) void {
    std.debug.print(
        " sessions={d} clients={d} promises={d} slots={d} probes={d} deferred={d} parked={d} frames_sent={d} frames_received={d}",
        .{ u.sessions, u.clients, u.promises, u.slots, u.probes, u.deferred, u.parked, u.frames_sent, u.frames_received },
    );
}

fn now_ns(io: Io) u64 {
    return @intCast(Io.Clock.awake.now(io).nanoseconds);
}

// ---------------------------------------------------------------------------
// Server

const SoakImpl = struct {
    vat: *rpc.Vat,
    io: Io,
    bytes: std.atomic.Value(u64) = .init(0),

    pub fn ping(self: *SoakImpl, call: rpc.Call(Ping)) rpc.Error!void {
        _ = self;
        (try call.results()).set_n((try call.params()).get_n());
    }

    pub fn get_cap(self: *SoakImpl, call: rpc.Call(GetCap)) rpc.Error!void {
        const client = try self.vat.local_client(self.io, rpc.Server.of(Soak, self));
        // The results' cap table takes a reference of its own.
        defer client.release(self.io);
        try (try call.results()).set_cap(.{ .raw = client });
    }

    pub fn put(self: *SoakImpl, call: rpc.Call(Put)) rpc.Error!void {
        const data = try (try call.params()).get_data();
        _ = self.bytes.fetchAdd(data.len, .monotonic);
    }

    pub fn total(self: *SoakImpl, call: rpc.Call(Total)) rpc.Error!void {
        (try call.results()).set_bytes(self.bytes.load(.monotonic));
    }
};

fn serve(io: Io, address: Io.net.IpAddress, driver: Driver, sessions: u16, interval: u32) !void {
    var node: Node = .{ .driver = driver };
    var impl: SoakImpl = .{ .vat = &node.vat, .io = io };
    var o = options(sessions + 8);
    o.bootstrap = rpc.Server.of(Soak, &impl);
    try node.start(io, o);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    var reporter: Io.Group = .init;
    try reporter.concurrent(io, server_report, .{ io, &node, &impl, interval });
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    try out.interface.print("Listening on port {d}...\n", .{listener.socket.address.getPort()});
    try out.interface.flush();
    while (true) {
        const stream = try listener.accept(io);
        // Its own task: on io_uring the handshakes run in the attaching task.
        node.connections.concurrent(io, Node.attach_or_close, .{ &node, io, stream }) catch
            stream.close(io);
    }
}

fn server_report(io: Io, node: *Node, impl: *SoakImpl, interval: u32) Io.Cancelable!void {
    const start = now_ns(io);
    while (true) {
        try io.sleep(.fromSeconds(interval), .awake);
        const u = node.vat.sync(io) catch |err| {
            std.debug.print("server sync failed: {t}\n", .{err});
            continue;
        };
        std.debug.print("server t={d} rss_kib={d} fds={d}", .{
            (now_ns(io) - start) / std.time.ns_per_s, rss_kib(), open_fds(),
        });
        print_usage_fields(u);
        std.debug.print(" put_bytes={d}\n", .{impl.bytes.load(.monotonic)});
    }
}

// ---------------------------------------------------------------------------
// Client

/// Round trips in log-linear buckets, 8 to an octave: percentiles within
/// about 6%.
const Histogram = struct {
    buckets: [64 * 8]std.atomic.Value(u64) = @splat(.init(0)),

    fn index(ns: u64) usize {
        if (ns < 8) return @intCast(ns);
        const octave: u6 = @intCast(63 - @clz(ns));
        const sub = (ns >> (octave - 3)) & 7;
        return @as(usize, octave) * 8 + @as(usize, @intCast(sub));
    }

    /// The middle of bucket `i`.
    fn value(i: usize) u64 {
        if (i < 8) return i;
        const octave: u6 = @intCast(i / 8);
        const sub: u64 = i % 8;
        const width = @as(u64, 1) << (octave - 3);
        return ((8 + sub) << (octave - 3)) + width / 2;
    }

    fn add(h: *Histogram, ns: u64) void {
        _ = h.buckets[index(ns)].fetchAdd(1, .monotonic);
    }

    const Snapshot = struct { count: u64, p50: u64, p99: u64, max: u64 };

    /// The interval's percentiles; empties the histogram.
    fn take(h: *Histogram) Snapshot {
        var counts: [64 * 8]u64 = undefined;
        var total: u64 = 0;
        for (&h.buckets, &counts) |*b, *c| {
            c.* = b.swap(0, .monotonic);
            total += c.*;
        }
        var s: Snapshot = .{ .count = total, .p50 = 0, .p99 = 0, .max = 0 };
        if (total == 0) return s;
        var seen: u64 = 0;
        for (counts, 0..) |c, i| {
            if (c == 0) continue;
            seen += c;
            if (s.p50 == 0 and seen * 2 >= total) s.p50 = value(i);
            if (s.p99 == 0 and seen * 100 >= total * 99) s.p99 = value(i);
            s.max = value(i);
        }
        return s;
    }
};

const Kind = struct {
    name: []const u8,
    ok: std.atomic.Value(u64) = .init(0),
    failed: std.atomic.Value(u64) = .init(0),
    /// Tasks that gave up after `failures_max` failures in a row.
    dead: std.atomic.Value(u32) = .init(0),
    latency: Histogram = .{},
    last_error: std.atomic.Value(u16) = .init(0),
    ok_seen: u64 = 0,
    failed_seen: u64 = 0,

    const failures_max = 100;

    fn fail(k: *Kind, err: anyerror) void {
        _ = k.failed.fetchAdd(1, .monotonic);
        k.last_error.store(@intFromError(err), .monotonic);
    }

    fn report(k: *Kind) void {
        const ok = k.ok.load(.monotonic);
        const failed = k.failed.load(.monotonic);
        const s = k.latency.take();
        std.debug.print(" {s}_ok={d} {s}_failed={d} {s}_dead={d} {s}_p50_us={d:.1} {s}_p99_us={d:.1} {s}_max_us={d:.1}", .{
            k.name, ok - k.ok_seen,
            k.name, failed - k.failed_seen,
            k.name, k.dead.load(.monotonic),
            k.name, @as(f64, @floatFromInt(s.p50)) / 1e3,
            k.name, @as(f64, @floatFromInt(s.p99)) / 1e3,
            k.name, @as(f64, @floatFromInt(s.max)) / 1e3,
        });
        if (failed != k.failed_seen) {
            const e: anyerror = @errorFromInt(k.last_error.load(.monotonic));
            std.debug.print(" {s}_last_error={t}", .{ k.name, e });
        }
        k.ok_seen = ok;
        k.failed_seen = failed;
    }
};

const Client = struct {
    io: Io,
    node: Node,
    address: Io.net.IpAddress,
    sessions: u16,
    steady: Kind = .{ .name = "steady" },
    pipe: Kind = .{ .name = "pipe" },
    stream: Kind = .{ .name = "stream" },
    churn: Kind = .{ .name = "churn" },
    tasks: Io.Group = .init,
};

fn connect(c: *Client) !struct { Io.net.Stream, Soak.Client } {
    const io = c.io;
    const stream = try c.address.connect(io, .{ .mode = .stream });
    const session = c.node.attach(io, stream) catch |err| {
        stream.close(io);
        return err;
    };
    // From here the driver owns the stream.
    const cap: Soak.Client = .{ .raw = try c.node.vat.bootstrap(io, session) };
    return .{ stream, cap };
}

fn ping_send(io: Io, cap: Soak.Client, n: u64) !rpc.Promise(Ping) {
    var request = try cap.ping(io);
    (try request.params()).set_n(n);
    return request.send(io);
}

fn ping_wait(io: Io, promise: *rpc.Promise(Ping), n: u64) !void {
    defer promise.deinit(io);
    const response = try promise.wait(io);
    if ((try response.results()).get_n() != n) return error.WrongAnswer;
}

/// Runs `step` until it fails `failures_max` times in a row.
fn repeat(io: Io, k: *Kind, comptime step: anytype, args: anytype) Io.Cancelable!void {
    var in_row: u32 = 0;
    while (true) {
        if (@call(.auto, step, args)) |_| {
            in_row = 0;
        } else |err| {
            if (err == error.Canceled) return error.Canceled;
            k.fail(err);
            in_row += 1;
            if (in_row == Kind.failures_max) {
                _ = k.dead.fetchAdd(1, .monotonic);
                return;
            }
            try io.sleep(.fromMilliseconds(10), .awake);
        }
    }
}

fn steady_step(c: *Client, cap: Soak.Client, n: *u64) !void {
    const io = c.io;
    n.* += 1;
    const start = now_ns(io);
    var p = try ping_send(io, cap, n.*);
    try ping_wait(io, &p, n.*);
    c.steady.latency.add(now_ns(io) - start);
    _ = c.steady.ok.fetchAdd(1, .monotonic);
    try io.sleep(.fromMilliseconds(1), .awake);
}

fn steady_run(c: *Client, cap: Soak.Client) Io.Cancelable!void {
    var n: u64 = 0;
    return repeat(c.io, &c.steady, steady_step, .{ c, cap, &n });
}

const pipe_depth = 4;

fn pipe_step(c: *Client, cap: Soak.Client) !void {
    const io = c.io;
    var gets: [pipe_depth]rpc.Promise(GetCap) = undefined;
    var pings: [pipe_depth]rpc.Promise(Ping) = undefined;
    var got: usize = 0;
    var sent: usize = 0;
    var waited: usize = 0;
    defer {
        for (gets[0..got]) |*p| p.deinit(io);
        for (pings[waited..sent]) |*p| p.deinit(io);
    }
    const start = now_ns(io);
    for (0..pipe_depth) |i| {
        var get = try cap.get_cap(io);
        gets[i] = try get.send(io);
        got += 1;
        const target = try gets[i].pipeline().get_cap(io);
        defer target.raw.release(io);
        pings[i] = try ping_send(io, target, i);
        sent += 1;
    }
    while (waited < sent) {
        const i = waited;
        waited += 1;
        try ping_wait(io, &pings[i], i);
    }
    c.pipe.latency.add(now_ns(io) - start);
    _ = c.pipe.ok.fetchAdd(1, .monotonic);
    try io.sleep(.fromMilliseconds(5), .awake);
}

fn pipe_run(c: *Client, cap: Soak.Client) Io.Cancelable!void {
    return repeat(c.io, &c.pipe, pipe_step, .{ c, cap });
}

const stream_puts = 32;
var put_data: [4096]u8 = @splat(0x5a);

fn stream_step(c: *Client, cap: Soak.Client) !void {
    const io = c.io;
    const start = now_ns(io);
    for (0..stream_puts) |_| {
        var request = try cap.put(io);
        const params = request.params() catch |err| {
            request.deinit(io);
            return err;
        };
        params.set_data(&put_data) catch |err| {
            request.deinit(io);
            return err;
        };
        try request.send_stream(io);
    }
    var total_request = try cap.total(io);
    var p = try total_request.send(io);
    defer p.deinit(io);
    const response = try p.wait(io);
    _ = (try response.results()).get_bytes();
    c.stream.latency.add(now_ns(io) - start);
    _ = c.stream.ok.fetchAdd(1, .monotonic);
    try io.sleep(.fromMilliseconds(20), .awake);
}

fn stream_run(c: *Client, cap: Soak.Client) Io.Cancelable!void {
    return repeat(c.io, &c.stream, stream_step, .{ c, cap });
}

fn churn_step(c: *Client) !void {
    const io = c.io;
    const start = now_ns(io);
    const stream, const cap = try connect(c);
    {
        defer cap.raw.release(io);
        var p = try ping_send(io, cap, 7);
        ping_wait(io, &p, 7) catch |err| {
            stream.shutdown(io, .both) catch {};
            return err;
        };
    }
    // The driver sees the stream end, ends the session, and closes it.
    stream.shutdown(io, .both) catch {};
    const deadline = start + 10 * std.time.ns_per_s;
    while (true) {
        const u = try c.node.vat.sync(io);
        if (u.sessions <= c.sessions) break;
        if (now_ns(io) > deadline) return error.SessionNotFreed;
        try io.sleep(.fromMilliseconds(2), .awake);
    }
    const elapsed = now_ns(io) - start;
    c.churn.latency.add(elapsed);
    _ = c.churn.ok.fetchAdd(1, .monotonic);
    if (elapsed < std.time.ns_per_s) try io.sleep(.fromNanoseconds(std.time.ns_per_s - elapsed), .awake);
}

fn churn_run(c: *Client) Io.Cancelable!void {
    return repeat(c.io, &c.churn, churn_step, .{c});
}

fn run_client(
    io: Io,
    address: Io.net.IpAddress,
    driver: Driver,
    sessions: u16,
    seconds: u32,
    interval: u32,
) !void {
    const c = try std.heap.page_allocator.create(Client);
    c.* = .{ .io = io, .node = .{ .driver = driver }, .address = address, .sessions = sessions };
    try c.node.start(io, options(sessions + 2));
    const caps = try std.heap.page_allocator.alloc(Soak.Client, sessions);
    for (caps) |*cap| {
        _, cap.* = try connect(c);
    }
    for (caps) |cap| {
        try c.tasks.concurrent(io, steady_run, .{ c, cap });
        try c.tasks.concurrent(io, pipe_run, .{ c, cap });
        try c.tasks.concurrent(io, stream_run, .{ c, cap });
    }
    try c.tasks.concurrent(io, churn_run, .{c});
    std.debug.print("client started driver={t} sessions={d} websocket={} registered={}\n", .{
        driver,
        sessions,
        transport.websocket != null,
        driver == .uring and c.node.uring.registered,
    });
    const start = now_ns(io);
    var t: u64 = 0;
    while (t < seconds) {
        try io.sleep(.fromSeconds(interval), .awake);
        t = (now_ns(io) - start) / std.time.ns_per_s;
        const u = c.node.vat.sync(io) catch |err| {
            std.debug.print("client t={d} sync failed: {t}\n", .{ t, err });
            continue;
        };
        std.debug.print("client t={d} rss_kib={d} fds={d}", .{ t, rss_kib(), open_fds() });
        print_usage_fields(u);
        c.steady.report();
        c.pipe.report();
        c.stream.report();
        c.churn.report();
        std.debug.print("\n", .{});
    }
    std.debug.print("SOAK DONE\n", .{});
    // Exit without the teardown, which belongs to no measurement.
    std.process.exit(0);
}
