//! Tests of `rpc.LoopDriver`: a server vat run by a loop of the test's own,
//! as a program's event loop would run it, with only `recv`, `send`,
//! `poll` and an eventfd. Its clients are vats on the std.Io driver.

const std = @import("std");
const assert = std.debug.assert;
const testing = std.testing;
const linux = std.os.linux;
const Io = std.Io;
const capnp = @import("capnp");
const rpc = capnp.rpc;
const websocket = rpc.websocket;
const t = @import("test_schema");
const TestInterface = t.TestInterface;

const Counter = std.atomic.Value(u32);

/// An allocator that counts what is allocated once `frozen` is set.
const Counting = struct {
    child: std.mem.Allocator,
    frozen: std.atomic.Value(bool) = .init(false),
    late: Counter = .init(0),

    fn allocator(self: *Counting) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = remap,
            .free = free,
        } };
    }

    fn note(self: *Counting) void {
        if (self.frozen.load(.acquire)) _ = self.late.fetchAdd(1, .monotonic);
    }

    fn alloc(ctx: *anyopaque, len: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.note();
        return self.child.rawAlloc(len, a, ra);
    }

    fn resize(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        if (len > m.len) self.note();
        return self.child.rawResize(m, a, len, ra);
    }

    fn remap(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        if (len > m.len) self.note();
        return self.child.rawRemap(m, a, len, ra);
    }

    fn free(ctx: *anyopaque, m: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.child.rawFree(m, a, ra);
    }
};

/// `TestInterfaceImpl` in `test-util.c++`. With `defer_calls`, `foo` hands
/// its call to the test's task, which ends it from another thread.
const Impl = struct {
    calls: Counter = .init(0),
    defer_calls: bool = false,
    /// Whether the peer of each call was a session the loop opened.
    sessions_seen: Counter = .init(0),
    pending: ?rpc.Deferred(TestInterface.Methods.foo) = null,
    pending_set: std.atomic.Value(bool) = .init(false),

    pub const partial = true;

    pub fn foo(self: *Impl, call: rpc.Call(TestInterface.Methods.foo)) rpc.Error!void {
        _ = self.calls.fetchAdd(1, .monotonic);
        if (call.session() != null) _ = self.sessions_seen.fetchAdd(1, .monotonic);
        const params = try call.params();
        if (params.get_i() != 123 or !params.get_j()) return error.Failed;
        if (self.defer_calls) {
            assert(!self.pending_set.load(.acquire));
            self.pending = call.defer_return();
            self.pending_set.store(true, .release);
            return;
        }
        try (try call.results()).set_x("foo");
    }
};

/// Options of the server vat.
const vat_options: rpc.Options = .{
    .sessions_max = 4,
    .calls_max = 8,
    .message_bytes_max = 64 * 1024,
    .caps_max = 32,
};

/// The server: a vat, its `LoopDriver`, and the loop that runs both on a
/// thread of its own.
const Loop = struct {
    counting: Counting,
    vat: rpc.Vat,
    driver: rpc.LoopDriver,
    impl: Impl = .{},
    event_fd: i32,
    thread: std.Thread = undefined,
    stopping: std.atomic.Value(bool) = .init(false),
    /// Sockets the test accepted, for the loop to take: a fd, and whether
    /// it upgrades to a WebSocket.
    pending: [8]std.atomic.Value(i32) = @splat(.init(-1)),
    pending_ws: [8]bool = @splat(false),
    /// A session for the loop to `close` from its side, as at a deadline.
    close_request: std.atomic.Value(i32) = .init(-1),
    /// Bytes the loop feeds at once, to cut frames at every byte.
    feed_chunk: usize = std.math.maxInt(usize),
    conns: [8]Conn = @splat(.{}),
    /// Each session's `context` at its `.open`, as `on_session` read it.
    opened_context: [vat_options.sessions_max]?*anyopaque = @splat(null),
    opened: Counter = .init(0),
    closed: Counter = .init(0),
    last_opened: std.atomic.Value(i32) = .init(-1),
    /// The test asks the loop to try one more `open`: 1 asked, 2 refused
    /// `Overloaded`, 3 anything else.
    open_probe: std.atomic.Value(u8) = .init(0),

    const Conn = struct {
        fd: i32 = -1,
        websocket: bool = false,
        session: ?u16 = null,
        eof: bool = false,
        in: [8 * 1024]u8 = undefined,
        in_len: usize = 0,
        want_out: bool = false,
    };

    fn start(loop: *Loop) !void {
        loop.counting = .{ .child = testing.allocator };
        loop.impl = .{};
        const rc = linux.eventfd(0, linux.EFD.CLOEXEC | linux.EFD.NONBLOCK);
        if (linux.errno(rc) != .SUCCESS) return error.EventFd;
        loop.event_fd = @intCast(rc);
        const gpa = loop.counting.allocator();
        var options = vat_options;
        options.bootstrap = rpc.Server.of(TestInterface, &loop.impl);
        options.on_session = .{ .context = loop, .call = on_session };
        try loop.vat.init(gpa, testing.io, options);
        try loop.driver.init(&loop.vat, gpa, .{
            .out_bytes = 4 * 1024,
            .wake = .{ .ctx = loop, .function = wake },
        });
        // Nothing is allocated from here on.
        loop.counting.frozen.store(true, .release);
        loop.thread = try std.Thread.spawn(.{}, run, .{loop});
    }

    fn stop(loop: *Loop) void {
        loop.stopping.store(true, .release);
        loop.wake_now();
        loop.thread.join();
        loop.driver.deinit();
        loop.vat.deinit();
        _ = linux.close(loop.event_fd);
    }

    fn on_session(ctx: *anyopaque, event: rpc.Vat.SessionEvent) void {
        const loop: *Loop = @ptrCast(@alignCast(ctx));
        switch (event.event) {
            .open => {
                loop.opened_context[event.session] = loop.driver.context(event.session);
                loop.last_opened.store(event.session, .release);
                _ = loop.opened.fetchAdd(1, .release);
            },
            .close => _ = loop.closed.fetchAdd(1, .release),
            .abort => {},
        }
    }

    fn wake(ctx: *anyopaque) void {
        const loop: *Loop = @ptrCast(@alignCast(ctx));
        loop.wake_now();
    }

    fn wake_now(loop: *Loop) void {
        const one: u64 = 1;
        _ = linux.write(loop.event_fd, std.mem.asBytes(&one), 8);
    }

    /// Hands the loop an accepted socket, which it closes once done.
    fn give(loop: *Loop, fd: i32, ws: bool) void {
        for (&loop.pending, 0..) |*p, i| {
            if (p.load(.acquire) != -1) continue;
            loop.pending_ws[i] = ws;
            p.store(fd, .release);
            return loop.wake_now();
        }
        unreachable;
    }

    fn run(loop: *Loop) void {
        loop.run_loop() catch |err| std.debug.panic("test loop failed: {t}", .{err});
    }

    fn run_loop(loop: *Loop) !void {
        var busy = true;
        while (true) {
            loop.take_pending();
            if (loop.stopping.load(.acquire)) break;
            var fds: [9]linux.pollfd = undefined;
            var which: [9]usize = undefined;
            fds[0] = .{ .fd = loop.event_fd, .events = linux.POLL.IN, .revents = 0 };
            var n: usize = 1;
            for (&loop.conns, 0..) |*c, i| {
                if (c.fd == -1) continue;
                var events: i16 = 0;
                if (!c.eof and c.in_len < c.in.len) events |= linux.POLL.IN;
                if (c.want_out) events |= linux.POLL.OUT;
                fds[n] = .{ .fd = c.fd, .events = events, .revents = 0 };
                which[n] = i;
                n += 1;
            }
            _ = linux.poll(&fds, @intCast(n), if (busy) 0 else 5);
            if (fds[0].revents != 0) {
                var count: u64 = 0;
                _ = linux.read(loop.event_fd, std.mem.asBytes(&count), 8);
            }
            for (fds[1..n], which[1..n]) |fd, i| {
                const c = &loop.conns[i];
                if (fd.revents & linux.POLL.OUT != 0) c.want_out = false;
                if (fd.revents & (linux.POLL.IN | linux.POLL.HUP | linux.POLL.ERR) != 0) {
                    loop.receive(c);
                }
                if (c.fd != -1) loop.visit(i);
            }
            if (loop.open_probe.load(.acquire) == 1) {
                const refused = if (loop.driver.open(.{})) |_| false else |err| err == error.Overloaded;
                loop.open_probe.store(if (refused) 2 else 3, .release);
            }
            const request = loop.close_request.swap(-1, .acq_rel);
            if (request >= 0) loop.close_session(@intCast(request));
            busy = loop.driver.turn();
            while (loop.driver.pop_ready()) |session| {
                if (loop.conn_of(session)) |i| loop.visit(i);
            }
        }
        for (&loop.conns) |*c| if (c.session) |s| loop.close_session(s);
        // The vat may still post for sessions just closed.
        _ = loop.driver.turn();
    }

    fn take_pending(loop: *Loop) void {
        for (&loop.pending, 0..) |*p, i| {
            const fd = p.load(.acquire);
            if (fd == -1) continue;
            for (&loop.conns) |*c| {
                if (c.fd != -1) continue;
                c.* = .{ .fd = fd, .websocket = loop.pending_ws[i] };
                if (!c.websocket) c.session = loop.open(c);
                break;
            } else unreachable;
            p.store(-1, .release);
        }
    }

    fn open(loop: *Loop, c: *Conn) ?u16 {
        return loop.driver.open(.{ .context = c, .websocket = c.websocket }) catch |err| {
            std.debug.panic("open failed: {t}", .{err});
        };
    }

    fn conn_of(loop: *Loop, session: u16) ?usize {
        for (&loop.conns, 0..) |*c, i| if (c.session == session) return i;
        return null;
    }

    fn receive(loop: *Loop, c: *Conn) void {
        _ = loop;
        if (c.eof or c.in_len == c.in.len) return;
        const rc = linux.recvfrom(c.fd, c.in[c.in_len..].ptr, c.in.len - c.in_len, linux.MSG.DONTWAIT, null, null);
        switch (linux.errno(rc)) {
            .SUCCESS => if (rc == 0) {
                c.eof = true;
            } else {
                c.in_len += rc;
            },
            .AGAIN => {},
            else => c.eof = true,
        }
    }

    /// Feeds what the connection holds, answers the upgrade before it,
    /// sends what the driver drains, and closes the connection once done.
    fn visit(loop: *Loop, i: usize) void {
        const c = &loop.conns[i];
        if (c.websocket and c.session == null) {
            if (!loop.upgrade(c)) return;
        }
        const session = c.session orelse return;
        while (c.in_len > 0) {
            // A WebSocket header or control frame is taken only whole, so
            // offer all held bytes when a short offer takes nothing.
            var n = loop.driver.feed(session, c.in[0..@min(c.in_len, loop.feed_chunk)]);
            if (n == 0 and loop.feed_chunk < c.in_len) n = loop.driver.feed(session, c.in[0..c.in_len]);
            if (n == 0) break;
            std.mem.copyForwards(u8, &c.in, c.in[n..c.in_len]);
            c.in_len -= n;
        }
        if (c.eof and c.in_len == 0) loop.driver.end_input(session);
        while (!c.want_out) {
            const out = loop.driver.drain(session);
            if (out.len == 0) break;
            const rc = linux.sendto(c.fd, out.ptr, out.len, linux.MSG.DONTWAIT | linux.MSG.NOSIGNAL, null, 0);
            switch (linux.errno(rc)) {
                .SUCCESS => loop.driver.sent(session, rc),
                .AGAIN => c.want_out = true,
                else => return loop.close_session(session),
            }
        }
        if (loop.driver.finished(session)) loop.release(session);
    }

    /// Reads the HTTP head and answers it as the program would, with
    /// `websocket.accept`. Returns whether the connection is upgraded.
    fn upgrade(loop: *Loop, c: *Conn) bool {
        const end = std.mem.indexOf(u8, c.in[0..c.in_len], "\r\n\r\n") orelse return false;
        const head = c.in[0 .. end + 4];
        var in: Io.Reader = .fixed(head);
        var answer: [512]u8 = undefined;
        var out: Io.Writer = .fixed(&answer);
        websocket.accept(&in, &out) catch std.debug.panic("upgrade refused", .{});
        const reply = out.buffered();
        assert(linux.sendto(c.fd, reply.ptr, reply.len, linux.MSG.NOSIGNAL, null, 0) == reply.len);
        std.mem.copyForwards(u8, &c.in, c.in[head.len..c.in_len]);
        c.in_len -= head.len;
        c.session = loop.open(c);
        return true;
    }

    fn close_session(loop: *Loop, session: u16) void {
        loop.driver.close(session);
        loop.release(session);
    }

    fn release(loop: *Loop, session: u16) void {
        const i = loop.conn_of(session).?;
        loop.driver.release(session);
        _ = linux.close(loop.conns[i].fd);
        loop.conns[i] = .{};
    }

    fn sessions_open(loop: *Loop) u32 {
        return loop.opened.load(.acquire) - loop.closed.load(.acquire);
    }
};

/// A client vat on the std.Io driver.
const Client = struct {
    vat: rpc.Vat,
    actors: Io.Group = .init,
    connections: Io.Group = .init,
    session: u16 = undefined,

    fn start(client: *Client, io: Io) !void {
        client.actors = .init;
        client.connections = .init;
        try client.vat.init(testing.allocator, io, .{
            .sessions_max = 2,
            .calls_max = 8,
            .message_bytes_max = 64 * 1024,
            .caps_max = 32,
        });
        try client.actors.concurrent(io, rpc.IoDriver.run, .{&client.vat});
    }

    /// Connects to `loop` over TCP, as a WebSocket with `ws`.
    fn connect(client: *Client, io: Io, loop: *Loop, ws: bool) !void {
        var address = try Io.net.IpAddress.parse("127.0.0.1", 0);
        var listener = try address.listen(io, .{ .reuse_address = true });
        defer listener.deinit(io);
        const a = try listener.socket.address.connect(io, .{ .mode = .stream });
        const b = try listener.accept(io);
        loop.give(b.socket.handle, ws);
        client.session = if (ws)
            try rpc.IoDriver.attach_over(&client.vat, io, &client.connections, a, .{
                .websocket = .{ .client = .{ .host = "localhost" } },
            })
        else
            try rpc.IoDriver.attach(&client.vat, io, &client.connections, a);
    }

    fn bootstrap(client: *Client, io: Io) !TestInterface.Client {
        return .{ .raw = try client.vat.bootstrap(io, client.session) };
    }

    fn stop(client: *Client, io: Io) void {
        client.connections.cancel(io);
        client.actors.cancel(io);
        client.vat.deinit();
    }
};

fn foo(io: Io, cap: TestInterface.Client) !rpc.Promise(TestInterface.Methods.foo) {
    var request = try cap.foo(io);
    const params = try request.params();
    params.set_i(123);
    params.set_j(true);
    return request.send(io);
}

fn expect_foo(io: Io, cap: TestInterface.Client) !void {
    var promise = try foo(io, cap);
    defer promise.deinit(io);
    try testing.expectEqualStrings("foo", try (try (try promise.wait(io)).results()).get_x());
}

/// Waits up to 5 s for `done`.
fn eventually(io: Io, context: anytype, comptime done: fn (@TypeOf(context)) bool) !void {
    for (0..5000) |_| {
        if (done(context)) return;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    return error.Timeout;
}

fn all_closed(loop: *Loop) bool {
    return loop.closed.load(.acquire) == loop.opened.load(.acquire) and loop.opened.load(.acquire) > 0;
}

/// Calls in a row and in flight, over plain TCP and over WebSocket, fed
/// whole or a byte at a time, with nothing allocated after `init`.
fn test_calls(ws: bool, feed_chunk: usize) !void {
    const io = testing.io;
    var loop: Loop = undefined;
    loop = .{ .counting = undefined, .vat = undefined, .driver = undefined, .event_fd = -1 };
    loop.feed_chunk = feed_chunk;
    try loop.start();
    defer loop.stop();
    var client: Client = .{ .vat = undefined };
    try client.start(io);
    defer client.stop(io);
    try client.connect(io, &loop, ws);
    const cap = try client.bootstrap(io);
    defer cap.raw.release(io);
    for (0..50) |_| try expect_foo(io, cap);
    // More in flight than `calls_max`: the rest wait in the client.
    var promises: [20]rpc.Promise(TestInterface.Methods.foo) = undefined;
    for (&promises) |*p| p.* = try foo(io, cap);
    for (&promises) |*p| {
        defer p.deinit(io);
        try testing.expectEqualStrings("foo", try (try (try p.wait(io)).results()).get_x());
    }
    try testing.expectEqual(70, loop.impl.calls.load(.monotonic));
    try testing.expectEqual(70, loop.impl.sessions_seen.load(.monotonic));
    // The session's context reached `on_session` at its open.
    try testing.expect(loop.opened_context[0] != null);
    try testing.expectEqual(0, loop.counting.late.load(.monotonic));
}

test "calls over a loop driver" {
    try test_calls(false, std.math.maxInt(usize));
}

test "calls over a loop driver as a WebSocket" {
    try test_calls(true, std.math.maxInt(usize));
}

test "calls over a loop driver fed a byte at a time" {
    try test_calls(false, 1);
    try test_calls(true, 1);
}

fn pending_set(impl: *Impl) bool {
    return impl.pending_set.load(.acquire);
}

/// A deferred call ended from another thread: the post wakes the loop.
fn test_deferred(ws: bool) !void {
    const io = testing.io;
    var loop: Loop = .{ .counting = undefined, .vat = undefined, .driver = undefined, .event_fd = -1 };
    try loop.start();
    defer loop.stop();
    loop.impl.defer_calls = true;
    var client: Client = .{ .vat = undefined };
    try client.start(io);
    defer client.stop(io);
    try client.connect(io, &loop, ws);
    const cap = try client.bootstrap(io);
    defer cap.raw.release(io);
    for (0..5) |_| {
        var promise = try foo(io, cap);
        defer promise.deinit(io);
        try eventually(io, &loop.impl, pending_set);
        var deferred = loop.impl.pending.?;
        loop.impl.pending = null;
        loop.impl.pending_set.store(false, .release);
        try (try deferred.results(io)).set_x("later");
        deferred.finish(io);
        try testing.expectEqualStrings("later", try (try (try promise.wait(io)).results()).get_x());
    }
    try testing.expectEqual(0, loop.counting.late.load(.monotonic));
}

test "a deferred call ended from another thread wakes the loop" {
    try test_deferred(false);
    try test_deferred(true);
}

fn opened_one(loop: *Loop) bool {
    return loop.opened.load(.acquire) == 1;
}

/// The loop closes a session from its side, as at a deadline: the client's
/// calls fail, and the session is free for another peer.
fn test_close(ws: bool) !void {
    const io = testing.io;
    var loop: Loop = .{ .counting = undefined, .vat = undefined, .driver = undefined, .event_fd = -1 };
    try loop.start();
    defer loop.stop();
    loop.impl.defer_calls = true;
    {
        var client: Client = .{ .vat = undefined };
        try client.start(io);
        defer client.stop(io);
        try client.connect(io, &loop, ws);
        const cap = try client.bootstrap(io);
        defer cap.raw.release(io);
        var promise = try foo(io, cap);
        defer promise.deinit(io);
        try eventually(io, &loop.impl, pending_set);
        try eventually(io, &loop, opened_one);
        loop.close_request.store(loop.last_opened.load(.acquire), .release);
        loop.wake_now();
        try testing.expectError(error.Disconnected, promise.wait(io));
        // The method's call was canceled with its session; the handle ends it.
        var deferred = loop.impl.pending.?;
        try eventually(io, &deferred, is_canceled);
        deferred.fail(io, .init(.failed, "canceled"));
        try eventually(io, &loop, all_closed);
    }
    // The session is free again.
    loop.impl.defer_calls = false;
    var client: Client = .{ .vat = undefined };
    try client.start(io);
    defer client.stop(io);
    try client.connect(io, &loop, ws);
    const cap = try client.bootstrap(io);
    defer cap.raw.release(io);
    try expect_foo(io, cap);
    try testing.expectEqual(0, loop.counting.late.load(.monotonic));
}

fn is_canceled(deferred: *rpc.Deferred(TestInterface.Methods.foo)) bool {
    return deferred.is_canceled();
}

test "the loop closes a session from its side" {
    try test_close(false);
    try test_close(true);
}

/// A client that goes away ends its session, which the loop releases.
fn test_peer_leaves(ws: bool) !void {
    const io = testing.io;
    var loop: Loop = .{ .counting = undefined, .vat = undefined, .driver = undefined, .event_fd = -1 };
    try loop.start();
    defer loop.stop();
    for (0..3) |_| {
        var client: Client = .{ .vat = undefined };
        try client.start(io);
        try client.connect(io, &loop, ws);
        const cap = try client.bootstrap(io);
        try expect_foo(io, cap);
        cap.raw.release(io);
        client.stop(io);
    }
    try eventually(io, &loop, all_closed);
    try testing.expectEqual(3, loop.opened.load(.acquire));
    try testing.expectEqual(0, loop.counting.late.load(.monotonic));
}

test "a peer that leaves ends its session" {
    try test_peer_leaves(false);
    try test_peer_leaves(true);
}

// Several peers at once, each with calls in flight: more sessions than
// `sessions_max` would be refused, as `open` fails `Overloaded`.
test "peers share a loop driver" {
    const io = testing.io;
    var loop: Loop = .{ .counting = undefined, .vat = undefined, .driver = undefined, .event_fd = -1 };
    try loop.start();
    defer loop.stop();
    var clients: [vat_options.sessions_max]Client = undefined;
    for (&clients, 0..) |*client, i| {
        client.* = .{ .vat = undefined };
        try client.start(io);
        try client.connect(io, &loop, i % 2 == 1);
    }
    defer for (&clients) |*client| client.stop(io);
    var caps: [vat_options.sessions_max]TestInterface.Client = undefined;
    for (&clients, &caps) |*client, *cap| cap.* = try client.bootstrap(io);
    defer for (caps) |cap| cap.raw.release(io);
    var promises: [vat_options.sessions_max][8]rpc.Promise(TestInterface.Methods.foo) = undefined;
    for (0..10) |_| {
        for (caps, &promises) |cap, *ps| for (ps) |*p| {
            p.* = try foo(io, cap);
        };
        for (&promises) |*ps| for (ps) |*p| {
            defer p.deinit(io);
            try testing.expectEqualStrings("foo", try (try (try p.wait(io)).results()).get_x());
        };
    }
    try testing.expectEqual(10 * 8 * vat_options.sessions_max, loop.impl.calls.load(.monotonic));
    loop.open_probe.store(1, .release);
    loop.wake_now();
    try eventually(io, &loop, probed);
    try testing.expectEqual(2, loop.open_probe.load(.acquire));
    try testing.expectEqual(0, loop.counting.late.load(.monotonic));
}

// More frames in one read than a turn takes: the last arrives whole, with
// no bytes left for the loop to feed, and goes on a later turn.
test "frames held back by the turn's budget go without more bytes" {
    const io = testing.io;
    var loop: Loop = .{ .counting = undefined, .vat = undefined, .driver = undefined, .event_fd = -1 };
    try loop.start();
    defer loop.stop();
    var address = try Io.net.IpAddress.parse("127.0.0.1", 0);
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    const stream = try listener.socket.address.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    const accepted = try listener.accept(io);
    loop.give(accepted.socket.handle, false);
    const count = rpc.Vat.read_ahead_max(vat_options) + 1;
    var bytes: [4096]u8 = undefined;
    var frames: Io.Writer = .fixed(&bytes);
    for (0..count) |question| {
        var msg: capnp.MessageBuilder = try .init(testing.allocator);
        defer msg.deinit();
        (try (try msg.init_root(rpc.wire.Message)).init_bootstrap()).set_question_id(@intCast(question));
        try capnp.write_message(&frames, &msg);
    }
    var write_buffer: [64]u8 = undefined;
    var w = stream.writer(io, &write_buffer);
    try w.interface.writeAll(frames.buffered());
    try w.interface.flush();
    var read_buffer: [4096]u8 = undefined;
    var r = stream.reader(io, &read_buffer);
    var answered: usize = 0;
    while (answered < count) {
        // A reply that never comes fails the test instead of hanging it.
        if (r.interface.bufferedLen() == 0) {
            var fds = [_]linux.pollfd{.{ .fd = stream.socket.handle, .events = linux.POLL.IN, .revents = 0 }};
            if (linux.poll(&fds, 1, 5000) == 0) return error.Timeout;
        }
        var m = try capnp.read_message(testing.allocator, &r.interface, .{});
        defer m.deinit();
        const root = try m.get_root(rpc.wire.Message);
        if (root.which() != .@"return") continue;
        try testing.expectEqual(answered, (try root.get_return()).get_answer_id());
        answered += 1;
    }
}

fn probed(loop: *Loop) bool {
    return loop.open_probe.load(.acquire) > 1;
}
