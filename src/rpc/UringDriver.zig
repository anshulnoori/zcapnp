//! Runs a vat on one Linux thread with io_uring: the actor and every
//! connection's reads and writes share one ring and one loop.
//!
//! Each turn of the loop applies the commands other tasks posted, queues a
//! read for each connection that lacks one and a write for each connection
//! with frames to send, then submits them all with one `io_uring_enter` and
//! handles what completed. Reads land in the vat's message slots: a frame
//! is parsed where the kernel put it, and only the bytes read along with it
//! are copied, each once, to fresh slots. Writes gather a batch of frames,
//! one iovec each, into one `sendmsg`. The slots are not registered with the
//! ring: pinning them all would cost their whole size in memory, for no
//! speed that measures.
//!
//! Tasks on other threads post to the vat as with any driver. A post writes
//! the eventfd, which the ring keeps a read queued on, only while the loop
//! may sleep.
//!
//! A connection over WebSocket or TLS (`attach_over`) reads into a buffer
//! of its own instead: the loop decrypts TLS records and takes WebSocket
//! frames from it into fresh slots, and encodes each batch it writes into
//! one buffer.

const std = @import("std");
const assert = std.debug.assert;
const linux = std.os.linux;
const posix = std.posix;
const Io = std.Io;
const IoUring = linux.IoUring;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");
const websocket = @import("websocket.zig");
const transport_ = @import("transport.zig");
const Link = transport_.Link;
const Transport = transport_.Transport;

const UringDriver = @This();

/// Submission queue entries. The loop submits whenever the queue could
/// not take another connection's entries.
const ring_entries = 256;
const none: u32 = std.math.maxInt(u32);

comptime {
    assert(std.math.isPowerOfTwo(ring_entries));
}

/// What a completion is for, in the low byte of its user data. The session
/// is in the bytes above it.
const Op = enum(u8) { wake, read, write, poll, readable };

vat: *Vat,
gpa: std.mem.Allocator,
/// Made disabled by `init`, and enabled by `run` on the loop's thread,
/// which alone submits to it.
ring: IoUring,
connections: []Connection,
/// Each connection's `write_batch_max` record frames, by session.
records: []Vat.RecordBuffer,
event_fd: linux.fd_t,
/// Where the eventfd read lands.
wake_count: u64 = 0,
wake_armed: bool = false,
/// Whether the loop may be about to wait in the kernel, so a post must
/// write the eventfd to wake it. Otherwise the loop applies the post on
/// its next turn without one, sparing a syscall on each side.
sleeping: std.atomic.Value(bool) = .init(false),
/// Set once the inbox closed: the loop ends when every connection closed.
stopping: bool = false,
/// Bytes copied out of held read slots, over the driver's life: at most
/// the bytes read, as each moves once.
moved_bytes: u64 = 0,
/// Connections to step next turn, each once (`Connection.marked`): those
/// with a completion, those the vat touched, and those with frames left
/// for it. A turn steps only these, so idle connections cost nothing. The
/// turn steps `current`, a copy taken as it starts.
next: []u16,
next_count: u32 = 0,
current: []u16,
/// Connections that found no free slot, each once
/// (`Connection.listed_starved`): every one is stepped again once the vat
/// freed a slot, or this driver gave one back.
starved: []u16,
starved_count: u32 = 0,
slots_freed_seen: u32 = 0,
/// Safe builds: the next connection `assert_rest_idle` looks at.
idle_check_next: u32 = 0,

const Connection = struct {
    state: enum { free, open, closing } = .free,
    fd: linux.fd_t = -1,
    /// The slot being read into, and how many bytes of it hold data.
    read_slot: u32 = none,
    read_bytes: u32 = 0,
    /// The bytes read after a delivered frame, left in its slot until
    /// `move_tail` moves them out, while reading may go on. Reading waits
    /// until they all moved.
    tail_slot: u32 = none,
    tail_start: u32 = 0,
    tail_bytes: u32 = 0,
    reading: bool = false,
    /// Frames the vat may still take this turn, `Vat.read_ahead_max`: the
    /// replies to them need slots, which come back only once written, so
    /// writes go out between such batches.
    budget: u32 = 0,
    /// Frames were left for the next turn, which must not sleep.
    held_back: bool = false,
    /// A read or a layer's message found no free slot: it waits for one,
    /// which a later turn tries again, instead of a read the peer may
    /// never answer, and a poll watches for the peer to hang up meanwhile.
    starved: bool = false,
    /// The peer closed, a read failed, or the vat refused a frame.
    read_ended: bool = false,
    /// Watching for the peer to hang up while reading is held back.
    polling: bool = false,
    /// The watch saw the peer hang up, which the vat was told.
    hung_up: bool = false,
    /// Waiting for the peer to send, before a read takes a shared slot:
    /// see `queue_read`. Then the peer sent, or hung up.
    watching: bool = false,
    readable: bool = false,
    /// Entries of the write in flight, and an iovec for each entry's frame,
    /// or one for all of them once encoded: see `Vat.records_limit`. The
    /// frames of its records are in the driver's `records`, off the
    /// connection, so a step over every connection stays small.
    write_entries: [Vat.write_batch_max]u32 = undefined,
    write_count: u32 = 0,
    iovecs: [Vat.write_batch_max]posix.iovec_const = undefined,
    iovec_count: u32 = 0,
    /// The first iovec not yet fully written.
    iovec_at: u32 = 0,
    /// The `sendmsg` in flight, which names the iovecs not yet written.
    message: linux.msghdr_const = undefined,
    writing: bool = false,
    write_failed: bool = false,
    outbox_closed: bool = false,
    /// Over WebSocket or TLS. Reading goes through it instead of
    /// `read_slot`'s buffer, and a message is put together in `read_slot`.
    layer: ?*Layer = null,
    /// In the driver's `next` and `starved` lists. They outlive a close.
    marked: bool = false,
    listed_starved: bool = false,
};

/// The state of a connection over WebSocket or TLS.
const Layer = struct {
    link: Link,
    /// The bytes of the write being encoded or in flight.
    out: Io.Writer.Allocating,
    /// The latest ping's payload, which the next write answers.
    pong: [websocket.control_bytes_max]u8 = undefined,
    pong_len: ?u8 = null,
    /// Where a WebSocket message being read is: at a frame's header, in
    /// its payload, or whole.
    ws: enum { header, payload, whole } = .header,
    ws_started: bool = false,
    ws_fin: bool = false,
    ws_mask: ?[4]u8 = null,
    ws_left: u64 = 0,
    ws_offset: u64 = 0,
    /// The read in flight goes straight into `read_slot`: see
    /// `queue_wire_read`.
    ws_direct: bool = false,
    /// The WebSocket close and TLS `close_notify` are encoded.
    ended: bool = false,
    /// A read of the socket found its end, or failed: the messages before
    /// it, which the layer may still hold, go to the vat first.
    wire_ended: bool = false,
    /// A TLS record failed to decrypt, or was an alert TLS fails on:
    /// nothing more is decrypted, and the messages decrypted before it go
    /// to the vat first, as after `wire_ended`.
    tls_failed: bool = false,

    /// Whether the peer will send nothing more that the vat can read.
    fn input_done(layer: *const Layer) bool {
        const link = &layer.link;
        const closed = link.in == &link.tls.reader and link.tls.received_close_notify;
        return layer.wire_ended or layer.tls_failed or closed;
    }
};

/// Prepares the driver for `vat`, which must not be running on another
/// driver. Call `run` next, on the thread that will run the vat. `gpa`
/// must be thread-safe: a connection over WebSocket or TLS allocates its
/// state from the task that attaches it, and its write buffer from the
/// loop.
///
/// Fails `error.IoUringDenied` when the kernel refuses io_uring to this
/// process, as a container's seccomp profile does by default (Docker 25
/// and later, containerd 2.0) and as `kernel.io_uring_disabled` does, and
/// `error.IoUringUnsupported` on a kernel without io_uring or older than
/// `kernel_min`. Nothing falls back to `IoDriver`: the caller chooses it.
pub fn init(driver: *UringDriver, vat: *Vat, gpa: std.mem.Allocator) !void {
    var ring = try init_ring(vat.options.sessions_max);
    errdefer ring.deinit();
    const connections = try gpa.alloc(Connection, vat.options.sessions_max);
    errdefer gpa.free(connections);
    @memset(connections, .{});
    const records_count = @as(usize, vat.options.sessions_max) * Vat.write_batch_max;
    const records = try gpa.alloc(Vat.RecordBuffer, records_count);
    errdefer gpa.free(records);
    const lists = try gpa.alloc(u16, 3 * @as(usize, vat.options.sessions_max));
    errdefer gpa.free(lists);
    const n = vat.options.sessions_max;
    const rc = linux.eventfd(0, linux.EFD.CLOEXEC);
    switch (linux.errno(rc)) {
        .SUCCESS => {},
        else => |e| return posix.unexpectedErrno(e),
    }
    const cores = std.Thread.getCpuCount() catch 1;
    driver.* = .{
        .vat = vat,
        .gpa = gpa,
        .ring = ring,
        .connections = connections,
        .records = records,
        .event_fd = @intCast(rc),
        .next = lists[0..n],
        .current = lists[n .. 2 * n],
        .starved = lists[2 * n ..],
    };
    vat.wake = .{ .ctx = driver, .function = wake };
    // The loop has a thread of its own, so a task waiting for a result may
    // spin while it runs on another core: one task fewer than the cores,
    // or the spinners take the cores the loop and the woken tasks need.
    // With every thread pinned to one core, spinning would only delay the
    // loop, and yielding to it hands it the core before it has much to do:
    // the task just sleeps. The std.Io driver's tasks need the cores more
    // than its waiters would gain.
    vat.spinners_max = @intCast(@min(cores -| 1, std.math.maxInt(u32)));
}

pub fn deinit(driver: *UringDriver) void {
    for (driver.connections) |c| assert(c.state == .free);
    driver.vat.wake = null;
    driver.ring.deinit();
    _ = linux.close(driver.event_fd);
    driver.gpa.free(driver.connections);
    driver.gpa.free(driver.records);
    driver.gpa.free(driver.next.ptr[0 .. 3 * driver.next.len]);
    driver.* = undefined;
}

fn wake(ctx: *anyopaque) void {
    const driver: *UringDriver = @ptrCast(@alignCast(ctx));
    // One poster writes; the loop clears the flag itself once it runs.
    if (driver.sleeping.cmpxchgStrong(true, false, .acq_rel, .monotonic) != null) return;
    const one: u64 = 1;
    // A full counter already wakes the loop, so a failed write loses nothing.
    _ = linux.write(driver.event_fd, std.mem.asBytes(&one), @sizeOf(u64));
}

/// Serves the peer on `stream` from now on. Any task. The driver closes the
/// stream when the connection ends. Returns the session, for
/// `Vat.bootstrap`. After an error the stream is the caller's. Waits for a
/// free session while `sessions_max` are open.
pub fn attach(driver: *UringDriver, io: Io, stream: Io.net.Stream) rpc.Error!u16 {
    return driver.attach_with(io, stream, .{}, .wait);
}

/// `attach`, over the layers of `transport`, whose handshakes run first,
/// in the calling task, once it has a session, before the loop serves the
/// connection. A failed handshake returns `error.Disconnected`, or
/// `error.Canceled` if the task was canceled, and the stream stays the
/// caller's. A server should call it from a task of its own for each
/// connection it accepts: called from its accept loop, a slow or hostile
/// client's handshake would hold back every accept after it.
pub fn attach_over(
    driver: *UringDriver,
    io: Io,
    stream: Io.net.Stream,
    transport: Transport,
) rpc.Error!u16 {
    return driver.attach_with(io, stream, transport, .wait);
}

/// As `attach_over`, but fails `Overloaded` at once while `sessions_max`
/// are open, so idle peers cannot hold up an accept loop.
pub fn attach_or_refuse(
    driver: *UringDriver,
    io: Io,
    stream: Io.net.Stream,
    transport: Transport,
) rpc.Error!u16 {
    return driver.attach_with(io, stream, transport, .refuse);
}

fn attach_with(
    driver: *UringDriver,
    io: Io,
    stream: Io.net.Stream,
    transport: Transport,
    full: enum { wait, refuse },
) rpc.Error!u16 {
    const vat = driver.vat;
    rpc.no_delay(stream);
    // The session first: a refusal comes at once, and nothing is allocated
    // or read while waiting for one.
    const session = switch (full) {
        .wait => try vat.session_take(io),
        .refuse => try vat.session_try_take(io),
    };
    errdefer vat.session_free.putOneUncancelable(io, session) catch {};
    var layer: ?*Layer = null;
    errdefer if (layer) |l| {
        l.out.deinit();
        driver.gpa.destroy(l);
    };
    if (transport.tls != null or transport.websocket != null) {
        const l = try driver.gpa.create(Layer);
        l.* = .{ .link = undefined, .out = .init(driver.gpa) };
        layer = l;
        // A shutdown meanwhile hangs up the stream to end the handshake,
        // which the session, not yet open, does not tell it about.
        vat.stream_keep(session, stream);
        const opened = l.link.open(io, stream, transport);
        vat.stream_forget(session);
        opened catch |err| {
            return if (l.link.canceled(err)) error.Canceled else error.Disconnected;
        };
        l.link.redirect(&l.out.writer);
    }
    const c = &driver.connections[session];
    // The session was free, so the loop reads only the entry's state until
    // it applies `.open`, which the inbox orders after this write. Until
    // then the entry stays free, so a failed post leaves it as it was.
    assert(c.state == .free);
    c.fd = stream.socket.handle;
    c.layer = layer;
    vat.post(io, .{ .open = .{ .session = session, .context = transport.context } }) catch |err| {
        c.layer = null;
        return err;
    };
    return session;
}

/// Stops the loop once every connection closed. Any task.
pub fn shutdown(driver: *UringDriver, io: Io) void {
    driver.vat.post_uncancelable(io, .shutdown);
}

/// The loop: runs the vat until `shutdown` and every connection closed.
/// The ring belongs to the calling thread. Call it once. Canceling the
/// task that runs it does not end it: post `shutdown`.
pub fn run(driver: *UringDriver) !void {
    const ring = &driver.ring;
    // The thread that enables the ring is the one that submits to it.
    switch (linux.errno(linux.io_uring_register(ring.fd, .REGISTER_ENABLE_RINGS, null, 0))) {
        .SUCCESS => {},
        else => |e| return posix.unexpectedErrno(e),
    }
    const vat = driver.vat;
    // The loop waits on the ring, never through `Io`: a method or release
    // hook must not spend a cancelation of this thread either.
    const outer = vat.io.swapCancelProtection(.blocked);
    defer _ = vat.io.swapCancelProtection(outer);
    vat.touch_enabled = true;
    // An event loop: it ends when the inbox closed and the last connection
    // with it.
    while (true) {
        driver.apply_commands();
        driver.mark_touched_and_starved();
        const count = driver.next_count;
        @memcpy(driver.current[0..count], driver.next[0..count]);
        driver.next_count = 0;
        for (driver.current[0..count]) |session| {
            const c = &driver.connections[session];
            assert(c.marked);
            c.marked = false;
            // A step queues at most a read, a poll, and a write; the wake
            // read takes one more. Many connections fill the queue.
            if (ring.sq_ready() + 4 > ring_entries) try driver.enter(ring, .submit);
            try driver.step(ring, c, session);
            // Frames left for the next turn.
            if (c.held_back) driver.mark(session);
            if (c.starved and !c.listed_starved) {
                c.listed_starved = true;
                driver.starved[driver.starved_count] = session;
                driver.starved_count += 1;
            }
        }
        // A step that hands the vat frames can queue frames for a
        // connection stepped before it: queuing touched that connection,
        // so it is in `next` and the loop does not sleep.
        driver.mark_touched_and_starved();
        if (std.debug.runtime_safety) try driver.assert_rest_idle(ring);
        const busy = driver.next_count > 0;
        // Slots this turn freed reach tasks waiting for one before the loop
        // sleeps.
        vat.slots_spill();
        // Results completed this turn wake their tasks together, so a task
        // woken for the first finds the rest done instead of sleeping again
        // for each: on a core it shares with this loop, the wake would hand
        // it the core after every result.
        vat.flush_wakes();
        // `step` closes connections, so this follows it: nothing would wake
        // the ring once the last one closed.
        if (driver.stopping and driver.all_free()) return;
        if (!driver.wake_armed) {
            _ = try ring.read(user_data(.wake, 0), driver.event_fd, .{
                .buffer = std.mem.asBytes(&driver.wake_count),
            }, 0);
            driver.wake_armed = true;
        }
        // Announce the wait, then look once more: the inbox lock orders a
        // post either before this look or after the announcement, so the
        // poster then writes the eventfd. Commands that came meanwhile are
        // applied on the next turn instead of waiting.
        driver.sleeping.store(true, .seq_cst);
        // A closed inbox is pending until the next turn's look stops the
        // driver.
        if (busy or (!driver.stopping and driver.vat.inbox_pending())) {
            driver.sleeping.store(false, .monotonic);
            try driver.enter(ring, .submit);
        } else {
            // The loop parks here, and only here. A cancel of its task does
            // not reach it, as the protection above blocks it: it waits on,
            // and nothing leaks or tears, as the loop holds no lock and has
            // no operation half queued. Only a post ends the wait, through the
            // eventfd read armed above, and `shutdown` is a post.
            assert(driver.wake_armed);
            try driver.enter(ring, .wait);
            driver.sleeping.store(false, .monotonic);
        }
        try driver.reap(ring);
    }
}

/// Submits what is queued and, for `.wait`, waits for a completion.
///
/// Adapted from `IO.flush_submissions` in TigerBeetle
/// (https://github.com/tigerbeetle/tigerbeetle), src/stdx/io/linux.zig at
/// aea893f0298328321d57015d84717082358c2d2d, licensed under the Apache
/// License 2.0 (LICENSES/Apache-2.0.txt). Changed: completions are handled
/// here instead of queued, and a signal ends a wait instead of retrying it.
fn enter(driver: *UringDriver, ring: *IoUring, mode: enum { submit, wait }) !void {
    while (true) {
        _ = ring.submit_and_wait(@intFromBool(mode == .wait)) catch |err| switch (err) {
            // A signal handled on this thread ends a wait early, even
            // under SA_RESTART: the loop looks again, as after a wake.
            error.SignalInterrupt => if (mode == .wait) return else continue,
            // The kernel lacks memory for the requests, or holds
            // completions the ring has no room for: completions reaped
            // free both (see liburing issue 281).
            error.SystemResources, error.CompletionQueueOvercommitted => {
                try driver.reap(ring);
                // What it reaped marked connections, and may be the wake:
                // a wait now could sleep on them, with no wake armed. The
                // loop steps them and arms the wake first. No test reaches
                // this: the queue holds every completion that can be due.
                if (mode == .wait) return;
                continue;
            },
            else => return err,
        };
        return;
    }
}

/// Handles every completion, those the kernel held for want of room too.
fn reap(driver: *UringDriver, ring: *IoUring) !void {
    var cqes: [ring_entries]linux.io_uring_cqe = undefined;
    while (true) {
        const n = ring.copy_cqes(&cqes, 0) catch |err| switch (err) {
            error.SignalInterrupt => continue,
            else => return err,
        };
        if (n == 0) return;
        for (cqes[0..n]) |cqe| driver.complete(cqe);
    }
}

/// Operations a connection has in flight at most: a read, a poll while
/// reading is held back, and a write.
const connection_ops_max = 3;

/// The oldest Linux the driver runs on: 5.10 made a ring that starts
/// disabled, so one thread makes it and another submits to it.
pub const kernel_min = "5.10";

/// What the ring may run with, the fastest first: each kernel takes the
/// first it knows. 6.1 runs completions' work only when the loop waits
/// for them, for one thread; 5.19 runs it at the loop's next syscall
/// instead of interrupting it.
const setups = [_]u32{
    linux.IORING_SETUP_SINGLE_ISSUER | linux.IORING_SETUP_DEFER_TASKRUN,
    linux.IORING_SETUP_COOP_TASKRUN,
    0,
};

/// Operations the driver issues, which `kernel_min` has.
const ops_needed = [_]linux.IORING_OP{ .READ, .SENDMSG, .POLL_ADD };

/// Makes the ring, disabled. Its completion queue holds a completion for
/// every operation that can be in flight, the wake's too, so none waits
/// in the kernel for room.
fn init_ring(
    sessions_max: u16,
) error{ IoUringDenied, IoUringUnsupported, SystemResources }!IoUring {
    const ops_max = connection_ops_max * @as(u32, sessions_max) + 1;
    // The kernel clamps it to its most, 64Ki: past 21,845 sessions, a
    // full queue holds the rest, as IORING_FEAT_NODROP does, until reaped.
    const cq_entries = std.math.ceilPowerOfTwoAssert(u32, @max(2 * ring_entries, ops_max));
    const always = linux.IORING_SETUP_R_DISABLED | linux.IORING_SETUP_CQSIZE |
        linux.IORING_SETUP_CLAMP;
    for (setups) |fast| {
        var p = std.mem.zeroInit(linux.io_uring_params, .{
            .flags = always | fast,
            .cq_entries = cq_entries,
        });
        var ring = IoUring.init_params(ring_entries, &p) catch |err| switch (err) {
            // A flag this kernel lacks.
            error.ArgumentsInvalid => continue,
            // A seccomp profile, or `kernel.io_uring_disabled`.
            error.PermissionDenied => return error.IoUringDenied,
            // No io_uring, or one before 5.4.
            error.SystemOutdated => return error.IoUringUnsupported,
            error.SystemResources,
            error.ProcessFdQuotaExceeded,
            error.SystemFdQuotaExceeded,
            => return error.SystemResources,
            else => return error.IoUringUnsupported,
        };
        errdefer ring.deinit();
        assert(ring.cq.cqes.len >= @min(cq_entries, 1 << 16));
        if (ring.features & linux.IORING_FEAT_NODROP == 0) return error.IoUringUnsupported;
        const probe = ring.get_probe() catch return error.IoUringUnsupported;
        for (ops_needed) |op| if (!probe.is_supported(op)) return error.IoUringUnsupported;
        return ring;
    }
    // Before 5.10, which made `IORING_SETUP_R_DISABLED`.
    return error.IoUringUnsupported;
}

fn user_data(op: Op, session: u16) u64 {
    return @as(u64, session) << 8 | @backingInt(op);
}

/// Steps `session`'s connection next turn.
fn mark(driver: *UringDriver, session: u16) void {
    const c = &driver.connections[session];
    if (c.marked) return;
    c.marked = true;
    driver.next[driver.next_count] = session;
    driver.next_count += 1;
}

/// Marks the connections the vat touched, and the starved ones once a slot
/// may be free.
inline fn mark_touched_and_starved(driver: *UringDriver) void {
    const vat = driver.vat;
    while (vat.touched_pop()) |session| driver.mark(session);
    if (driver.starved_count == 0) return;
    if (vat.slots_freed == driver.slots_freed_seen) return;
    driver.slots_freed_seen = vat.slots_freed;
    for (driver.starved[0..driver.starved_count]) |session| {
        driver.connections[session].listed_starved = false;
        driver.mark(session);
    }
    driver.starved_count = 0;
}

/// Safe builds: a connection the turn did not step, and that waits for no
/// slot, has nothing to do, or the vat failed to touch it. Steps a few
/// each turn, in turn, to check: it must change nothing. Stepping all of
/// them would make every turn cost every connection.
fn assert_rest_idle(driver: *UringDriver, ring: *IoUring) !void {
    const n: u32 = @intCast(driver.connections.len);
    for (0..@min(n, idle_checks_per_turn)) |_| {
        const i = driver.idle_check_next;
        driver.idle_check_next = if (i + 1 == n) 0 else i + 1;
        const c = &driver.connections[i];
        if (c.state == .free or c.marked or c.listed_starved) continue;
        const before = idle_view(c);
        const queued = ring.sq_ready();
        if (queued + 3 > ring_entries) continue;
        try driver.step(ring, c, @intCast(i));
        assert(std.meta.eql(before, idle_view(c)));
        assert(ring.sq_ready() == queued);
    }
}

const idle_checks_per_turn = 4;

fn idle_view(c: *const Connection) [14]u32 {
    return .{
        @backingInt(c.state),    c.read_slot,                   c.read_bytes,
        c.tail_slot,             @intFromBool(c.reading),       @intFromBool(c.held_back),
        @intFromBool(c.starved), @intFromBool(c.read_ended),    @intFromBool(c.polling),
        @intFromBool(c.hung_up), @intFromBool(c.watching),      c.write_count,
        c.iovec_count,           @intFromBool(c.outbox_closed),
    };
}

fn all_free(driver: *UringDriver) bool {
    for (driver.connections) |c| if (c.state != .free) return false;
    return true;
}

/// Applies one batch of the commands waiting in the inbox, without
/// blocking, as the std.Io actor does: the loop steps the connections and
/// wakes waiting tasks between batches, and does not sleep while commands
/// wait.
fn apply_commands(driver: *UringDriver) void {
    const vat = driver.vat;
    var batch: [64]Vat.Command = undefined;
    const n = vat.inbox.getUncancelable(vat.io, &batch, 0) catch {
        // After the close, nothing posts to `later`: one pass drains it.
        vat.apply_later();
        assert(vat.later_count == 0);
        driver.stop();
        return;
    };
    for (batch[0..n]) |command| {
        if (command == .open) {
            const c = &driver.connections[command.open.session];
            assert(c.state == .free);
            c.state = .open;
            driver.mark(command.open.session);
        }
        vat.apply(command);
    }
    vat.apply_later();
    vat.drain_dropped();
}

/// The inbox closed: ends every connection.
fn stop(driver: *UringDriver) void {
    if (driver.stopping) return;
    driver.stopping = true;
    for (driver.connections, 0..) |*c, i| {
        if (c.state == .open) driver.disconnect(c, @intCast(i));
    }
}

/// Ends a connection from this side: the vat fails what depended on it, and
/// the peer sees the socket close.
fn disconnect(driver: *UringDriver, c: *Connection, session: u16) void {
    assert(c.state == .open);
    c.state = .closing;
    driver.vat.apply(.{ .disconnected = session });
    // Wakes a read in flight with end of stream.
    _ = linux.shutdown(c.fd, linux.SHUT.RDWR);
}

/// Queues what one connection needs next.
fn step(driver: *UringDriver, ring: *IoUring, c: *Connection, session: u16) !void {
    switch (c.state) {
        .free => return,
        .open, .closing => {},
    }
    c.budget = Vat.read_ahead_max(driver.vat.options);
    c.held_back = false;
    c.starved = false;
    if (c.tail_slot != none) {
        if (c.state == .open) driver.move_tail(c, session) else driver.release_tail(c);
    }
    // While a call of the peer waits for an answer to end, nothing more
    // is read: the frames left in the buffer go once it has one. A layer's
    // go with a read in flight too, which only adds to its buffer: over
    // TLS, one may be in flight from while reading was held back.
    const allowed = driver.vat.read_allowed(session);
    if (c.state == .open and allowed and c.tail_slot == none) {
        if (c.layer) |layer| {
            driver.decode(c, layer, session);
        } else if (!c.reading) {
            driver.deliver_frames(c, session);
        }
    }
    const wire_ended = if (c.layer) |layer| layer.wire_ended or layer.tls_failed else false;
    if (c.state == .open and driver.vat.read_allowed(session) and !c.reading and
        !c.read_ended and !wire_ended and c.tail_slot == none and !c.held_back and !c.starved)
    {
        if (c.layer) |layer| {
            try driver.queue_wire_read(ring, c, layer, session);
        } else {
            try driver.queue_read(ring, c, session);
        }
    }
    // Held back, the loop reads nothing that would show the peer hung up,
    // and that may be all that ends the wait. Over TLS it reads on, while
    // its buffer has room, as the peer may end TLS and keep the socket.
    // A WebSocket close is not looked for: as on std.Io, the peer's end
    // shows once it hangs up, which RFC 6455 has it do after the close.
    if (c.state == .open and (!driver.vat.read_allowed(session) or c.starved) and !c.polling and
        !c.read_ended and !c.hung_up)
    {
        const tls = if (c.layer) |layer| layer.link.in == &layer.link.tls.reader else false;
        if (c.layer != null and c.layer.?.input_done()) {
            // The layer saw the end while reading went on: a read would
            // wait for a peer that may send nothing more.
            c.hung_up = true;
            driver.vat.apply(.{ .hung_up = session });
        } else if (tls and !c.reading) try driver.queue_wire_read(ring, c, c.layer.?, session);
        if (!c.hung_up and (!tls or !c.reading)) {
            const hangup = linux.EPOLL.RDHUP | linux.EPOLL.HUP | linux.EPOLL.ERR;
            _ = try ring.poll_add(user_data(.poll, session), c.fd, hangup);
            c.polling = true;
        }
    }
    if (!c.writing) {
        if (c.iovec_count > 0) {
            // The rest of a short write.
            try submit_write(ring, c, session);
        } else {
            try driver.queue_write(ring, c, session);
        }
    }
    // The vat ended the session, itself or after the peer's end of stream,
    // and its last frames are out, with a layer's end after them.
    const layer_ended = if (c.layer) |layer| layer.ended else true;
    if (c.state == .open and c.outbox_closed and c.iovec_count == 0 and layer_ended) {
        driver.disconnect(c, session);
    }
    if (c.state == .closing and !c.reading and !c.writing and !c.polling and !c.watching and
        c.outbox_closed)
    {
        driver.close(c, session);
    }
}

fn queue_read(driver: *UringDriver, ring: *IoUring, c: *Connection, session: u16) !void {
    const vat = driver.vat;
    if (c.watching) return;
    if (c.read_slot == none) {
        // The session's own slot first. Without it, a shared one only once
        // the peer sent: an idle connection holds none that other sessions
        // could answer with, which costs a busy one a poll per read while
        // its frames hold its own.
        c.read_slot = vat.reserve_take(session) orelse slot: {
            if (!c.readable) {
                const ready = linux.EPOLL.IN | linux.EPOLL.RDHUP | linux.EPOLL.HUP |
                    linux.EPOLL.ERR;
                _ = try ring.poll_add(user_data(.readable, session), c.fd, ready);
                c.watching = true;
                return;
            }
            break :slot vat.slot_try_take() orelse {
                c.starved = true; // Retried next turn.
                return;
            };
        };
        c.readable = false;
        c.read_bytes = 0;
    }
    const bytes = vat.slot_bytes(c.read_slot);
    assert(c.read_bytes < bytes.len);
    const free = bytes[c.read_bytes..][0..read_len(vat, bytes[0..c.read_bytes], bytes.len)];
    _ = try ring.read(user_data(.read, session), c.fd, .{ .buffer = free }, 0);
    c.reading = true;
}

/// Bytes a read takes past the frame it is in, at most: the start of the
/// frames after it, which `move_tail` copies out.
const read_ahead_bytes = 16 * 1024;

/// How much of a slot holding `have` to read into: the rest of its frame,
/// and at most `read_ahead_bytes` past it, so a large frame ends its read
/// and leaves no large tail to copy, as TigerBeetle's `MessageBuffer`
/// receives a message into its own buffer. A frame not yet sized reads as
/// much.
fn read_len(vat: *Vat, have: []const u8, slot_len: usize) usize {
    assert(have.len < slot_len);
    const all = slot_len - have.len;
    // A frame the vat refuses is read as one not yet sized, and refused.
    const size = (vat.frame_bytes(have) catch null) orelse return @min(all, read_ahead_bytes);
    return @min(all, (size -| have.len) + read_ahead_bytes);
}

/// Gathers the frames waiting in the outbox into one write. After a write
/// failed, returns them all to the vat at once instead: no completion may
/// be left to come, so nothing would bring the loop back for the rest.
fn queue_write(driver: *UringDriver, ring: *IoUring, c: *Connection, session: u16) !void {
    while (try driver.queue_batch(ring, c, session)) {}
}

/// One batch of `queue_write`. Returns whether to gather another.
fn queue_batch(driver: *UringDriver, ring: *IoUring, c: *Connection, session: u16) !bool {
    const vat = driver.vat;
    assert(c.write_count == 0);
    c.iovec_at = 0;
    const outbox = &vat.sessions[session].outbox;
    while (c.write_count < Vat.write_batch_max) {
        if (c.outbox_closed) break;
        // Takes all it can at once: each take locks the outbox.
        const taken = c.write_entries[c.write_count..];
        const n = outbox.getUncancelable(vat.io, taken, 0) catch {
            c.outbox_closed = true;
            break;
        };
        if (n == 0) break;
        const records = driver.records[@as(usize, session) * Vat.write_batch_max ..];
        for (taken[0..n]) |entry| {
            const at = c.write_count;
            const frame = vat.handle_frame(session, entry, &records[at]);
            c.iovecs[at] = .{ .base = frame.ptr, .len = frame.len };
            c.write_count += 1;
        }
    }
    if (c.write_failed) {
        if (c.layer) |layer| {
            layer.pong_len = null;
            layer.ended = true;
        }
        if (c.write_count == 0) return false;
        driver.write_done(c, session);
        return true;
    }
    if (c.layer) |layer| {
        driver.encode(c, layer) catch {
            // Out of memory: the connection ends as after a failed write.
            c.write_failed = true;
            driver.write_done(c, session);
            return true;
        };
        const bytes = layer.out.written();
        if (bytes.len == 0) return false;
        c.iovecs[0] = .{ .base = bytes.ptr, .len = bytes.len };
        c.iovec_count = 1;
    } else {
        if (c.write_count == 0) return false;
        c.iovec_count = c.write_count;
    }
    try submit_write(ring, c, session);
    return false;
}

/// Encodes the batch's frames into the layer's buffer, after a pong the
/// read side asked for, and before the end once the outbox closed.
fn encode(driver: *UringDriver, c: *Connection, layer: *Layer) Io.Writer.Error!void {
    const io = driver.vat.io;
    const link = &layer.link;
    assert(layer.out.written().len == 0);
    if (link.websocket) |role| if (layer.pong_len) |n| {
        // Nothing may follow the close (RFC 6455 5.5.1).
        if (!layer.ended) {
            try websocket.write_frame(link.out, .pong, layer.pong[0..n], Link.mask(io, role));
        }
        layer.pong_len = null;
    };
    for (c.iovecs[0..c.write_count]) |v| try link.write(io, v.base[0..v.len]);
    if (c.outbox_closed and !layer.ended) {
        try link.end_unflushed(io);
        layer.ended = true;
    }
    // Over TLS, encrypts what is left into `out`.
    try link.out.flush();
}

fn submit_write(ring: *IoUring, c: *Connection, session: u16) !void {
    assert(c.iovec_at < c.iovec_count);
    const rest = c.iovecs[c.iovec_at..c.iovec_count];
    c.message = .{
        .name = null,
        .namelen = 0,
        .iov = rest.ptr,
        .iovlen = rest.len,
        .control = null,
        .controllen = 0,
        .flags = 0,
    };
    // A peer that reset the connection fails the write with EPIPE instead
    // of raising SIGPIPE, which would end the process unless something
    // handles it.
    _ = try ring.sendmsg(user_data(.write, session), c.fd, &c.message, linux.MSG.NOSIGNAL);
    c.writing = true;
}

fn complete(driver: *UringDriver, cqe: linux.io_uring_cqe) void {
    const op: Op = @fromBackingInt(@intCast(@as(u8, @truncate(cqe.user_data))));
    const session: u16 = @intCast(cqe.user_data >> 8);
    if (op != .wake) driver.mark(session);
    switch (op) {
        .wake => driver.wake_armed = false,
        .read => driver.read_done(&driver.connections[session], session, cqe.res),
        .write => {
            const c = &driver.connections[session];
            assert(c.writing);
            c.writing = false;
            driver.written(c, session, cqe.res);
        },
        .poll => driver.polled(&driver.connections[session], session, cqe.res),
        .readable => {
            const c = &driver.connections[session];
            assert(c.watching);
            c.watching = false;
            c.readable = true;
        },
    }
}

/// Bytes of a write went out. Resubmits the rest next turn, by leaving the
/// batch in place, or returns the batch's slots to the vat.
fn written(driver: *UringDriver, c: *Connection, session: u16, res: i32) void {
    if (res <= 0) {
        c.write_failed = true;
        return driver.write_done(c, session);
    }
    var left: usize = @intCast(res);
    while (left > 0) {
        assert(c.iovec_at < c.iovec_count);
        const v = &c.iovecs[c.iovec_at];
        if (left < v.len) {
            v.base += left;
            v.len -= left;
            left = 0;
        } else {
            left -= v.len;
            c.iovec_at += 1;
        }
    }
    // A short write leaves the batch in place: `step` submits the rest.
    if (c.iovec_at == c.iovec_count) driver.write_done(c, session);
}

fn write_done(driver: *UringDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    for (c.write_entries[0..c.write_count]) |handle| {
        if (vat.handle_slot(handle)) |slot| vat.apply(.{ .written = slot });
    }
    const returns = vat.records_written(session, c.write_entries[0..c.write_count]);
    if (returns > 0) vat.apply(.{ .returns_written = .{ .session = session, .count = returns } });
    c.write_count = 0;
    c.iovec_count = 0;
    c.iovec_at = 0;
    if (c.layer) |layer| layer.out.clearRetainingCapacity();
    if (c.write_failed) {
        // Nothing more goes out. A reader may not see the end: none runs
        // while every slot is held, or while reading is held back.
        if (c.state == .open) {
            driver.disconnect(c, session);
        } else {
            _ = linux.shutdown(c.fd, linux.SHUT.RDWR);
        }
    }
}

fn read_done(driver: *UringDriver, c: *Connection, session: u16, res: i32) void {
    assert(c.reading);
    c.reading = false;
    if (c.layer) |layer| {
        const direct = layer.ws_direct;
        layer.ws_direct = false;
        if (res <= 0) {
            layer.wire_ended = true;
        } else if (direct) {
            // As `take_ws` takes a payload, with the bytes already in place.
            const n: u32 = @intCast(res);
            assert(n <= layer.ws_left);
            const part = driver.vat.slot_bytes(c.read_slot)[c.read_bytes..][0..n];
            if (layer.ws_mask) |m| websocket.apply_mask(part, m, layer.ws_offset);
            c.read_bytes += n;
            layer.ws_offset += n;
            layer.ws_left -= n;
            if (layer.ws_left == 0) layer.ws = if (layer.ws_fin) .whole else .header;
        } else {
            layer.link.net_in.interface.end += @intCast(res);
        }
        return driver.decode(c, layer, session);
    }
    if (res <= 0) {
        c.read_ended = true;
        driver.release_read_slot(c);
        // The vat ends the session once its parked frames are handled
        // (`Vat.input_ended`). What it queued, its `Abort` last, goes out
        // first, as C++ writes before it shuts the stream: `step`
        // disconnects once the outbox closed.
        if (c.state == .open) driver.vat.apply(.{ .read_ended = session });
        return;
    }
    c.read_bytes += @intCast(res);
    driver.deliver_frames(c, session);
}

/// The peer hung up, or this side shut the socket. Frames sent after the
/// held call are dropped with the session, as the disconnect would cancel
/// their calls. Once reading goes on, a read sees the end instead.
fn polled(driver: *UringDriver, c: *Connection, session: u16, res: i32) void {
    assert(c.polling);
    c.polling = false;
    if (res < 0 or c.state != .open) return;
    if (driver.vat.read_allowed(session)) {
        // Still without a slot, the connection may wait for one forever:
        // the session ends now, as `Vat.slot_wait_end` has it.
        if (!c.starved) return;
        c.hung_up = true;
        return driver.vat.apply(.{ .disconnected = session });
    }
    // The loop reads to the end once the vat lets it go on: see
    // `Vat.hung_up`.
    c.hung_up = true;
    driver.vat.apply(.{ .hung_up = session });
}

/// Hands the vat the whole frames in the read slot: the first, then the
/// rest through `move_tail`.
fn deliver_frames(driver: *UringDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    if (c.state == .open and c.read_slot != none and vat.read_allowed(session)) {
        if (c.budget == 0) {
            c.held_back = true;
            return;
        }
        const bytes = vat.slot_bytes(c.read_slot);
        const size = (vat.frame_bytes(bytes[0..c.read_bytes]) catch {
            return driver.refuse(c, .{ .refused = session });
        }) orelse return;
        if (size > c.read_bytes) return;
        // Part of the next frame came with this one: keep the buffer, and
        // move the frames after this one out of it one at a time.
        const tail = c.read_bytes - size;
        const slot = c.read_slot;
        c.read_slot = none;
        c.read_bytes = 0;
        if (tail > 0) {
            vat.slot_hold(slot);
            c.tail_slot = slot;
            c.tail_start = size;
            c.tail_bytes = tail;
        }
        c.budget -= 1;
        vat.apply(.{ .frame = .{ .session = session, .slot = slot } });
        if (tail > 0) return driver.move_tail(c, session);
    }
}

/// Moves what is left in a held slot to fresh slots, once they are free: a
/// whole frame with more after it alone, so each byte moves once, and the
/// rest into the read slot.
fn move_tail(driver: *UringDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    assert(c.state == .open);
    while (c.tail_slot != none) {
        assert(c.read_slot == none);
        // Held back, the rest stays in its slot: copying it out now would
        // copy it again for each call that waits.
        if (!vat.read_allowed(session)) return;
        if (c.budget == 0) {
            c.held_back = true;
            return;
        }
        const next = vat.read_slot_try(session) orelse {
            if (vat.slot_reclaim(c.tail_slot)) {
                // The rest moves to the start of its own slot instead.
                const bytes = vat.slot_bytes(c.tail_slot);
                std.mem.copyForwards(u8, bytes, bytes[c.tail_start..][0..c.tail_bytes]);
                driver.moved_bytes += c.tail_bytes;
                c.read_slot = c.tail_slot;
                c.read_bytes = c.tail_bytes;
                c.tail_slot = none;
                c.tail_bytes = 0;
                return driver.deliver_frames(c, session);
            }
            c.starved = true; // Retried next turn, or once the frame lets go.
            return;
        };
        const held = vat.slots[c.tail_slot].bytes[c.tail_start..][0..c.tail_bytes];
        const size = (vat.frame_bytes(held) catch null) orelse held.len;
        if (size < held.len) {
            @memcpy(vat.slot_bytes(next)[0..size], held[0..size]);
            driver.moved_bytes += size;
            c.budget -= 1;
            c.tail_start += @intCast(size);
            c.tail_bytes -= @intCast(size);
            vat.apply(.{ .frame = .{ .session = session, .slot = next } });
            continue;
        }
        @memcpy(vat.slot_bytes(next)[0..held.len], held);
        driver.moved_bytes += held.len;
        c.read_slot = next;
        c.read_bytes = @intCast(held.len);
        driver.release_tail(c);
        return driver.deliver_frames(c, session);
    }
}

fn release_tail(driver: *UringDriver, c: *Connection) void {
    if (c.tail_slot == none) return;
    driver.vat.apply(.{ .written = c.tail_slot });
    c.tail_slot = none;
    c.tail_bytes = 0;
}

/// The peer sent a frame this vat will not read: ends the connection.
fn refuse(driver: *UringDriver, c: *Connection, command: Vat.Command) void {
    driver.release_read_slot(c);
    c.read_ended = true;
    // The vat aborts now; the outbox, the `Abort` last, goes out first.
    driver.vat.apply(command);
}

fn release_read_slot(driver: *UringDriver, c: *Connection) void {
    if (c.read_slot == none) return;
    // The kernel may still write into it.
    if (c.layer) |layer| assert(!layer.ws_direct);
    driver.vat.slot_give(driver.vat.io, c.read_slot);
    // Counted as freed, so the starved connections step again.
    driver.vat.slots_freed +%= 1;
    c.read_slot = none;
    c.read_bytes = 0;
}

/// Every operation on the connection finished: closes it and frees the
/// session.
fn close(driver: *UringDriver, c: *Connection, session: u16) void {
    assert(c.state == .closing);
    assert(c.write_count == 0);
    driver.release_read_slot(c);
    driver.release_tail(c);
    _ = linux.close(c.fd);
    if (c.layer) |layer| {
        layer.out.deinit();
        driver.gpa.destroy(layer);
    }
    c.* = .{ .marked = c.marked, .listed_starved = c.listed_starved };
    driver.vat.apply(.{ .closed = session });
}

/// Reads more of a layered connection's bytes, after what it holds.
fn queue_wire_read(
    driver: *UringDriver,
    ring: *IoUring,
    c: *Connection,
    layer: *Layer,
    session: u16,
) !void {
    const wire = &layer.link.net_in.interface;
    const held = wire.buffered();
    // A WebSocket payload larger than the buffer, with nothing of it held,
    // is read straight into its slot, all that is left of it and no more:
    // as a plain read stops at its frame, so few reads take a large message
    // and a small one reads as before.
    if (layer.link.in == wire and layer.ws == .payload and held.len == 0 and
        c.read_slot != none and layer.ws_left > wire.buffer.len)
    {
        const slot = driver.vat.slot_bytes(c.read_slot);
        assert(layer.ws_left <= slot.len - c.read_bytes);
        const part = slot[c.read_bytes..][0..@intCast(layer.ws_left)];
        _ = try ring.read(user_data(.read, session), c.fd, .{ .buffer = part }, 0);
        layer.ws_direct = true;
        c.reading = true;
        return;
    }
    if (wire.seek > 0) {
        @memmove(wire.buffer[0..held.len], held);
        wire.seek = 0;
        wire.end = held.len;
    }
    // Full: what it holds goes first, into the vat or TLS's buffer.
    if (wire.end == wire.buffer.len) return;
    _ = try ring.read(user_data(.read, session), c.fd, .{ .buffer = wire.buffer[wire.end..] }, 0);
    c.reading = true;
}

/// Hands the vat each whole message a layered connection read, while it
/// may take more, and answers what else the peer sent.
fn decode(driver: *UringDriver, c: *Connection, layer: *Layer, session: u16) void {
    const vat = driver.vat;
    const link = &layer.link;
    const tls = link.in == &link.tls.reader;
    if (c.state != .open or c.read_ended) return;
    if (!vat.read_allowed(session)) {
        // Held back, the loop reads on over TLS to see the peer end it,
        // which a poll cannot: see `Vat.hung_up`.
        if (tls) decrypt_more(layer);
        if (layer.input_done() and !c.hung_up) {
            c.hung_up = true;
            vat.apply(.{ .hung_up = session });
        }
        return;
    }
    while (c.state == .open and !c.read_ended and vat.read_allowed(session)) {
        if (tls) decrypt_more(layer);
        const step_result = if (link.websocket) |role|
            driver.take_ws(c, layer, role, session)
        else
            driver.take_frame(c, session, link.in.buffered());
        // As the std.Io driver: only a message too large or a text message
        // is refused, and a stream that breaks otherwise ends as if the peer
        // hung up.
        const used = step_result catch |err| switch (err) {
            error.Refused => return driver.refuse(c, .{ .refused = session }),
            error.Text => return driver.refuse(c, .{ .refused_text = session }),
            else => return driver.ended(c, session),
        } orelse break;
        link.in.toss(used);
    }
    // The peer's stream or TLS ended, or TLS failed, and every whole
    // message it sent before went to the vat: what is left, a frame cut
    // short, can never be whole. The loop stopped for want of bytes, not
    // for a message held back for the next turn, which has left the buffer
    // but not reached the vat.
    if (c.state == .open and !c.read_ended and !c.held_back and !c.starved and
        vat.read_allowed(session) and layer.input_done())
    {
        driver.ended(c, session);
    }
}

/// The peer ended the stream: as after a read of none.
fn ended(driver: *UringDriver, c: *Connection, session: u16) void {
    assert(c.state == .open);
    c.read_ended = true;
    driver.release_read_slot(c);
    driver.vat.apply(.{ .read_ended = session });
}

/// Decrypts as `decrypt` does, until a record fails: see `Layer.tls_failed`.
fn decrypt_more(layer: *Layer) void {
    if (layer.tls_failed) return;
    decrypt(&layer.link) catch {
        layer.tls_failed = true;
    };
}

/// Decrypts the whole TLS records read, while TLS's buffer has room.
fn decrypt(link: *Link) !void {
    const wire = &link.net_in.interface;
    const r = &link.tls.reader;
    while (!link.tls.received_close_notify and !link.in_full()) {
        const held = wire.buffered();
        if (held.len < 5) return;
        const size = 5 + @as(usize, std.mem.readInt(u16, held[3..5], .big));
        if (size > wire.buffer.len) return error.TlsRecordOverflow;
        if (held.len < size) return;
        // One record. Only after a whole one, so TLS never reads the socket.
        var none_: [0][]u8 = .{};
        _ = try r.vtable.readVec(r, &none_);
    }
}

/// A slot for the message being put together, or null when none is free,
/// to retry on a later turn.
fn message_slot(driver: *UringDriver, c: *Connection) ?[]u8 {
    if (c.read_slot == none) {
        const session: u16 = @intCast(c - driver.connections.ptr);
        c.read_slot = driver.vat.read_slot_try(session) orelse {
            c.starved = true;
            return null;
        };
        c.read_bytes = 0;
    }
    return driver.vat.slot_bytes(c.read_slot);
}

/// Hands the vat the message in `read_slot`. Returns false when it may
/// take no more this turn.
fn deliver_message(driver: *UringDriver, c: *Connection, session: u16) bool {
    if (c.budget == 0) {
        c.held_back = true;
        return false;
    }
    c.budget -= 1;
    const slot = c.read_slot;
    c.read_slot = none;
    c.read_bytes = 0;
    driver.vat.apply(.{ .frame = .{ .session = session, .slot = slot } });
    return true;
}

/// Copies what it can of one framed message from `bytes` to `read_slot`,
/// as the std.Io driver's `read_frame` reads it. Returns how many bytes it
/// took, or null when it can go no further now.
fn take_frame(driver: *UringDriver, c: *Connection, session: u16, bytes: []const u8) !?usize {
    const vat = driver.vat;
    const slot = driver.message_slot(c) orelse return null;
    const have: usize = c.read_bytes;
    // The bytes the message needs so far: its first word, then its
    // segment table, then all of it.
    const want: usize = if (have < 8) 8 else (try vat.frame_bytes(slot[0..have])) orelse blk: {
        const count: usize = std.mem.readInt(u32, slot[0..4], .little) + 1;
        break :blk std.mem.alignForward(usize, 4 + 4 * count, 8);
    };
    assert(want >= have and want <= slot.len);
    if (want == have) {
        // Whole: `frame_bytes` gave its size.
        return if (driver.deliver_message(c, session)) 0 else null;
    }
    const n = @min(want - have, bytes.len);
    if (n == 0) return null;
    @memcpy(slot[have..][0..n], bytes[0..n]);
    c.read_bytes += @intCast(n);
    return n;
}

/// Takes what it can of the WebSocket frames read, putting a message's
/// payload together in `read_slot`, as the std.Io driver's
/// `read_message` does. Returns how many bytes it took, or null when it
/// can go no further now.
fn take_ws(
    driver: *UringDriver,
    c: *Connection,
    layer: *Layer,
    role: websocket.Role,
    session: u16,
) !?usize {
    const bytes = layer.link.in.buffered();
    switch (layer.ws) {
        .header => {
            var r: Io.Reader = .fixed(bytes);
            const header = websocket.read_header(&r, role) catch |err| switch (err) {
                error.EndOfStream => return null,
                else => return err,
            };
            const head = r.seek;
            switch (header.opcode) {
                .ping, .pong => {
                    const len: usize = @intCast(header.len);
                    if (bytes.len < head + len) return null;
                    if (header.opcode == .ping) {
                        const payload = layer.pong[0..len];
                        @memcpy(payload, bytes[head..][0..len]);
                        if (header.mask) |m| websocket.apply_mask(payload, m, 0);
                        layer.pong_len = @intCast(len);
                    }
                    return head + len;
                },
                .close => return error.EndOfStream,
                .binary => if (layer.ws_started) return error.ProtocolError,
                .continuation => if (!layer.ws_started) return error.ProtocolError,
                .text => return error.Text,
                _ => unreachable,
            }
            layer.ws_started = true;
            layer.ws_fin = header.fin;
            layer.ws_mask = header.mask;
            layer.ws_left = header.len;
            layer.ws_offset = 0;
            layer.ws = .payload;
            return head;
        },
        .payload => {
            const slot = driver.message_slot(c) orelse return null;
            if (layer.ws_left > slot.len - c.read_bytes) return error.Refused;
            const n: usize = @intCast(@min(layer.ws_left, bytes.len));
            if (n == 0 and layer.ws_left > 0) return null;
            const part = slot[c.read_bytes..][0..n];
            if (layer.ws_mask) |m| {
                copy_masked(part, bytes[0..n], m, layer.ws_offset);
            } else {
                @memcpy(part, bytes[0..n]);
            }
            c.read_bytes += @intCast(n);
            layer.ws_offset += n;
            layer.ws_left -= n;
            if (layer.ws_left == 0) layer.ws = if (layer.ws_fin) .whole else .header;
            return n;
        },
        .whole => {
            const slot = driver.message_slot(c) orelse return null;
            // Bytes past the frame are ignored, as by C++'s
            // `FlatArrayMessageReader`.
            const size = (try driver.vat.frame_bytes(slot[0..c.read_bytes])) orelse
                return error.Refused;
            if (size > c.read_bytes) return error.Refused;
            if (!driver.deliver_message(c, session)) return null;
            layer.ws = .header;
            layer.ws_started = false;
            return 0;
        },
    }
}

/// Copies `src`, which starts `offset` bytes into a payload, to `dest`
/// unmasked: `websocket.apply_mask` fused with the copy, so each byte is
/// read and written once.
fn copy_masked(dest: []u8, src: []const u8, mask: [4]u8, offset: u64) void {
    assert(dest.len == src.len);
    const shift: u2 = @truncate(offset);
    const lined: [4]u8 = .{ mask[shift], mask[shift +% 1], mask[shift +% 2], mask[shift +% 3] };
    const lanes = 32;
    const V = @Vector(lanes, u8);
    const words: @Vector(lanes / 4, u32) = @splat(@bitCast(lined));
    const wide: V = @bitCast(words);
    var i: usize = 0;
    while (i + lanes <= src.len) : (i += lanes) {
        dest[i..][0..lanes].* = @as(V, src[i..][0..lanes].*) ^ wide;
    }
    for (dest[i..], src[i..], i..) |*d, b, j| d.* = b ^ lined[j % 4];
}
