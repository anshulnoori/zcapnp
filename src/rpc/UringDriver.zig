//! Runs a vat on one Linux thread with io_uring: the actor and every
//! connection's reads and writes share one ring and one loop.
//!
//! Each turn of the loop applies the commands other tasks posted, queues a
//! read for each connection that lacks one and a write for each connection
//! with frames to send, then submits them all with one `io_uring_enter` and
//! handles what completed. Reads land in the vat's message slots, which are
//! one registered buffer: a frame is parsed where the kernel put it, and only
//! the start of the next frame, read along with it, is copied to a fresh
//! slot. Writes gather a batch of frames into one `writev`; a lone
//! one-segment frame goes out with `write_fixed` from the registered buffer.
//! Zero-copy sends would not pay: a frame larger than the 8 KiB first
//! segment has several segments, and `send_zc` takes one buffer.
//!
//! Tasks on other threads post to the vat as with any driver; posting writes
//! an eventfd that the ring always has a read queued on.

const std = @import("std");
const assert = std.debug.assert;
const linux = std.os.linux;
const posix = std.posix;
const Io = std.Io;
const IoUring = linux.IoUring;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");

const UringDriver = @This();

/// Submission queue entries. The loop submits whenever the queue could
/// not take another connection's entries.
const ring_entries = 256;
/// Frames gathered into one write.
const write_batch_count = Vat.write_batch_max;
/// Iovecs of one write: a frame is one per segment.
const write_iovecs_max = 256;
const none: u32 = std.math.maxInt(u32);

comptime {
    assert(std.math.isPowerOfTwo(ring_entries));
    assert(write_iovecs_max >= write_batch_count);
    // The handles a connection holds, the batch in flight and the one it
    // carries, fit in `write_entries`: see `Vat.records_count`.
    assert(@typeInfo(@FieldType(Connection, "write_entries")).array.len <= Vat.write_batch_max);
}

/// What a completion is for, in the low byte of its user data. The session
/// is in the bytes above it.
const Op = enum(u8) { wake, read, write, poll };

vat: *Vat,
gpa: std.mem.Allocator,
connections: []Connection,
event_fd: linux.fd_t,
/// Where the eventfd read lands.
wake_count: u64 = 0,
wake_armed: bool = false,
/// Whether the loop may be about to wait in the kernel, so a post must
/// write the eventfd to wake it. Otherwise the loop applies the post on
/// its next turn without one, sparing a syscall on each side.
sleeping: std.atomic.Value(bool) = .init(false),
/// Whether the slots are one registered buffer. Registering fails when the
/// slots exceed the memory-lock limit; plain reads and writes then serve.
registered: bool = false,
/// Set once the inbox closed: the loop ends when every connection closed.
stopping: bool = false,

const Connection = struct {
    state: enum { free, open, closing } = .free,
    fd: linux.fd_t = -1,
    /// The slot being read into, and how many bytes of it hold data.
    read_slot: u32 = none,
    read_bytes: u32 = 0,
    /// The start of the next frame, left in a delivered frame's slot when
    /// no slot was free to move it to. Reading waits until it moves.
    tail_slot: u32 = none,
    tail_start: u32 = 0,
    tail_bytes: u32 = 0,
    reading: bool = false,
    /// The peer closed, or a read failed.
    read_ended: bool = false,
    /// Watching for the peer to hang up while reading is held back.
    polling: bool = false,
    /// Entries of the write in flight, the frames of its records, and an
    /// entry taken from the outbox that did not fit the batch.
    write_entries: [write_batch_count]u32 = undefined,
    write_count: u32 = 0,
    records: [write_batch_count]Vat.RecordBuffer = undefined,
    /// Whether the batch has a record, whose frame is outside the
    /// registered buffer.
    write_records: bool = false,
    carry: ?u32 = null,
    iovecs: [write_iovecs_max]posix.iovec_const = undefined,
    iovec_count: u32 = 0,
    /// The first iovec not yet fully written.
    iovec_at: u32 = 0,
    writing: bool = false,
    write_failed: bool = false,
    outbox_closed: bool = false,
};

/// Prepares the driver for `vat`, which must not be running on another
/// driver. Call `run` next, on the thread that will run the vat.
pub fn init(driver: *UringDriver, vat: *Vat, gpa: std.mem.Allocator) !void {
    const connections = try gpa.alloc(Connection, vat.options.sessions_max);
    errdefer gpa.free(connections);
    @memset(connections, .{});
    const rc = linux.eventfd(0, linux.EFD.CLOEXEC);
    switch (linux.errno(rc)) {
        .SUCCESS => {},
        else => |e| return posix.unexpectedErrno(e),
    }
    const cores = std.Thread.getCpuCount() catch 1;
    driver.* = .{
        .vat = vat,
        .gpa = gpa,
        .connections = connections,
        .event_fd = @intCast(rc),
    };
    vat.wake = .{ .ctx = driver, .function = wake };
    // The loop has a thread of its own, so a task waiting for a result may
    // spin while it runs on another core. With every thread pinned to one
    // core, spinning would only delay the loop, and yielding to it hands
    // it the core before it has much to do: the task just sleeps. The
    // std.Io driver's tasks need the cores more than its waiters would
    // gain.
    vat.spin_before_sleep = cores > 1;
}

pub fn deinit(driver: *UringDriver) void {
    for (driver.connections) |c| assert(c.state == .free);
    driver.vat.wake = null;
    _ = linux.close(driver.event_fd);
    driver.gpa.free(driver.connections);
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
/// `Vat.bootstrap`.
pub fn attach(driver: *UringDriver, io: Io, stream: Io.net.Stream) rpc.Error!u16 {
    const vat = driver.vat;
    rpc.no_delay(stream);
    const session = try vat.session_take(io);
    const c = &driver.connections[session];
    // The session was free, so the loop reads only the entry's state until
    // it applies `.open`, which the inbox orders after this write. Until
    // then the entry stays free, so a failed post leaves it as it was.
    assert(c.state == .free);
    c.fd = stream.socket.handle;
    vat.post(io, .{ .open = session }) catch |err| {
        vat.session_free.putOneUncancelable(io, session) catch unreachable;
        return err;
    };
    return session;
}

/// Stops the loop once every connection closed. Any task.
pub fn shutdown(driver: *UringDriver, io: Io) void {
    driver.vat.post_uncancelable(io, .shutdown);
}

/// The loop: runs the vat until `shutdown` and every connection closed.
/// The ring belongs to the calling thread.
pub fn run(driver: *UringDriver) !void {
    var ring = try init_ring();
    defer ring.deinit();
    const vat = driver.vat;
    driver.registered = blk: {
        // The kernel faults in every page before it checks the limit, so a
        // registration bound to fail would leave all of them resident.
        const limit = posix.getrlimit(.MEMLOCK) catch break :blk false;
        if (limit.cur != linux.RLIM.INFINITY and vat.bytes_buffer.len > limit.cur) break :blk false;
        const iovec: posix.iovec = .{ .base = vat.bytes_buffer.ptr, .len = vat.bytes_buffer.len };
        ring.register_buffers(&.{iovec}) catch break :blk false;
        break :blk true;
    };
    var cqes: [ring_entries]linux.io_uring_cqe = undefined;
    // An event loop: it ends when the inbox closed and the last connection
    // with it.
    while (true) {
        driver.apply_commands();
        for (driver.connections, 0..) |*c, i| {
            // A step queues at most a read or a poll, and a write; the wake
            // read takes one more. Many connections fill the queue.
            if (ring.sq_ready() + 3 > ring_entries) _ = try ring.submit();
            try driver.step(&ring, c, @intCast(i));
        }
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
        if (driver.vat.inbox_pending()) {
            driver.sleeping.store(false, .monotonic);
            _ = try ring.submit();
        } else {
            _ = try ring.submit_and_wait(1);
            driver.sleeping.store(false, .monotonic);
        }
        const n = try ring.copy_cqes(&cqes, 0);
        for (cqes[0..n]) |cqe| driver.complete(cqe);
    }
}

fn init_ring() !IoUring {
    const fast = linux.IORING_SETUP_SINGLE_ISSUER | linux.IORING_SETUP_DEFER_TASKRUN;
    return IoUring.init(ring_entries, fast) catch |err| switch (err) {
        // Kernels before 6.1 lack these flags.
        error.ArgumentsInvalid => IoUring.init(ring_entries, 0),
        else => err,
    };
}

fn user_data(op: Op, session: u16) u64 {
    return @as(u64, session) << 8 | @backingInt(op);
}

fn all_free(driver: *UringDriver) bool {
    for (driver.connections) |c| if (c.state != .free) return false;
    return true;
}

/// Applies every command waiting in the inbox, without blocking.
fn apply_commands(driver: *UringDriver) void {
    const vat = driver.vat;
    var batch: [64]Vat.Command = undefined;
    while (true) {
        const n = vat.inbox.getUncancelable(vat.io, &batch, 0) catch {
            driver.stop();
            return;
        };
        if (n == 0) return vat.drain_dropped();
        for (batch[0..n]) |command| {
            if (command == .open) {
                const c = &driver.connections[command.open];
                assert(c.state == .free);
                c.state = .open;
            }
            vat.apply(command);
        }
    }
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
    if (c.tail_slot != none) {
        if (c.state == .open) driver.move_tail(c, session) else driver.release_tail(c);
    }
    // While a call of the peer waits for an answer to end, nothing more
    // is read: the frames left in the buffer go once it has one.
    const allowed = driver.vat.read_allowed(session);
    if (c.state == .open and allowed and !c.reading and c.tail_slot == none) {
        driver.deliver_frames(c, session);
    }
    if (c.state == .open and driver.vat.read_allowed(session) and !c.reading and
        !c.read_ended and c.tail_slot == none)
    {
        try driver.queue_read(ring, c, session);
    }
    // Held back, the loop reads nothing that would show the peer hung up,
    // and that may be all that ends the wait.
    if (c.state == .open and !driver.vat.read_allowed(session) and !c.polling and
        !c.read_ended)
    {
        const hangup = linux.EPOLL.RDHUP | linux.EPOLL.HUP | linux.EPOLL.ERR;
        _ = try ring.poll_add(user_data(.poll, session), c.fd, hangup);
        c.polling = true;
    }
    if (!c.writing) {
        if (c.write_count > 0) {
            // The rest of a short write.
            try driver.submit_write(ring, c, session);
        } else {
            try driver.queue_write(ring, c, session);
        }
    }
    // The vat ended the session itself, and its last frames are out.
    if (c.state == .open and c.outbox_closed and c.write_count == 0) {
        driver.disconnect(c, session);
    }
    if (c.state == .closing and !c.reading and !c.writing and !c.polling and c.outbox_closed) {
        driver.close(c, session);
    }
}

fn queue_read(driver: *UringDriver, ring: *IoUring, c: *Connection, session: u16) !void {
    const vat = driver.vat;
    if (c.read_slot == none) {
        c.read_slot = take_slot(vat) orelse return; // Retried next turn.
        c.read_bytes = 0;
    }
    const bytes = vat.slot_bytes(c.read_slot);
    assert(c.read_bytes < bytes.len);
    const free = bytes[c.read_bytes..];
    if (driver.registered) {
        var iovec: posix.iovec = .{ .base = free.ptr, .len = free.len };
        _ = try ring.read_fixed(user_data(.read, session), c.fd, &iovec, 0, 0);
    } else {
        _ = try ring.read(user_data(.read, session), c.fd, .{ .buffer = free }, 0);
    }
    c.reading = true;
}

fn take_slot(vat: *Vat) ?u32 {
    return vat.try_take_big();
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
    c.iovec_count = 0;
    c.iovec_at = 0;
    const outbox = &vat.sessions[session].outbox;
    c.write_records = false;
    while (c.write_count < write_batch_count) {
        const entry = if (c.carry) |e| blk: {
            c.carry = null;
            break :blk e;
        } else blk: {
            if (c.outbox_closed) break;
            var buffer: [1]u32 = undefined;
            const n = outbox.getUncancelable(vat.io, &buffer, 0) catch {
                c.outbox_closed = true;
                break;
            };
            if (n == 0) break;
            break :blk buffer[0];
        };
        const at = c.write_count;
        c.write_entries[at] = entry;
        var parts_buffer: [write_iovecs_max][]const u8 = undefined;
        const parts = vat.handle_parts(session, entry, &c.records[at], &parts_buffer);
        if (c.iovec_count + parts.len > write_iovecs_max) {
            // It takes the place of an entry this batch leaves unused.
            assert(c.write_count > 0 and c.write_count < c.write_entries.len);
            c.carry = entry;
            break;
        }
        for (parts) |part| {
            c.iovecs[c.iovec_count] = .{ .base = part.ptr, .len = part.len };
            c.iovec_count += 1;
        }
        if (vat.handle_slot(entry) == null) c.write_records = true;
        c.write_count += 1;
    }
    if (c.write_count == 0) return false;
    if (c.write_failed) {
        driver.write_done(c);
        return true;
    }
    try driver.submit_write(ring, c, session);
    return false;
}

fn submit_write(driver: *UringDriver, ring: *IoUring, c: *Connection, session: u16) !void {
    assert(c.iovec_at < c.iovec_count);
    const rest = c.iovecs[c.iovec_at..c.iovec_count];
    const data = user_data(.write, session);
    if (rest.len == 1 and driver.registered and !c.write_records) {
        var iovec: posix.iovec = .{ .base = @constCast(rest[0].base), .len = rest[0].len };
        _ = try ring.write_fixed(data, c.fd, &iovec, 0, 0);
    } else {
        _ = try ring.writev(data, c.fd, rest, 0);
    }
    c.writing = true;
}

fn complete(driver: *UringDriver, cqe: linux.io_uring_cqe) void {
    const op: Op = @fromBackingInt(@intCast(@as(u8, @truncate(cqe.user_data))));
    const session: u16 = @intCast(cqe.user_data >> 8);
    switch (op) {
        .wake => driver.wake_armed = false,
        .read => driver.read_done(&driver.connections[session], session, cqe.res),
        .write => {
            const c = &driver.connections[session];
            assert(c.writing);
            c.writing = false;
            driver.written(c, cqe.res);
        },
        .poll => driver.polled(&driver.connections[session], session, cqe.res),
    }
}

/// Bytes of a write went out. Resubmits the rest next turn, by leaving the
/// batch in place, or returns the batch's slots to the vat.
fn written(driver: *UringDriver, c: *Connection, res: i32) void {
    if (res <= 0) {
        c.write_failed = true;
        return driver.write_done(c);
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
    if (c.iovec_at == c.iovec_count) driver.write_done(c);
}

fn write_done(driver: *UringDriver, c: *Connection) void {
    const vat = driver.vat;
    for (c.write_entries[0..c.write_count]) |handle| {
        if (vat.handle_slot(handle)) |slot| vat.apply(.{ .written = slot });
    }
    c.write_count = 0;
    c.iovec_count = 0;
    c.iovec_at = 0;
    if (c.write_failed) {
        // The reader sees the connection end next.
        _ = linux.shutdown(c.fd, linux.SHUT.RDWR);
    }
}

fn read_done(driver: *UringDriver, c: *Connection, session: u16, res: i32) void {
    assert(c.reading);
    c.reading = false;
    if (res <= 0) {
        c.read_ended = true;
        driver.release_read_slot(c);
        if (c.state == .open) driver.disconnect(c, session);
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
    if (res < 0 or c.state != .open or driver.vat.read_allowed(session)) return;
    c.read_ended = true;
    driver.disconnect(c, session);
}

/// Hands the vat every whole frame in the read slot.
fn deliver_frames(driver: *UringDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    while (c.state == .open and c.read_slot != none and vat.read_allowed(session)) {
        const bytes = vat.slot_bytes(c.read_slot);
        const size = (vat.frame_bytes(bytes[0..c.read_bytes]) catch {
            return driver.refuse(c, session);
        }) orelse return;
        if (size > c.read_bytes) return;
        // Part of the next frame came with this one: move it to a new slot,
        // so this one holds exactly one frame.
        const tail = c.read_bytes - size;
        const slot = c.read_slot;
        var next: u32 = none;
        if (tail > 0) {
            next = take_slot(vat) orelse {
                // Out of slots: deliver the frame now, and keep the buffer
                // until a slot frees up to move the tail to.
                vat.slot_hold(slot);
                c.tail_slot = slot;
                c.tail_start = size;
                c.tail_bytes = tail;
                c.read_slot = none;
                c.read_bytes = 0;
                return vat.apply(.{ .frame = .{ .session = session, .slot = slot } });
            };
            @memcpy(vat.slot_bytes(next)[0..tail], bytes[size..][0..tail]);
        }
        c.read_slot = next;
        c.read_bytes = tail;
        vat.apply(.{ .frame = .{ .session = session, .slot = slot } });
    }
}

/// Moves a tail left in a held slot to a fresh slot, once one is free.
fn move_tail(driver: *UringDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    assert(c.read_slot == none);
    const next = take_slot(vat) orelse return; // Retried next turn.
    const held = vat.slots[c.tail_slot].bytes;
    @memcpy(vat.slot_bytes(next)[0..c.tail_bytes], held[c.tail_start..][0..c.tail_bytes]);
    c.read_slot = next;
    c.read_bytes = c.tail_bytes;
    driver.release_tail(c);
    driver.deliver_frames(c, session);
}

fn release_tail(driver: *UringDriver, c: *Connection) void {
    if (c.tail_slot == none) return;
    driver.vat.apply(.{ .written = c.tail_slot });
    c.tail_slot = none;
    c.tail_bytes = 0;
}

/// The peer sent a frame this vat will not read: ends the connection.
fn refuse(driver: *UringDriver, c: *Connection, session: u16) void {
    driver.release_read_slot(c);
    c.read_ended = true;
    driver.disconnect(c, session);
}

fn release_read_slot(driver: *UringDriver, c: *Connection) void {
    if (c.read_slot == none) return;
    driver.vat.slots_free.put(driver.vat.io, c.read_slot);
    c.read_slot = none;
    c.read_bytes = 0;
}

/// Every operation on the connection finished: closes it and frees the
/// session.
fn close(driver: *UringDriver, c: *Connection, session: u16) void {
    assert(c.state == .closing);
    assert(c.write_count == 0 and c.carry == null);
    driver.release_read_slot(c);
    driver.release_tail(c);
    _ = linux.close(c.fd);
    c.* = .{};
    driver.vat.apply(.{ .closed = session });
}
