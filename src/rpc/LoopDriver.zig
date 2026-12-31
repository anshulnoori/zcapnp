//! Runs a vat inside the caller's event loop, with no I/O of its own: the
//! loop owns each socket and its completions, feeds the driver the
//! plaintext it received, and sends the bytes the driver drains. TLS, the
//! HTTP head and deadlines stay the loop's. Everything is allocated by
//! `init`; nothing after it.
//!
//! One loop thread calls every function, and the vat runs on it: server
//! methods run inside `feed` and `turn`. Other threads may still post to
//! the vat, as they do with any driver, such as a task ending a deferred
//! call: the post calls `Options.wake`, which should wake the loop to call
//! `turn`.
//!
//! Each turn of the loop:
//!
//! 1. Feed each socket's received bytes to `feed`, keeping what it did not
//!    take at the front of the receive buffer.
//! 2. Call `turn`, then visit each session `pop_ready` names: feed it the
//!    bytes kept, send what `drain` gives, and `release` it once
//!    `finished`.
//! 3. Wait for I/O only when `turn` returned false.
//!
//! Frames are decoded as the io_uring driver decodes a layered connection's
//! (see UringDriver.zig), and each byte the loop feeds is copied once, into
//! the vat's message slots. Each frame sent is copied once, from its slot
//! into the session's out buffer, so a slot comes back as soon as its frame
//! is copied, and a peer that does not read holds only its out buffer.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");
const websocket = @import("websocket.zig");

const LoopDriver = @This();

const none: u32 = std.math.maxInt(u32);

/// The least a loop's receive buffer must hold: a WebSocket frame header
/// and a control frame's payload, which `feed` takes only whole.
pub const feed_bytes_min = websocket.header_bytes_max + websocket.control_bytes_max;

/// The least `Options.out_bytes`: a pong and a WebSocket frame header.
pub const out_bytes_min = 2 + websocket.control_bytes_max + 10;

pub const Options = struct {
    /// Bytes each session's out buffer holds: what one `drain` gives at
    /// most. A larger frame goes out over several.
    out_bytes: u32 = 64 * 1024,
    /// Called from any thread that posts to the vat. It must wake the
    /// loop, which then calls `turn`.
    wake: ?struct { ctx: *anyopaque, function: *const fn (ctx: *anyopaque) void } = null,
};

pub const OpenOptions = struct {
    /// Given back by `context`, for the loop to know the connection, for
    /// example in `Options.on_session` by `SessionEvent.session`.
    context: ?*anyopaque = null,
    /// Each message travels as one binary WebSocket message, as this end's
    /// server. The loop answered the upgrade itself (`websocket.accept_key`),
    /// and feeds only the bytes after the request head.
    websocket: bool = false,
};

vat: *Vat,
gpa: std.mem.Allocator,
connections: []Connection,
/// Each connection's `write_batch_max` record frames, by session.
records: []Vat.RecordBuffer,
/// Each connection's out buffer, by session.
out_buffer: []u8,
out_bytes: u32,
/// Sessions to visit now, each once (`Connection.ready`).
ready: []u16,
ready_count: u32 = 0,
/// Sessions whose frames wait for the next turn's budget, each once
/// (`Connection.later`).
later: []u16,
later_count: u32 = 0,
/// Sessions that found no free slot, each once (`Connection.listed_starved`),
/// visited again once the vat freed one.
starved: []u16,
starved_count: u32 = 0,
slots_freed_seen: u32 = 0,
slot_given: bool = false,
/// Counts `turn`s: a session's budget is for one.
turns: u64 = 1,
stopping: bool = false,
wake_hook: @FieldType(Options, "wake"),

const Connection = struct {
    state: enum { free, open, closing } = .free,
    context: ?*anyopaque = null,
    websocket: bool = false,
    /// The slot a message is put together in, and how many bytes it holds.
    read_slot: u32 = none,
    read_bytes: u32 = 0,
    /// Frames the vat may still take this turn, as the other drivers allow:
    /// the replies to them need slots, which come back only once written.
    budget: u32 = 0,
    budget_turn: u64 = 0,
    held_back: bool = false,
    starved: bool = false,
    /// The peer sent nothing more the vat reads, or a frame it refused.
    read_ended: bool = false,
    hung_up: bool = false,
    ready: bool = false,
    later: bool = false,
    listed_starved: bool = false,
    /// Where a WebSocket message being read is: at a frame's header, in
    /// its payload, or whole.
    ws: enum { header, payload, whole } = .header,
    ws_started: bool = false,
    ws_fin: bool = false,
    ws_mask: ?[4]u8 = null,
    ws_left: u64 = 0,
    ws_offset: u64 = 0,
    /// The latest ping's payload, which the next drain answers.
    pong: [websocket.control_bytes_max]u8 = undefined,
    pong_len: ?u8 = null,
    /// The batch being copied out: its outbox entries, their frames, and
    /// each frame's WebSocket header.
    entries: [Vat.write_batch_max]u32 = undefined,
    frames: [Vat.write_batch_max][]const u8 = undefined,
    headers: [Vat.write_batch_max][10]u8 = undefined,
    header_lens: [Vat.write_batch_max]u8 = undefined,
    count: u32 = 0,
    /// The entry being copied, and how many of its bytes are.
    at: u32 = 0,
    at_bytes: u64 = 0,
    outbox_closed: bool = false,
    /// The WebSocket close is in the out buffer: nothing follows it.
    ended: bool = false,
    /// Bytes of the out buffer filled, and sent of those.
    out_len: u32 = 0,
    out_sent: u32 = 0,
};

/// Prepares the driver for `vat`, which must not run on another driver,
/// and allocates all it will use.
pub fn init(driver: *LoopDriver, vat: *Vat, gpa: std.mem.Allocator, options: Options) !void {
    assert(options.out_bytes >= out_bytes_min);
    const n: usize = vat.options.sessions_max;
    const connections = try gpa.alloc(Connection, n);
    errdefer gpa.free(connections);
    @memset(connections, .{});
    const records = try gpa.alloc(Vat.RecordBuffer, n * Vat.write_batch_max);
    errdefer gpa.free(records);
    const out_buffer = try gpa.alloc(u8, n * options.out_bytes);
    errdefer gpa.free(out_buffer);
    const lists = try gpa.alloc(u16, 3 * n);
    driver.* = .{
        .vat = vat,
        .gpa = gpa,
        .connections = connections,
        .records = records,
        .out_buffer = out_buffer,
        .out_bytes = options.out_bytes,
        .ready = lists[0..n],
        .later = lists[n .. 2 * n],
        .starved = lists[2 * n ..],
        .wake_hook = options.wake,
    };
    vat.wake = .{ .ctx = driver, .function = wake };
    vat.touch_enabled = true;
    // The loop shares its core with nothing that would end a spin sooner.
    vat.spinners_max = 0;
}

/// Every session must be released.
pub fn deinit(driver: *LoopDriver) void {
    for (driver.connections) |c| assert(c.state == .free);
    driver.vat.wake = null;
    driver.vat.touch_enabled = false;
    driver.gpa.free(driver.connections);
    driver.gpa.free(driver.records);
    driver.gpa.free(driver.out_buffer);
    driver.gpa.free(driver.ready.ptr[0 .. 3 * driver.ready.len]);
    driver.* = undefined;
}

fn wake(ctx: *anyopaque) void {
    const driver: *LoopDriver = @ptrCast(@alignCast(ctx));
    if (driver.wake_hook) |hook| hook.function(hook.ctx);
}

/// A session for a connection the loop accepted. Fails `Overloaded` while
/// `sessions_max` are open, and `Disconnected` once the vat shut down.
pub fn open(driver: *LoopDriver, options: OpenOptions) rpc.Error!u16 {
    const vat = driver.vat;
    if (driver.stopping) return error.Disconnected;
    const session = try vat.session_try_take(vat.io);
    const c = &driver.connections[session];
    assert(c.state == .free);
    c.* = .{
        .state = .open,
        .context = options.context,
        .websocket = options.websocket,
        .ready = c.ready,
        .later = c.later,
        .listed_starved = c.listed_starved,
    };
    vat.apply(.{ .open = session });
    driver.mark(session);
    return session;
}

/// What `open` was given as `context`.
pub fn context(driver: *const LoopDriver, session: u16) ?*anyopaque {
    return driver.connections[session].context;
}

/// Takes what it can of `bytes`, the plaintext the peer sent next, and
/// returns how much. Keep the rest, before what is received later, and
/// feed it again once `pop_ready` names the session: the vat takes no more
/// while the peer's calls wait on it, or no slot is free. A WebSocket
/// frame header or control frame is taken only whole: offer all you kept,
/// up to `feed_bytes_min`. After the end, it takes everything, and drops
/// it.
pub fn feed(driver: *LoopDriver, session: u16, bytes: []const u8) usize {
    const vat = driver.vat;
    const c = &driver.connections[session];
    assert(c.state != .free);
    if (c.state != .open or c.read_ended) return bytes.len;
    if (c.budget_turn != driver.turns) {
        c.budget_turn = driver.turns;
        c.budget = Vat.read_ahead_max(vat.options);
    }
    c.held_back = false;
    c.starved = false;
    var used: usize = 0;
    while (c.state == .open and !c.read_ended and vat.read_allowed(session)) {
        const step = if (c.websocket)
            driver.take_ws(c, session, bytes[used..])
        else
            driver.take_frame(c, session, bytes[used..]);
        // As the other drivers: a message too large or a text message is
        // refused, and a stream that breaks otherwise ends as if the peer
        // hung up.
        const n = step catch |err| switch (err) {
            error.Refused => {
                driver.refuse(c, .{ .refused = session });
                return bytes.len;
            },
            error.Text => {
                driver.refuse(c, .{ .refused_text = session });
                return bytes.len;
            },
            else => {
                driver.ended(c, session);
                return bytes.len;
            },
        } orelse break;
        used += n;
    }
    if (c.held_back) driver.mark_later(session);
    if (c.starved) driver.list_starved(session);
    // The vat touches the session for its replies; a pong is the driver's.
    if (c.pong_len != null) driver.mark(session);
    return used;
}

/// The peer's stream ended. Feed what you kept first: called while the vat
/// takes nothing, the vat is told the peer hung up, which ends the session
/// if its calls wait on the peer; call it again once the rest is fed.
pub fn end_input(driver: *LoopDriver, session: u16) void {
    const vat = driver.vat;
    const c = &driver.connections[session];
    assert(c.state != .free);
    if (c.state != .open or c.read_ended) return;
    if (vat.read_allowed(session)) return driver.ended(c, session);
    if (c.hung_up) return;
    c.hung_up = true;
    vat.apply(.{ .hung_up = session });
    driver.mark(session);
}

/// The bytes to send to the peer now, or none. They stay valid, and are
/// given again, until `sent` says they went.
pub fn drain(driver: *LoopDriver, session: u16) []const u8 {
    const c = &driver.connections[session];
    assert(c.state != .free);
    const out = driver.out_of(session);
    if (c.out_sent < c.out_len) return out[c.out_sent..c.out_len];
    c.out_len = 0;
    c.out_sent = 0;
    if (c.state == .open) driver.fill(c, session, out);
    return out[0..c.out_len];
}

/// `n` bytes of what `drain` gave went to the peer.
pub fn sent(driver: *LoopDriver, session: u16, n: usize) void {
    const c = &driver.connections[session];
    assert(c.out_sent + n <= c.out_len);
    c.out_sent += @intCast(n);
    if (c.out_sent == c.out_len) driver.mark(session);
}

/// Whether the vat ended the session and everything for the peer is
/// drained: close the socket, then `release` the session.
pub fn finished(driver: *const LoopDriver, session: u16) bool {
    const c = &driver.connections[session];
    return switch (c.state) {
        .free => false,
        .closing => true,
        .open => c.outbox_closed and c.count == 0 and c.out_sent == c.out_len and
            (!c.websocket or c.ended),
    };
}

/// Ends the session from the loop's side: its deadline passed, its socket
/// failed, or its peer is no longer wanted. The vat fails what depended on
/// it. `release` it next, once no send of what `drain` gave is in flight.
pub fn close(driver: *LoopDriver, session: u16) void {
    const c = &driver.connections[session];
    assert(c.state != .free);
    if (c.state == .closing) return;
    c.state = .closing;
    driver.vat.apply(.{ .disconnected = session });
    driver.discard(c, session);
}

/// Frees a session that is `finished` or `close`d, for a later `open`.
pub fn release(driver: *LoopDriver, session: u16) void {
    const c = &driver.connections[session];
    assert(driver.finished(session));
    driver.close(session);
    driver.release_read_slot(c);
    c.* = .{ .ready = c.ready, .later = c.later, .listed_starved = c.listed_starved };
    driver.vat.apply(.{ .closed = session });
}

/// Applies what other threads posted, deferred calls' ends among them,
/// without blocking. Returns whether work is left: then do not wait for
/// I/O before the next turn.
pub fn turn(driver: *LoopDriver) bool {
    const vat = driver.vat;
    driver.turns += 1;
    for (driver.later[0..driver.later_count]) |session| {
        driver.connections[session].later = false;
        driver.mark(session);
    }
    driver.later_count = 0;
    driver.apply_commands();
    driver.mark_touched_and_starved();
    // Slots and results this turn freed reach the tasks waiting for them.
    vat.slots_spill();
    vat.flush_wakes();
    return driver.later_count > 0 or vat.later_count > 0 or vat.inbox_pending();
}

/// A session to visit: feed it what you kept, drain it, and release it
/// once `finished`. Null when none is left this turn.
pub fn pop_ready(driver: *LoopDriver) ?u16 {
    driver.mark_touched_and_starved();
    if (driver.ready_count == 0) return null;
    driver.ready_count -= 1;
    const session = driver.ready[driver.ready_count];
    driver.connections[session].ready = false;
    // A whole message held back, by the budget or while the vat read
    // nothing, may have no bytes left for the loop to feed: it goes now.
    if (driver.connections[session].state == .open) _ = driver.feed(session, &.{});
    return session;
}

/// Whether a session is `ready` to visit, or waits for the next turn.
fn mark(driver: *LoopDriver, session: u16) void {
    const c = &driver.connections[session];
    if (c.ready) return;
    c.ready = true;
    driver.ready[driver.ready_count] = session;
    driver.ready_count += 1;
}

fn mark_later(driver: *LoopDriver, session: u16) void {
    const c = &driver.connections[session];
    if (c.later) return;
    c.later = true;
    driver.later[driver.later_count] = session;
    driver.later_count += 1;
}

fn list_starved(driver: *LoopDriver, session: u16) void {
    const c = &driver.connections[session];
    if (c.listed_starved) return;
    c.listed_starved = true;
    driver.starved[driver.starved_count] = session;
    driver.starved_count += 1;
}

/// Marks the sessions the vat touched, and the starved ones once a slot
/// may be free.
fn mark_touched_and_starved(driver: *LoopDriver) void {
    const vat = driver.vat;
    while (vat.touched_pop()) |session| {
        if (driver.connections[session].state != .free) driver.mark(session);
    }
    if (driver.starved_count == 0) return;
    if (vat.slots_freed == driver.slots_freed_seen and !driver.slot_given) return;
    driver.slots_freed_seen = vat.slots_freed;
    driver.slot_given = false;
    for (driver.starved[0..driver.starved_count]) |session| {
        const c = &driver.connections[session];
        c.listed_starved = false;
        if (c.state != .free) driver.mark(session);
    }
    driver.starved_count = 0;
}

/// Applies every command waiting in the inbox, without blocking.
fn apply_commands(driver: *LoopDriver) void {
    const vat = driver.vat;
    var batch: [64]Vat.Command = undefined;
    while (true) {
        const n = vat.inbox.getUncancelable(vat.io, &batch, 0) catch {
            // After the close, nothing posts to `later`: one pass drains it.
            vat.apply_later();
            assert(vat.later_count == 0);
            return driver.stop();
        };
        if (n == 0) {
            vat.apply_later();
            return vat.drain_dropped();
        }
        for (batch[0..n]) |command| {
            // Only `open` opens a session on this driver.
            assert(command != .open);
            vat.apply(command);
        }
    }
}

/// The vat shut down: ends every session.
fn stop(driver: *LoopDriver) void {
    if (driver.stopping) return;
    driver.stopping = true;
    for (driver.connections, 0..) |*c, i| {
        if (c.state == .open) {
            driver.close(@intCast(i));
            driver.mark(@intCast(i));
        }
    }
}

fn out_of(driver: *LoopDriver, session: u16) []u8 {
    return driver.out_buffer[@as(usize, session) * driver.out_bytes ..][0..driver.out_bytes];
}

fn records_of(driver: *LoopDriver, session: u16) []Vat.RecordBuffer {
    return driver.records[@as(usize, session) * Vat.write_batch_max ..][0..Vat.write_batch_max];
}

/// Fills the out buffer: a pong first, then the frames waiting in the
/// outbox, and the WebSocket close once it closed.
fn fill(driver: *LoopDriver, c: *Connection, session: u16, out: []u8) void {
    while (true) {
        if (c.at == c.count) {
            if (c.count > 0) driver.batch_done(c, session);
            if (c.websocket and !c.ended) if (c.pong_len) |n| {
                if (out.len - c.out_len < 2 + @as(usize, n)) return;
                c.out_len += control_frame(out[c.out_len..], .pong, c.pong[0..n]);
                c.pong_len = null;
            };
            driver.gather(c, session);
            if (c.count == 0) {
                if (c.outbox_closed and c.websocket and !c.ended) {
                    if (out.len - c.out_len < 2) return;
                    c.out_len += control_frame(out[c.out_len..], .close, &.{});
                    c.ended = true;
                }
                return;
            }
        }
        // The entry being copied: its header, then its frame.
        const header = c.headers[c.at][0..c.header_lens[c.at]];
        const frame = c.frames[c.at];
        while (c.at_bytes < header.len + frame.len) {
            const room = out.len - c.out_len;
            if (room == 0) return;
            const from: []const u8 = if (c.at_bytes < header.len)
                header[@intCast(c.at_bytes)..]
            else
                frame[@intCast(c.at_bytes - header.len)..];
            const n = @min(room, from.len);
            @memcpy(out[c.out_len..][0..n], from[0..n]);
            c.out_len += @intCast(n);
            c.at_bytes += n;
        }
        c.at += 1;
        c.at_bytes = 0;
    }
}

/// Takes the next batch of frames from the outbox.
fn gather(driver: *LoopDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    assert(c.count == 0);
    c.at = 0;
    c.at_bytes = 0;
    const outbox = &vat.sessions[session].outbox;
    const records = driver.records_of(session);
    while (c.count < Vat.write_batch_max and !c.outbox_closed) {
        var buffer: [1]u32 = undefined;
        const n = outbox.getUncancelable(vat.io, &buffer, 0) catch {
            c.outbox_closed = true;
            break;
        };
        if (n == 0) break;
        const at = c.count;
        c.entries[at] = buffer[0];
        c.frames[at] = vat.handle_frame(session, buffer[0], &records[at]);
        c.header_lens[at] = if (c.websocket) frame_header(&c.headers[at], c.frames[at].len) else 0;
        c.count += 1;
    }
}

/// Every frame of the batch is copied out: their slots go back to the vat.
fn batch_done(driver: *LoopDriver, c: *Connection, session: u16) void {
    const vat = driver.vat;
    const entries = c.entries[0..c.count];
    for (entries) |handle| {
        if (vat.handle_slot(handle)) |slot| vat.apply(.{ .written = slot });
    }
    const returns = vat.records_written(session, entries);
    if (returns > 0) vat.apply(.{ .returns_written = .{ .session = session, .count = returns } });
    c.count = 0;
    c.at = 0;
    c.at_bytes = 0;
}

/// Gives the vat back every frame the session will never send.
fn discard(driver: *LoopDriver, c: *Connection, session: u16) void {
    if (c.count > 0) driver.batch_done(c, session);
    while (true) {
        driver.gather(c, session);
        if (c.count == 0) break;
        driver.batch_done(c, session);
    }
    assert(c.outbox_closed);
}

/// A server's binary frame header for a payload of `len`. Returns its size.
fn frame_header(header: *[10]u8, len: usize) u8 {
    header[0] = 0x80 | @as(u8, @backingInt(websocket.Opcode.binary));
    if (len < 126) {
        header[1] = @intCast(len);
        return 2;
    }
    if (len <= std.math.maxInt(u16)) {
        header[1] = 126;
        std.mem.writeInt(u16, header[2..4], @intCast(len), .big);
        return 4;
    }
    header[1] = 127;
    std.mem.writeInt(u64, header[2..10], len, .big);
    return 10;
}

fn control_frame(out: []u8, opcode: websocket.Opcode, payload: []const u8) u32 {
    assert(payload.len <= websocket.control_bytes_max);
    out[0] = 0x80 | @as(u8, @backingInt(opcode));
    out[1] = @intCast(payload.len);
    @memcpy(out[2..][0..payload.len], payload);
    return @intCast(2 + payload.len);
}

/// The peer sent a frame this vat will not read: ends the session.
fn refuse(driver: *LoopDriver, c: *Connection, command: Vat.Command) void {
    driver.release_read_slot(c);
    c.read_ended = true;
    // The vat aborts now; the outbox, the `Abort` last, goes out first.
    driver.vat.apply(command);
}

/// The peer ended its stream, or broke it.
fn ended(driver: *LoopDriver, c: *Connection, session: u16) void {
    assert(c.state == .open);
    c.read_ended = true;
    driver.release_read_slot(c);
    driver.vat.apply(.{ .read_ended = session });
    driver.mark(session);
}

fn release_read_slot(driver: *LoopDriver, c: *Connection) void {
    if (c.read_slot == none) return;
    driver.vat.slot_give(driver.vat.io, c.read_slot);
    driver.slot_given = true;
    c.read_slot = none;
    c.read_bytes = 0;
}

/// A slot for the message being put together, or null when none is free,
/// to retry once one is.
fn message_slot(driver: *LoopDriver, c: *Connection, session: u16) ?[]u8 {
    if (c.read_slot == none) {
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
fn deliver_message(driver: *LoopDriver, c: *Connection, session: u16) bool {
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

/// Copies what it can of one framed message from `bytes` to `read_slot`.
/// Returns how many bytes it took, or null when it can go no further now.
fn take_frame(driver: *LoopDriver, c: *Connection, session: u16, bytes: []const u8) !?usize {
    const vat = driver.vat;
    const slot = driver.message_slot(c, session) orelse return null;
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

/// Takes what it can of the WebSocket frames in `bytes`, putting a
/// message's payload together in `read_slot`. Returns how many bytes it
/// took, or null when it can go no further now.
fn take_ws(driver: *LoopDriver, c: *Connection, session: u16, bytes: []const u8) !?usize {
    switch (c.ws) {
        .header => {
            var r: Io.Reader = .fixed(bytes);
            const header = websocket.read_header(&r, .server) catch |err| switch (err) {
                error.EndOfStream => return null,
                else => return err,
            };
            const head = r.seek;
            switch (header.opcode) {
                .ping, .pong => {
                    const len: usize = @intCast(header.len);
                    if (bytes.len < head + len) return null;
                    if (header.opcode == .ping) {
                        const payload = c.pong[0..len];
                        @memcpy(payload, bytes[head..][0..len]);
                        if (header.mask) |m| websocket.apply_mask(payload, m, 0);
                        c.pong_len = @intCast(len);
                    }
                    return head + len;
                },
                .close => return error.EndOfStream,
                .binary => if (c.ws_started) return error.ProtocolError,
                .continuation => if (!c.ws_started) return error.ProtocolError,
                .text => return error.Text,
                _ => unreachable,
            }
            c.ws_started = true;
            c.ws_fin = header.fin;
            c.ws_mask = header.mask;
            c.ws_left = header.len;
            c.ws_offset = 0;
            c.ws = .payload;
            return head;
        },
        .payload => {
            const slot = driver.message_slot(c, session) orelse return null;
            if (c.ws_left > slot.len - c.read_bytes) return error.Refused;
            const n: usize = @intCast(@min(c.ws_left, bytes.len));
            if (n == 0 and c.ws_left > 0) return null;
            const part = slot[c.read_bytes..][0..n];
            @memcpy(part, bytes[0..n]);
            if (c.ws_mask) |m| websocket.apply_mask(part, m, c.ws_offset);
            c.read_bytes += @intCast(n);
            c.ws_offset += n;
            c.ws_left -= n;
            if (c.ws_left == 0) c.ws = if (c.ws_fin) .whole else .header;
            return n;
        },
        .whole => {
            const slot = driver.message_slot(c, session) orelse return null;
            // Bytes past the frame are ignored, as by C++'s
            // `FlatArrayMessageReader`.
            const size = (try driver.vat.frame_bytes(slot[0..c.read_bytes])) orelse
                return error.Refused;
            if (size > c.read_bytes) return error.Refused;
            if (!driver.deliver_message(c, session)) return null;
            c.ws = .header;
            c.ws_started = false;
            return 0;
        },
    }
}
