//! Runs a vat on any `std.Io`: the actor in one task, and for each
//! connection a reader task and a writer task. It needs `io.concurrent`,
//! because reading frames and handling calls must overlap. A server
//! method is known by a thread-local flag, so the `std.Io` must run each
//! task on its own thread while a method runs, as `std.Io.Threaded` does.
//! A connection may run over TLS, as its client, and over WebSocket: see
//! `Transport`. Each connection's task keeps its `Link`, about 130 KiB, on
//! its stack.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const Io = std.Io;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");
const websocket = @import("websocket.zig");
const transport_ = @import("transport.zig");
const Link = transport_.Link;

/// What a connection runs over: see `attach_over`.
pub const Transport = transport_.Transport;

/// Bytes a reader buffers. While a call of the peer waits for an answer to
/// end, the reader watches for the peer going only until what the peer sent
/// after that call fills them: past that, only a failed write or `shutdown`
/// ends a stall.
pub const read_buffer_bytes = 16 * 1024;

/// The actor: applies commands until the inbox closes or the task is
/// canceled. Run it in its own task, on the vat's `io`.
pub fn run(vat: *Vat) Io.Cancelable!void {
    const io = vat.io;
    // Methods and release hooks run on the actor and must not wait: a
    // cancelation of the actor they met would be spent there. Only the
    // inbox wait takes it.
    const outer = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(outer);
    var batch: [64]Vat.Command = undefined;
    // An event loop: it ends only through cancelation or `shutdown`.
    while (true) {
        // While methods' posts wait in `later`, the inbox gets a turn
        // without waiting.
        const min: usize = @intFromBool(vat.later_count == 0);
        const got = got: {
            _ = io.swapCancelProtection(outer);
            defer _ = io.swapCancelProtection(.blocked);
            break :got vat.inbox.get(io, &batch, min);
        };
        const n = got catch |err| switch (err) {
            // After the close, nothing posts to `later`: one pass drains it.
            error.Closed => {
                vat.close_ended_sessions();
                vat.apply_later();
                assert(vat.later_count == 0);
                // The drain can complete promises: wake their waiters.
                vat.flush_wakes();
                return;
            },
            error.Canceled => return error.Canceled,
        };
        for (batch[0..n]) |command| vat.apply(command);
        vat.apply_later();
        vat.drain_dropped();
        vat.slots_spill();
        vat.flush_wakes();
    }
}

/// Stops the actor once it has applied the commands already posted, fails
/// what depended on each connection, and ends every connection's writer.
pub fn shutdown(vat: *Vat, io: Io) void {
    // The actor closes the outboxes too, so every writer ends.
    vat.post_uncancelable(io, .shutdown);
}

/// Serves the peer on `stream` until the connection ends, in a task of
/// `group`. Returns the session, for `Vat.bootstrap`. The stream is closed
/// when the connection ends; after an error it is the caller's. Waits
/// for a free session while `sessions_max` are open.
pub fn attach(vat: *Vat, io: Io, group: *Io.Group, stream: Io.net.Stream) rpc.Error!u16 {
    return attach_over(vat, io, group, stream, .{});
}

/// `attach`, over the layers of `transport`, whose handshakes run first,
/// in the calling task, before it returns: what `transport` points to
/// need stay valid only until then. A failed handshake returns
/// `error.Disconnected`, or `error.Canceled` if the task was canceled,
/// and the stream stays the caller's. A server should call it from a task
/// of its own for each connection it accepts:
/// called from its accept loop, a slow or hostile client's handshake
/// would hold back every accept after it.
pub fn attach_over(
    vat: *Vat,
    io: Io,
    group: *Io.Group,
    stream: Io.net.Stream,
    transport: Transport,
) rpc.Error!u16 {
    return attach_session(vat, io, group, stream, transport, try vat.session_take(io));
}

/// As `attach_over`, but fails `Overloaded` at once while `sessions_max`
/// are open, so idle peers cannot hold up an accept loop.
pub fn attach_or_refuse(
    vat: *Vat,
    io: Io,
    group: *Io.Group,
    stream: Io.net.Stream,
    transport: Transport,
) rpc.Error!u16 {
    return attach_session(vat, io, group, stream, transport, try vat.session_try_take(io));
}

fn attach_session(
    vat: *Vat,
    io: Io,
    group: *Io.Group,
    stream: Io.net.Stream,
    transport: Transport,
    session: u16,
) rpc.Error!u16 {
    rpc.no_delay(stream);
    vat.stream_keep(session, stream);
    // Fails at once once the vat is closed.
    vat.post(io, .{ .open = .{ .session = session, .context = transport.context } }) catch |err| {
        vat.stream_forget(session);
        vat.session_free.putOneUncancelable(io, session) catch {};
        return err;
    };
    var handoff: Handoff = .{};
    group.concurrent(io, connection, .{ vat, io, session, stream, &handoff }) catch {
        end_unattached(vat, io, session);
        return error.Overloaded;
    };
    // The connection's task holds the link, which its streams point into,
    // for as long as it runs; the handshakes run here, on it.
    handoff.ready.waitUncancelable(io);
    const opening = handoff.opening;
    const opened = opening.link.open(io, stream, transport);
    const canceled = if (opened) |_| false else |err| opening.link.canceled(err);
    // The reader and the writer run in tasks of their own.
    if (opened) |_| opening.link.share_tls() else |_| {}
    opening.ok = if (opened) |_| true else |_| false;
    // From here on, the connection's task may be gone.
    opening.done.set(io);
    opened catch {
        end_unattached(vat, io, session);
        return if (canceled) error.Canceled else error.Disconnected;
    };
    return session;
}

/// Hands the connection's link to the attaching task.
const Handoff = struct {
    ready: Io.Event = .unset,
    opening: *Opening = undefined,
};

/// A connection's link while the attaching task runs its handshakes.
const Opening = struct {
    link: Link,
    ok: bool = false,
    done: Io.Event = .unset,
};

/// Ends a session whose connection never served it. The stream goes back
/// to the caller: `shutdown` must not hang it up. This waits for the actor
/// to close the outbox.
fn end_unattached(vat: *Vat, io: Io, session: u16) void {
    vat.post_uncancelable(io, .{ .disconnected = session });
    vat.stream_forget(session);
    drain(vat, io, session);
    vat.post_uncancelable(io, .{ .closed = session });
}

fn connection(
    vat: *Vat,
    io: Io,
    session: u16,
    stream: Io.net.Stream,
    handoff: *Handoff,
) void {
    var opening: Opening = .{ .link = undefined };
    handoff.opening = &opening;
    handoff.ready.set(io);
    // The attaching task uses the link until it is done: canceled, this
    // ends its handshake by ending the stream.
    opening.done.wait(io) catch {
        stream.shutdown(io, .both) catch {};
        opening.done.waitUncancelable(io);
    };
    if (!opening.ok) return;
    const link = &opening.link;
    const args = .{ vat, io, session, link };
    var writer = io.concurrent(write_loop, args) catch {
        vat.post_uncancelable(io, .{ .disconnected = session });
        drain(vat, io, session);
        vat.stream_forget(session);
        stream.close(io);
        vat.post_uncancelable(io, .{ .closed = session });
        return;
    };
    // Canceled: a writer blocked on a peer that does not read would never
    // end, so the connection ends here.
    read_loop(vat, io, session, link) catch stream.shutdown(io, .both) catch {};
    // The actor closes the outbox once it handled what was read, and the
    // writer stops after draining it.
    vat.post_uncancelable(io, .{ .read_ended = session });
    writer.await(io);
    vat.stream_forget(session);
    stream.close(io);
    if (builtin.is_test) if (test_before_closed) |hook| hook(io);
    vat.post_uncancelable(io, .{ .closed = session });
}

/// Tests only: runs in a connection's task right before it posts the
/// session's `.closed`, so a test can order that post after the shutdown.
pub var test_before_closed: if (builtin.is_test) ?*const fn (Io) void else void =
    if (builtin.is_test) null else {};

fn read_loop(vat: *Vat, io: Io, session: u16, link: *Link) Io.Cancelable!void {
    while (true) {
        // Held back while a call of the peer waits for an answer to end,
        // and while far ahead of the actor.
        const go = try vat.read_wait(io, session, false);
        if (!go and !try read_held(vat, io, session, link)) return;
        // A slot only once the peer sends: an idle reader holds none that
        // other sessions could answer with.
        link.in.fill(1) catch |err| {
            vat.read_unpost(session);
            if (link.canceled(err)) return error.Canceled;
            return;
        };
        const slot = read_slot(vat, io, session, link) catch |err| {
            vat.read_unpost(session);
            return err;
        } orelse {
            vat.read_unpost(session);
            return;
        };
        read_frame(vat, io, link, slot) catch |err| {
            vat.read_unpost(session);
            vat.slot_give(io, slot);
            if (link.canceled(err)) return error.Canceled;
            if (err == error.Refused) vat.post_uncancelable(io, .{ .refused = session });
            if (err == error.Text) vat.post_uncancelable(io, .{ .refused_text = session });
            return;
        };
        vat.post(io, .{ .frame = .{ .session = session, .slot = slot } }) catch |err| {
            vat.read_unpost(session);
            vat.slot_give(io, slot);
            if (err == error.Canceled) return error.Canceled;
            return;
        };
    }
}

/// Waits while a call of the peer waits for an answer to end, and watches
/// the connection meanwhile: a peer that hangs up may end the session,
/// which may be all that ends the wait (see `Vat.hung_up`). Returns
/// whether to read on, with the frame counted as by `Vat.read_wait`.
fn read_held(vat: *Vat, io: Io, session: u16, link: *Link) Io.Cancelable!bool {
    var watch = io.concurrent(watch_end, .{ vat, io, session, link, false }) catch {
        // No task to watch with: the session ends only with this side.
        return vat.read_wait(io, session, true);
    };
    const go = vat.read_wait(io, session, true) catch |err| {
        _ = watch.cancel(io);
        return err;
    };
    _ = watch.cancel(io);
    // The canceled watch left its cause behind, which no later read
    // clears: a later failure, such as TLS's, would seem a cancelation.
    link.net_in.err = null;
    return go;
}

/// Takes a slot to read the next frame into. While it waits for one, it
/// watches the connection as `read_held` does: a peer that hangs up then
/// ends the session, and null comes back (see `Vat.slot_wait_end`).
fn read_slot(vat: *Vat, io: Io, session: u16, link: *Link) Io.Cancelable!?u32 {
    if (vat.read_slot_poll(session)) |slot| return slot;
    var watch = io.concurrent(watch_end, .{ vat, io, session, link, true }) catch {
        return vat.read_slot_take(io, session);
    };
    defer {
        _ = watch.cancel(io);
        // As in `read_held`.
        link.net_in.err = null;
    }
    return vat.read_slot_take(io, session);
}

/// Reads ahead into the reader's buffer until it is full, the read is
/// canceled, or the connection ends, which it reports to the vat: see
/// `Vat.hung_up`, or `Vat.slot_wait_end` while it waits for a slot. The
/// reader reads what it buffered once the vat lets it go on. A WebSocket
/// close it buffers is not looked for: the peer's end shows once it hangs
/// up, as RFC 6455 has it do after the close, where C++, whose RPC stops
/// receiving at its flow limit, sees neither.
fn watch_end(vat: *Vat, io: Io, session: u16, link: *Link, starved: bool) void {
    const r = link.in;
    while (!link.in_full()) {
        r.fillMore() catch |err| {
            if (link.canceled(err)) return;
            if (starved) return vat.slot_wait_end(io, session);
            return vat.post_uncancelable(io, .{ .hung_up = session });
        };
    }
    // Full: see `read_buffer_bytes`.
}

/// Reads one framed message into a slot's buffer.
fn read_frame(vat: *Vat, io: Io, link: *Link, slot: u32) !void {
    if (link.websocket) |role| return read_message(vat, io, link, role, slot);
    const r = link.in;
    const bytes = vat.slot_bytes(slot);
    try r.readSliceAll(bytes[0..8]);
    // `frame_bytes` refuses a segment count over the limit before this
    // reads its table, so the table fits the slot.
    var have: usize = 8;
    const size = (try vat.frame_bytes(bytes[0..have])) orelse blk: {
        const count = std.mem.readInt(u32, bytes[0..4], .little) + 1;
        have = std.mem.alignForward(usize, 4 + 4 * @as(usize, count), 8);
        try r.readSliceAll(bytes[8..have]);
        break :blk (try vat.frame_bytes(bytes[0..have])).?;
    };
    assert(size >= have);
    try r.readSliceAll(bytes[have..size]);
}

/// Reads one WebSocket message, which holds one framed message, into a
/// slot's buffer, answering pings on the way. Bytes past the frame are
/// ignored, as by C++'s `FlatArrayMessageReader`; a close ends the stream,
/// and a text message fails the connection, as in C++.
fn read_message(vat: *Vat, io: Io, link: *Link, role: websocket.Role, slot: u32) !void {
    const r = link.in;
    const bytes = vat.slot_bytes(slot);
    var have: usize = 0;
    var started = false;
    while (true) {
        const header = try websocket.read_header(r, role);
        switch (header.opcode) {
            .ping => {
                var payload: [websocket.control_bytes_max]u8 = undefined;
                const ping = payload[0..@intCast(header.len)];
                try r.readSliceAll(ping);
                if (header.mask) |m| websocket.apply_mask(ping, m, 0);
                // Cancelable: the writer may hold it, stalled on the peer.
                try link.write_lock.lock(io);
                defer link.write_lock.unlock(io);
                // The writer ended first: RFC 6455 lets nothing follow
                // its close.
                if (link.ended) continue;
                link.lock_tls(io);
                defer link.unlock_tls(io);
                try websocket.write_frame(link.out, .pong, ping, Link.mask(io, role));
                try link.flush_out();
                continue;
            },
            .pong => {
                try r.discardAll(@intCast(header.len));
                continue;
            },
            .close => return error.EndOfStream,
            .binary => if (started) return error.ProtocolError,
            .continuation => if (!started) return error.ProtocolError,
            .text => return error.Text,
            _ => unreachable,
        }
        started = true;
        if (header.len > bytes.len - have) return error.Refused;
        const part = bytes[have..][0..@intCast(header.len)];
        try r.readSliceAll(part);
        if (header.mask) |m| websocket.apply_mask(part, m, 0);
        have += part.len;
        if (header.fin) break;
    }
    const size = (try vat.frame_bytes(bytes[0..have])) orelse return error.Refused;
    if (size > have) return error.Refused;
}

fn write_loop(vat: *Vat, io: Io, session: u16, link: *Link) void {
    const outbox = &vat.sessions[session].outbox;
    // The handles it holds: see `Vat.records_limit`.
    var batch: [Vat.write_batch_max]u32 = undefined;
    // The writer copies or sends what it is given before it returns, so
    // one buffer serves every record.
    var record: Vat.RecordBuffer = .{};
    var failed = false;
    var ended = false;
    while (true) {
        const n = outbox.getUncancelable(io, &batch, 1) catch break;
        link.lock(io);
        for (batch[0..n]) |handle| {
            if (failed) continue;
            link.write(io, vat.handle_frame(session, handle, &record)) catch {
                failed = true;
            };
        }
        if (!failed) link.flush_out() catch {
            failed = true;
        };
        link.unlock(io);
        for (batch[0..n]) |handle| written(vat, io, handle);
        records_written(vat, io, session, batch[0..n]);
        // A failed write ends the connection, and the session with it: a
        // reader held back would not see the end.
        if (failed and !ended) {
            ended = true;
            link.stream.shutdown(io, .both) catch {};
            vat.post_uncancelable(io, .{ .disconnected = session });
        }
    }
    // The actor closed the outbox: nothing more will be written.
    if (!failed) {
        link.lock(io);
        link.end(io);
        link.unlock(io);
    }
    link.stream.shutdown(io, .both) catch {};
}

/// Returns every queued slot to the actor, for a writer that never ran.
fn drain(vat: *Vat, io: Io, session: u16) void {
    const outbox = &vat.sessions[session].outbox;
    var batch: [Vat.write_batch_max]u32 = undefined;
    while (true) {
        const n = outbox.getUncancelable(io, &batch, 1) catch return;
        for (batch[0..n]) |handle| written(vat, io, handle);
        records_written(vat, io, session, batch[0..n]);
    }
}

/// Hands records back to the vat once out, and tells it of the `Return`s.
fn records_written(vat: *Vat, io: Io, session: u16, handles: []const u32) void {
    const count = vat.records_written(session, handles);
    if (count == 0) return;
    vat.post_uncancelable(io, .{ .returns_written = .{ .session = session, .count = count } });
}

/// Hands a slot back to the vat once its frame is out. Records hold nothing.
fn written(vat: *Vat, io: Io, handle: u32) void {
    const slot = vat.handle_slot(handle) orelse return;
    vat.post_uncancelable(io, .{ .written = slot });
}
