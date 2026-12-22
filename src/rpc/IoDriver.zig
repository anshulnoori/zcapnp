//! Runs a vat on any `std.Io`: the actor in one task, and for each
//! connection a reader task and a writer task. It needs `io.concurrent`,
//! because reading frames and handling calls must overlap. A server
//! method is known by a thread-local flag, so the `std.Io` must run each
//! task on its own thread while a method runs, as `std.Io.Threaded` does.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");

/// Bytes a reader buffers. While a call of the peer waits for an answer to
/// end, the reader watches for the peer going only until what the peer sent
/// after that call fills them: past that, only a failed write or `shutdown`
/// ends a stall.
pub const read_buffer_bytes = 16 * 1024;

/// The actor: applies commands until the inbox closes or the task is
/// canceled. Run it in its own task, on the vat's `io`.
pub fn run(vat: *Vat) Io.Cancelable!void {
    const io = vat.io;
    var batch: [64]Vat.Command = undefined;
    // An event loop: it ends only through cancelation or `shutdown`.
    while (true) {
        // While methods' posts wait in `later`, the inbox gets a turn
        // without waiting.
        const min: usize = @intFromBool(vat.later_count == 0);
        const n = vat.inbox.get(io, &batch, min) catch |err| switch (err) {
            // After the close, nothing posts to `later`: one pass drains it.
            error.Closed => {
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
    return attach_session(vat, io, group, stream, try vat.session_take(io));
}

/// As `attach`, but fails `Overloaded` at once while `sessions_max` are
/// open, so idle peers cannot hold up an accept loop.
pub fn attach_or_refuse(vat: *Vat, io: Io, group: *Io.Group, stream: Io.net.Stream) rpc.Error!u16 {
    return attach_session(vat, io, group, stream, try vat.session_try_take(io));
}

fn attach_session(
    vat: *Vat,
    io: Io,
    group: *Io.Group,
    stream: Io.net.Stream,
    session: u16,
) rpc.Error!u16 {
    rpc.no_delay(stream);
    vat.sessions[session].stream = stream;
    vat.post(io, .{ .open = session }) catch |err| {
        vat.session_free.putOneUncancelable(io, session) catch {};
        return err;
    };
    group.concurrent(io, connection, .{ vat, io, session, stream }) catch {
        vat.post_uncancelable(io, .{ .disconnected = session });
        // The stream goes back to the caller: `shutdown` must not hang it
        // up. This waits for the actor to close the outbox.
        vat.stream_forget(session);
        drain(vat, io, session);
        vat.post_uncancelable(io, .{ .closed = session });
        return error.Overloaded;
    };
    return session;
}

fn connection(vat: *Vat, io: Io, session: u16, stream: Io.net.Stream) Io.Cancelable!void {
    var writer = io.concurrent(write_loop, .{ vat, io, session, stream }) catch {
        vat.post_uncancelable(io, .{ .disconnected = session });
        drain(vat, io, session);
        vat.stream_forget(session);
        stream.close(io);
        vat.post_uncancelable(io, .{ .closed = session });
        return;
    };
    // Canceled: a writer blocked on a peer that does not read would never
    // end, so the connection ends here.
    read_loop(vat, io, session, stream) catch stream.shutdown(io, .both) catch {};
    // The actor closes the outbox once it handled what was read, and the
    // writer stops after draining it.
    vat.post_uncancelable(io, .{ .read_ended = session });
    writer.await(io);
    vat.stream_forget(session);
    stream.close(io);
    vat.post_uncancelable(io, .{ .closed = session });
}

fn read_loop(vat: *Vat, io: Io, session: u16, stream: Io.net.Stream) Io.Cancelable!void {
    var buffer: [read_buffer_bytes]u8 = undefined;
    var reader = stream.reader(io, &buffer);
    while (true) {
        // Held back while a call of the peer waits for an answer to end,
        // and while far ahead of the actor.
        const go = try vat.read_wait(io, session, false);
        if (!go and !try read_held(vat, io, session, &reader)) return;
        const slot = vat.slots_free.take(io) catch |err| {
            vat.read_unpost(session);
            return err;
        };
        read_frame(vat, &reader.interface, slot) catch |err| {
            vat.read_unpost(session);
            vat.slots_free.put(io, slot);
            // `reader.err` may be left from a canceled watch: only a failed
            // read sets it for this one.
            if (err == error.ReadFailed and reader.err.? == error.Canceled) return error.Canceled;
            if (err == error.Refused) vat.post_uncancelable(io, .{ .refused = session });
            return;
        };
        vat.post(io, .{ .frame = .{ .session = session, .slot = slot } }) catch |err| {
            vat.read_unpost(session);
            vat.slots_free.put(io, slot);
            if (err == error.Canceled) return error.Canceled;
            return;
        };
    }
}

/// Waits while a call of the peer waits for an answer to end, and watches
/// the connection meanwhile: a peer that hangs up may end the session,
/// which may be all that ends the wait (see `Vat.hung_up`). Returns
/// whether to read on, with the frame counted as by `Vat.read_wait`.
fn read_held(vat: *Vat, io: Io, session: u16, reader: *Io.net.Stream.Reader) Io.Cancelable!bool {
    var watch = io.concurrent(watch_end, .{ vat, io, session, reader }) catch {
        // No task to watch with: the session ends only with this side.
        return vat.read_wait(io, session, true);
    };
    const go = vat.read_wait(io, session, true) catch |err| {
        _ = watch.cancel(io);
        return err;
    };
    _ = watch.cancel(io);
    return go;
}

/// Reads ahead into the reader's buffer until it is full, the read is
/// canceled, or the connection ends, which it reports to the vat: see
/// `Vat.hung_up`. The reader reads what it buffered once the vat lets
/// it go on.
fn watch_end(vat: *Vat, io: Io, session: u16, reader: *Io.net.Stream.Reader) void {
    const r = &reader.interface;
    while (r.bufferedLen() < r.buffer.len) {
        r.fillMore() catch |err| {
            if (err == error.ReadFailed and reader.err.? == error.Canceled) return;
            return vat.post_uncancelable(io, .{ .hung_up = session });
        };
    }
    // Full: see `read_buffer_bytes`.
}

/// Reads one framed message into a slot's buffer.
fn read_frame(vat: *Vat, r: *Io.Reader, slot: u32) !void {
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

fn write_loop(vat: *Vat, io: Io, session: u16, stream: Io.net.Stream) void {
    var buffer: [16 * 1024]u8 = undefined;
    var writer = stream.writer(io, &buffer);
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
        for (batch[0..n]) |handle| {
            if (failed) continue;
            writer.interface.writeAll(vat.handle_frame(session, handle, &record)) catch {
                failed = true;
            };
        }
        if (!failed) writer.interface.flush() catch {
            failed = true;
        };
        for (batch[0..n]) |handle| written(vat, io, handle);
        records_written(vat, io, session, batch[0..n]);
        // A failed write ends the connection, and the session with it: a
        // reader held back would not see the end.
        if (failed and !ended) {
            ended = true;
            stream.shutdown(io, .both) catch {};
            vat.post_uncancelable(io, .{ .disconnected = session });
        }
    }
    // The actor closed the outbox: nothing more will be written.
    stream.shutdown(io, .both) catch {};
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
