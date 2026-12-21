//! Runs a vat on any `std.Io`: the actor in one task, and for each
//! connection a reader task and a writer task. It needs `io.concurrent`,
//! because reading frames and handling calls must overlap.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");
const framing = @import("../serialize.zig");

/// Frames the writer sends before one flush.
const write_batch_count = Vat.write_batch_max;

/// The actor: applies commands until the inbox closes or the task is
/// canceled. Run it in its own task, on the vat's `io`.
pub fn run(vat: *Vat) Io.Cancelable!void {
    const io = vat.io;
    var batch: [64]Vat.Command = undefined;
    // An event loop: it ends only through cancelation or `shutdown`.
    while (true) {
        const n = vat.inbox.get(io, &batch, 1) catch |err| switch (err) {
            error.Closed => return,
            error.Canceled => return error.Canceled,
        };
        assert(n > 0);
        for (batch[0..n]) |command| vat.apply(command);
        vat.drain_dropped();
        vat.slots_spill();
        vat.flush_wakes();
    }
}

/// Stops the actor once it has applied the commands already posted, and
/// ends every connection's writer.
pub fn shutdown(vat: *Vat, io: Io) void {
    // The actor closes the outboxes too, so every writer ends.
    vat.post_uncancelable(io, .shutdown);
}

/// Serves the peer on `stream` until the connection ends, in a task of
/// `group`. Returns the session, for `Vat.bootstrap`. The stream is closed
/// when the connection ends.
pub fn attach(vat: *Vat, io: Io, group: *Io.Group, stream: Io.net.Stream) rpc.Error!u16 {
    rpc.no_delay(stream);
    const session = try vat.session_take(io);
    try vat.post(io, .{ .open = session });
    group.concurrent(io, connection, .{ vat, io, session, stream }) catch {
        vat.post_uncancelable(io, .{ .disconnected = session });
        vat.post_uncancelable(io, .{ .closed = session });
        return error.Overloaded;
    };
    return session;
}

fn connection(vat: *Vat, io: Io, session: u16, stream: Io.net.Stream) Io.Cancelable!void {
    var writer = io.concurrent(write_loop, .{ vat, io, session, stream }) catch {
        vat.post_uncancelable(io, .{ .disconnected = session });
        drain(vat, io, session);
        stream.close(io);
        vat.post_uncancelable(io, .{ .closed = session });
        return;
    };
    read_loop(vat, io, session, stream);
    // The actor closes the outbox, and the writer stops after draining it.
    vat.post_uncancelable(io, .{ .disconnected = session });
    writer.await(io);
    stream.close(io);
    vat.post_uncancelable(io, .{ .closed = session });
}

fn read_loop(vat: *Vat, io: Io, session: u16, stream: Io.net.Stream) void {
    var buffer: [16 * 1024]u8 = undefined;
    var reader = stream.reader(io, &buffer);
    while (true) {
        const slot = vat.slots_free.take(io) catch return;
        read_frame(vat, &reader.interface, slot) catch {
            vat.slots_free.put(io, slot);
            return;
        };
        vat.post(io, .{ .frame = .{ .session = session, .slot = slot } }) catch {
            vat.slots_free.put(io, slot);
            return;
        };
    }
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
    var batch: [write_batch_count]u32 = undefined;
    // The handles it holds: see `Vat.records_count`.
    comptime assert(batch.len <= Vat.write_batch_max);
    // The writer copies or sends what it is given before it returns, so
    // one buffer serves every record.
    var record: Vat.RecordBuffer = .{};
    var failed = false;
    while (true) {
        const n = outbox.getUncancelable(io, &batch, 1) catch break;
        for (batch[0..n]) |handle| {
            if (failed) continue;
            var parts_buffer: [64][]const u8 = undefined;
            const parts = vat.handle_parts(session, handle, &record, &parts_buffer);
            writer.interface.writeVecAll(parts) catch {
                failed = true;
            };
        }
        if (!failed) writer.interface.flush() catch {
            failed = true;
        };
        for (batch[0..n]) |handle| written(vat, io, handle);
        // A failed write ends the connection: the reader sees it next.
        if (failed) stream.shutdown(io, .both) catch {};
    }
    // The actor closed the outbox: nothing more will be written.
    stream.shutdown(io, .both) catch {};
}

/// Returns every queued slot to the actor, for a writer that never ran.
fn drain(vat: *Vat, io: Io, session: u16) void {
    const outbox = &vat.sessions[session].outbox;
    var batch: [write_batch_count]u32 = undefined;
    comptime assert(batch.len <= Vat.write_batch_max);
    while (true) {
        const n = outbox.getUncancelable(io, &batch, 1) catch return;
        for (batch[0..n]) |handle| written(vat, io, handle);
    }
}

/// Hands a slot back to the vat once its frame is out. Records hold nothing.
fn written(vat: *Vat, io: Io, handle: u32) void {
    const slot = vat.handle_slot(handle) orelse return;
    vat.post_uncancelable(io, .{ .written = slot });
}
