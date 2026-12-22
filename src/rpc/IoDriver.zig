//! Runs a vat on any `std.Io`: the actor in one task, and for each
//! connection a reader task and a writer task. It needs `io.concurrent`,
//! because reading frames and handling calls must overlap. A server
//! method is known by a thread-local flag, so the `std.Io` must run each
//! task on its own thread while a method runs, as `std.Io.Threaded` does.
//! A connection may run over TLS, as its client, and over WebSocket: see
//! `Transport`.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;
const TlsClient = std.crypto.tls.Client;

const Vat = @import("Vat.zig");
const rpc = @import("../rpc.zig");
const websocket = @import("websocket.zig");

/// Bytes a reader buffers. While a call of the peer waits for an answer to
/// end, the reader watches for the peer going only until what the peer sent
/// after that call fills them: past that, only a failed write or `shutdown`
/// ends a stall.
pub const read_buffer_bytes = 16 * 1024;

/// Bytes a writer buffers.
const write_buffer_bytes = 16 * 1024;

/// What a connection runs over its socket, as the C++ reference offers:
/// TLS as kj's `TlsContext` wraps a stream, and WebSocket as capnp's
/// `WebSocketMessageStream` frames messages. Both may be set, for
/// WebSocket over TLS. Each layer's handshake runs in the connection's
/// task. What `Transport` points to must stay valid until the connection
/// ends.
pub const Transport = struct {
    /// TLS 1.2 or 1.3, as its client (`std.crypto.tls.Client`). The std
    /// library has no TLS server.
    tls: ?Tls = null,
    /// Each message travels as one binary WebSocket message.
    websocket: ?WebSocket = null,

    pub const Tls = struct {
        /// The name the server's certificate must be for.
        host: @FieldType(TlsClient.Options, "host"),
        /// What the server's certificate must be signed by.
        ca: @FieldType(TlsClient.Options, "ca"),
    };

    pub const WebSocket = union(websocket.Role) {
        /// Sends the upgrade request for `path` on `host`.
        client: struct { host: []const u8, path: []const u8 = "/" },
        /// Answers an upgrade request for any path.
        server,
    };
};

/// A connection's byte streams, with the layers of its `Transport`. It
/// stays where it is made: its streams point into it.
const Link = struct {
    stream: Io.net.Stream,
    net_in: Io.net.Stream.Reader,
    net_out: Io.net.Stream.Writer,
    tls: TlsClient,
    /// What frames are read from and written to: the socket's streams, or
    /// TLS's.
    in: *Io.Reader,
    out: *Io.Writer,
    websocket: ?websocket.Role,
    /// Held to write to `out` over a WebSocket, which the reader does too,
    /// to answer a ping.
    write_lock: Io.Mutex = .init,
    net_in_buffer: [TlsClient.min_buffer_len]u8,
    net_out_buffer: [TlsClient.min_buffer_len]u8,
    tls_in_buffer: [read_buffer_bytes]u8,
    tls_out_buffer: [write_buffer_bytes]u8,

    /// Runs the transport's handshakes.
    fn open(link: *Link, io: Io, stream: Io.net.Stream, transport: Transport) !void {
        link.stream = stream;
        // Without TLS, the reader buffers `read_buffer_bytes`, as documented.
        const in_bytes = if (transport.tls == null) read_buffer_bytes else link.net_in_buffer.len;
        link.net_in = stream.reader(io, link.net_in_buffer[0..in_bytes]);
        link.net_out = stream.writer(io, &link.net_out_buffer);
        link.in = &link.net_in.interface;
        link.out = &link.net_out.interface;
        link.websocket = null;
        link.write_lock = .init;
        if (transport.tls) |tls| {
            var entropy: [TlsClient.Options.entropy_len]u8 = undefined;
            try io.randomSecure(&entropy);
            link.tls = try .init(link.in, link.out, .{
                .host = tls.host,
                .ca = tls.ca,
                .read_buffer = &link.tls_in_buffer,
                .write_buffer = &link.tls_out_buffer,
                .entropy = &entropy,
                .realtime_now = Io.Timestamp.now(io, .real),
            });
            link.in = &link.tls.reader;
            link.out = &link.tls.writer;
        }
        if (transport.websocket) |ws| {
            switch (ws) {
                .client => |c| {
                    var nonce: [16]u8 = undefined;
                    try io.randomSecure(&nonce);
                    const key = websocket.client_key(nonce);
                    try websocket.write_request(link.out, c.host, c.path, key);
                    try link.flush_out();
                    try websocket.read_response(link.in, key);
                },
                .server => {
                    try websocket.accept(link.in, link.out);
                    try link.flush_out();
                },
            }
            link.websocket = ws;
        }
    }

    /// Writes one framed message.
    fn write(link: *Link, io: Io, frame: []const u8) Io.Writer.Error!void {
        const role = link.websocket orelse return link.out.writeAll(frame);
        return websocket.write_frame(link.out, .binary, frame, mask(io, role));
    }

    /// Sends what was written. TLS's flush only encrypts into the socket's
    /// writer.
    fn flush_out(link: *Link) Io.Writer.Error!void {
        try link.out.flush();
        if (link.out != &link.net_out.interface) try link.net_out.interface.flush();
    }

    /// Tells the peer the connection ends, as C++'s `end` does: a
    /// WebSocket close, then TLS's `close_notify`.
    fn end(link: *Link, io: Io) void {
        if (link.websocket) |role| {
            websocket.write_frame(link.out, .close, &.{}, mask(io, role)) catch return;
        }
        if (link.out == &link.tls.writer) link.tls.end() catch return;
        link.flush_out() catch {};
    }

    /// Takes `write_lock`, which only a WebSocket needs.
    fn lock(link: *Link, io: Io) void {
        if (link.websocket != null) link.write_lock.lockUncancelable(io);
    }

    fn unlock(link: *Link, io: Io) void {
        if (link.websocket != null) link.write_lock.unlock(io);
    }

    /// Whether reading failed with `err` because the task was canceled.
    fn canceled(link: *const Link, err: anyerror) bool {
        if (err != error.ReadFailed) return false;
        const cause = link.net_in.err orelse return false;
        return cause == error.Canceled;
    }

    /// A client masks each frame it sends; a server does not.
    fn mask(io: Io, role: websocket.Role) ?[4]u8 {
        if (role == .server) return null;
        var m: [4]u8 = undefined;
        io.random(&m);
        return m;
    }
};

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
    return attach_over(vat, io, group, stream, .{});
}

/// `attach`, over the layers of `transport`. A failed handshake ends the
/// connection as a peer that hangs up does.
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
    vat.sessions[session].stream = stream;
    vat.post(io, .{ .open = session }) catch |err| {
        vat.session_free.putOneUncancelable(io, session) catch {};
        return err;
    };
    group.concurrent(io, connection, .{ vat, io, session, stream, transport }) catch {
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

fn connection(
    vat: *Vat,
    io: Io,
    session: u16,
    stream: Io.net.Stream,
    transport: Transport,
) Io.Cancelable!void {
    var link: Link = undefined;
    const opened = if (link.open(io, stream, transport)) |_| true else |_| false;
    const args = .{ vat, io, session, &link };
    var writer = if (opened) io.concurrent(write_loop, args) catch null else null;
    if (writer == null) {
        vat.post_uncancelable(io, .{ .disconnected = session });
        drain(vat, io, session);
        vat.stream_forget(session);
        stream.close(io);
        vat.post_uncancelable(io, .{ .closed = session });
        return;
    }
    // Canceled: a writer blocked on a peer that does not read would never
    // end, so the connection ends here.
    read_loop(vat, io, session, &link) catch stream.shutdown(io, .both) catch {};
    // The actor closes the outbox once it handled what was read, and the
    // writer stops after draining it.
    vat.post_uncancelable(io, .{ .read_ended = session });
    writer.?.await(io);
    vat.stream_forget(session);
    stream.close(io);
    vat.post_uncancelable(io, .{ .closed = session });
}

fn read_loop(vat: *Vat, io: Io, session: u16, link: *Link) Io.Cancelable!void {
    while (true) {
        // Held back while a call of the peer waits for an answer to end,
        // and while far ahead of the actor.
        const go = try vat.read_wait(io, session, false);
        if (!go and !try read_held(vat, io, session, link)) return;
        const slot = vat.slots_free.take(io) catch |err| {
            vat.read_unpost(session);
            return err;
        };
        read_frame(vat, io, link, slot) catch |err| {
            vat.read_unpost(session);
            vat.slots_free.put(io, slot);
            if (link.canceled(err)) return error.Canceled;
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
fn read_held(vat: *Vat, io: Io, session: u16, link: *Link) Io.Cancelable!bool {
    var watch = io.concurrent(watch_end, .{ vat, io, session, link }) catch {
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
fn watch_end(vat: *Vat, io: Io, session: u16, link: *Link) void {
    const r = link.in;
    // A watch canceled before left its cause behind.
    link.net_in.err = null;
    while (r.bufferedLen() < r.buffer.len) {
        r.fillMore() catch |err| {
            if (link.canceled(err)) return;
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
/// and a text message is refused, as in C++.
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
                link.lock(io);
                defer link.unlock(io);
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
            .text => return error.ProtocolError,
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
