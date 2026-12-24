//! The transports a connection may run over besides plain TCP, as the C++
//! reference offers them, shared by both drivers: a `Link` holds a
//! connection's byte streams and runs their handshakes.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;
/// std's client, with a fix std lacks: see tls_client.zig.
const TlsClient = @import("tls_client.zig");

const websocket = @import("websocket.zig");
const read_buffer_bytes = @import("IoDriver.zig").read_buffer_bytes;

/// Bytes a writer buffers.
const write_buffer_bytes = 16 * 1024;

/// Bytes the socket's writer buffers: TLS encrypts only into room for a
/// whole record, so with room for one it would write one full record and
/// one runt at a time, each pair a write of its own. Masked WebSocket
/// payloads go through it too.
const net_out_bytes = 64 * 1024;

/// What a connection runs over its socket, as the C++ reference offers:
/// TLS as kj's `TlsContext` wraps a stream, and WebSocket as capnp's
/// `WebSocketMessageStream` frames messages. Both may be set, for
/// WebSocket over TLS. Each layer's handshake runs in `attach_over`,
/// before it returns, on either driver: what `Transport` points to must
/// stay valid only until then, save `context`.
pub const Transport = struct {
    /// What `Options.on_session` is told with each event of the
    /// connection's session, as `SessionEvent.context`.
    context: ?*anyopaque = null,
    /// TLS 1.2 or 1.3, as its client (`std.crypto.tls.Client`, with a
    /// fix: see tls_client.zig). The std library has no TLS server.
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
pub const Link = struct {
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
    write_lock: Io.Mutex,
    /// The WebSocket close is written, under `write_lock`: nothing may
    /// follow it, not even the answer to a ping read meanwhile.
    ended: bool,
    /// Held while a task uses TLS's state, with `share_tls`: reading a
    /// record may rewrite what writing uses, a KeyUpdate the keys. Neither
    /// holds it while it waits on the socket.
    tls_lock: Io.Mutex,
    /// Shared by a reader and a writer in tasks of their own: see `share_tls`.
    tls_shared: bool,
    /// A writer holds `tls_lock`, which it lets go while it writes to the
    /// socket. Only a writer, holding `write_lock` over a WebSocket, reads it.
    tls_writing: bool,
    /// What `share_tls` wraps.
    tls_read_vtable: *const Io.Reader.VTable,
    net_write_vtable: *const Io.Writer.VTable,
    net_in_buffer: [TlsClient.min_buffer_len]u8,
    net_out_buffer: [net_out_bytes]u8,
    /// Room for what is read ahead and one more record: TLS decrypts a
    /// record only into room for all of it.
    tls_in_buffer: [read_buffer_bytes + TlsClient.min_buffer_len]u8,
    tls_out_buffer: [write_buffer_bytes]u8,

    comptime {
        // Room for several records, which TLS writes only whole.
        assert(net_out_bytes >= 3 * TlsClient.min_buffer_len);
    }

    /// Runs the transport's handshakes.
    pub fn open(link: *Link, io: Io, stream: Io.net.Stream, transport: Transport) !void {
        link.stream = stream;
        // Without TLS, the reader buffers `read_buffer_bytes`, as documented.
        const in_bytes = if (transport.tls == null) read_buffer_bytes else link.net_in_buffer.len;
        link.net_in = stream.reader(io, link.net_in_buffer[0..in_bytes]);
        link.net_out = stream.writer(io, &link.net_out_buffer);
        link.in = &link.net_in.interface;
        link.out = &link.net_out.interface;
        link.websocket = null;
        link.write_lock = .init;
        link.ended = false;
        link.tls_lock = .init;
        link.tls_shared = false;
        link.tls_writing = false;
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
                    websocket.accept(link.in, link.out) catch |err| {
                        // As KJ's server and RFC 6455 4.2.1: a refused upgrade
                        // gets an HTTP error, naming the version spoken (4.4).
                        if (err == error.HandshakeFailed) {
                            link.out.writeAll(websocket.refusal) catch {};
                            link.flush_out() catch {};
                        }
                        return err;
                    };
                    try link.flush_out();
                },
            }
            link.websocket = ws;
        }
    }

    /// Writes one framed message.
    pub fn write(link: *Link, io: Io, frame: []const u8) Io.Writer.Error!void {
        const role = link.websocket orelse return link.out.writeAll(frame);
        return websocket.write_frame(link.out, .binary, frame, mask(io, role));
    }

    /// Sends what was written. TLS's flush only encrypts into the socket's
    /// writer.
    pub fn flush_out(link: *Link) Io.Writer.Error!void {
        try link.out.flush();
        if (link.out != &link.net_out.interface) try link.net_out.interface.flush();
    }

    /// Tells the peer the connection ends, as C++'s `end` does: a
    /// WebSocket close, then TLS's `close_notify`.
    pub fn end(link: *Link, io: Io) void {
        link.end_unflushed(io) catch return;
        link.flush_out() catch {};
    }

    /// `end`, leaving the bytes in `out`'s writer.
    pub fn end_unflushed(link: *Link, io: Io) Io.Writer.Error!void {
        if (link.websocket) |role| {
            link.ended = true;
            try websocket.write_frame(link.out, .close, &.{}, mask(io, role));
        }
        if (link.out == &link.tls.writer) try link.tls.end();
    }

    /// Sends what is written to `w` from now on, encrypted when over TLS,
    /// instead of to the socket: for a driver that writes it itself.
    pub fn redirect(link: *Link, w: *Io.Writer) void {
        if (link.out == &link.tls.writer) {
            link.tls.output = w;
        } else {
            link.out = w;
        }
    }

    /// Whether `in` has no room to read more into: over TLS, room for a
    /// whole record, which TLS decrypts into its buffer.
    pub fn in_full(link: *const Link) bool {
        const r = link.in;
        const room = r.buffer.len - r.bufferedLen();
        return if (link.in == &link.tls.reader) room < TlsClient.min_buffer_len else room == 0;
    }

    /// Takes `write_lock`, which only a WebSocket needs, and `tls_lock`
    /// once TLS is shared.
    pub fn lock(link: *Link, io: Io) void {
        if (link.websocket != null) link.write_lock.lockUncancelable(io);
        link.lock_tls(io);
    }

    pub fn unlock(link: *Link, io: Io) void {
        link.unlock_tls(io);
        if (link.websocket != null) link.write_lock.unlock(io);
    }

    /// Takes `tls_lock` to write, once TLS is shared.
    pub fn lock_tls(link: *Link, io: Io) void {
        if (!link.tls_shared) return;
        link.tls_lock.lockUncancelable(io);
        assert(!link.tls_writing);
        link.tls_writing = true;
    }

    pub fn unlock_tls(link: *Link, io: Io) void {
        if (!link.tls_shared) return;
        assert(link.tls_writing);
        link.tls_writing = false;
        link.tls_lock.unlock(io);
    }

    /// Lets a reader and a writer use TLS from tasks of their own, which
    /// std's client does not: the reader buffers a whole record before it
    /// takes `tls_lock` to decrypt it, and a writer, holding it through
    /// `lock`, lets it go while it writes to the socket.
    pub fn share_tls(link: *Link) void {
        if (link.in != &link.tls.reader) return;
        assert(!link.tls_shared);
        link.tls_shared = true;
        link.tls_read_vtable = link.tls.reader.vtable;
        link.tls.reader.vtable = &.{ .stream = tls_stream, .readVec = tls_read_vec };
        link.net_write_vtable = link.net_out.interface.vtable;
        link.net_out.interface.vtable = &.{ .drain = net_drain };
    }

    fn tls_stream(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        const link: *Link = @fieldParentPtr("tls", @as(*TlsClient, @fieldParentPtr("reader", r)));
        try link.tls_record();
        const io = link.net_in.io;
        link.tls_lock.lockUncancelable(io);
        defer link.tls_lock.unlock(io);
        return link.tls_read_vtable.stream(r, w, limit);
    }

    fn tls_read_vec(r: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        const link: *Link = @fieldParentPtr("tls", @as(*TlsClient, @fieldParentPtr("reader", r)));
        try link.tls_record();
        const io = link.net_in.io;
        link.tls_lock.lockUncancelable(io);
        defer link.tls_lock.unlock(io);
        return link.tls_read_vtable.readVec(r, data);
    }

    /// Buffers the next whole TLS record, if any, so TLS reads it without
    /// waiting. Only the reader sets `received_close_notify`.
    fn tls_record(link: *Link) Io.Reader.Error!void {
        if (link.tls.received_close_notify) return;
        const input = &link.net_in.interface;
        const header_len = std.crypto.tls.record_header_len;
        const header = input.peek(header_len) catch |err| switch (err) {
            // TLS sees the end, and how it came.
            error.EndOfStream => return,
            error.ReadFailed => return error.ReadFailed,
        };
        const len = std.mem.readInt(u16, header[3..5], .big);
        if (len > std.crypto.tls.max_ciphertext_len) return;
        _ = input.peek(header_len + len) catch |err| switch (err) {
            error.EndOfStream => return,
            error.ReadFailed => return error.ReadFailed,
        };
    }

    /// Writes to the socket without `tls_lock`, which a writer holds.
    fn net_drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const net_out: *Io.net.Stream.Writer = @fieldParentPtr("interface", w);
        const link: *Link = @fieldParentPtr("net_out", net_out);
        const io = net_out.io;
        const held = link.tls_writing;
        if (held) link.tls_lock.unlock(io);
        defer if (held) link.tls_lock.lockUncancelable(io);
        return link.net_write_vtable.drain(w, data, splat);
    }

    /// Whether reading, or answering a ping, failed with `err` because the
    /// task was canceled.
    pub fn canceled(link: *const Link, err: anyerror) bool {
        const cause = switch (err) {
            error.Canceled => return true,
            error.ReadFailed => link.net_in.err orelse return false,
            error.WriteFailed => link.net_out.err orelse return false,
            else => return false,
        };
        return cause == error.Canceled;
    }

    /// A client masks each frame it sends; a server does not.
    pub fn mask(io: Io, role: websocket.Role) ?[4]u8 {
        if (role == .server) return null;
        var m: [4]u8 = undefined;
        io.random(&m);
        return m;
    }
};
