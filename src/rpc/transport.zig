//! The transports a connection may run over besides plain TCP, as the C++
//! reference offers them, shared by both drivers: a `Link` holds a
//! connection's byte streams and runs their handshakes.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;
const TlsClient = std.crypto.tls.Client;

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
/// WebSocket over TLS. Each layer's handshake runs before the
/// connection serves calls. What `Transport` points to must stay valid
/// until the handshakes end: on io_uring, until `attach_over` returns;
/// on `std.Io`, which runs them in the connection's task, until the
/// connection ends.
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
    net_in_buffer: [TlsClient.min_buffer_len]u8,
    net_out_buffer: [net_out_bytes]u8,
    /// Room for what is read ahead and one more record: TLS decrypts a
    /// record only into room for all of it.
    tls_in_buffer: [read_buffer_bytes + TlsClient.min_buffer_len]u8,
    tls_out_buffer: [write_buffer_bytes]u8,

    comptime {
        // The head `websocket.accept` peeks leaves TLS room for a record.
        assert(websocket.head_bytes_max <= read_buffer_bytes);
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

    /// Takes `write_lock`, which only a WebSocket needs.
    pub fn lock(link: *Link, io: Io) void {
        if (link.websocket != null) link.write_lock.lockUncancelable(io);
    }

    pub fn unlock(link: *Link, io: Io) void {
        if (link.websocket != null) link.write_lock.unlock(io);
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
