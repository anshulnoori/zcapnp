//! WebSocket framing (RFC 6455) for RPC, as C++'s `WebSocketMessageStream`
//! does it: each message is one binary WebSocket message, a close ends the
//! stream, and a text message is an error.

const std = @import("std");
const assert = std.debug.assert;
const Io = std.Io;

pub const Role = enum { client, server };

pub const Opcode = enum(u4) {
    continuation = 0x0,
    text = 0x1,
    binary = 0x2,
    close = 0x8,
    ping = 0x9,
    pong = 0xa,
    _,
};

pub const Header = struct {
    fin: bool,
    opcode: Opcode,
    mask: ?[4]u8,
    len: u64,
};

/// Control frames carry at most this much (RFC 6455 5.5).
pub const control_bytes_max = 125;

/// The largest frame header: 2 bytes, a 64-bit length and a mask.
pub const header_bytes_max = 2 + 8 + 4;

const accept_guid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// The most bytes of an HTTP head a handshake reads, as KJ's
/// (`MAX_BUFFER` in http.c++).
pub const head_bytes_max = 128 * 1024;

/// The most bytes of a line a handshake keeps: a longer line, such as a
/// browser's cookies, is skipped as a header it does not read.
const line_bytes_max = 4 * 1024;

/// What a server answers an upgrade it refuses, as KJ's.
pub const refusal = "HTTP/1.1 400 Bad Request\r\nSec-WebSocket-Version: 13\r\n" ++
    "Content-Length: 0\r\n\r\n";

pub const HandshakeError = error{HandshakeFailed} || Io.Reader.Error || Io.Writer.Error;

/// The `Sec-WebSocket-Accept` value for a `Sec-WebSocket-Key`.
pub fn accept_key(key: []const u8) [28]u8 {
    var sha1 = std.crypto.hash.Sha1.init(.{});
    sha1.update(key);
    sha1.update(accept_guid);
    var digest: [std.crypto.hash.Sha1.digest_length]u8 = undefined;
    sha1.final(&digest);
    var out: [28]u8 = undefined;
    assert(std.base64.standard.Encoder.encode(&out, &digest).len == out.len);
    return out;
}

/// The `Sec-WebSocket-Key` a client sends, from 16 random bytes.
pub fn client_key(nonce: [16]u8) [24]u8 {
    var key: [24]u8 = undefined;
    assert(std.base64.standard.Encoder.encode(&key, &nonce).len == key.len);
    return key;
}

/// Writes a client's upgrade request for `path` on `host`, which the
/// caller flushes through every layer below. Fails `HandshakeFailed` for
/// a `host` or `path` that would not stay one token of its line: empty,
/// or with a space or a control byte, or a `path` not starting with `/`.
pub fn write_request(
    out: *Io.Writer,
    host: []const u8,
    path: []const u8,
    key: [24]u8,
) HandshakeError!void {
    if (!token(host) or !token(path) or path[0] != '/') return error.HandshakeFailed;
    try out.print(
        "GET {s} HTTP/1.1\r\nHost: {s}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" ++
            "Sec-WebSocket-Key: {s}\r\nSec-WebSocket-Version: 13\r\n\r\n",
        .{ path, host, key },
    );
}

/// Whether `bytes` are one token of an HTTP line: not empty, and only
/// printable ASCII but the space.
fn token(bytes: []const u8) bool {
    if (bytes.len == 0) return false;
    for (bytes) |b| if (b <= ' ' or b >= 0x7f) return false;
    return true;
}

/// Reads the server's answer to the request that sent `key`. As C++'s
/// client, it needs status 101, and `Upgrade` and `Sec-WebSocket-Accept`
/// each once: C++ joins a repeated header's values, which then match
/// nothing. A head past `head_bytes_max` is refused.
pub fn read_response(in: *Io.Reader, key: [24]u8) HandshakeError!void {
    var buffer: [line_bytes_max]u8 = undefined;
    var left: usize = head_bytes_max;
    const status = try take_line(in, &buffer, &left);
    const code = "HTTP/1.1 101";
    if (!std.mem.startsWith(u8, status, code)) return error.HandshakeFailed;
    if (status.len > code.len and status[code.len] != ' ') return error.HandshakeFailed;
    const expected = accept_key(&key);
    var accepted: ?bool = null;
    var upgraded: ?bool = null;
    while (true) {
        const line = try take_line(in, &buffer, &left);
        if (line.len == 0) break;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.HandshakeFailed;
        const name = line[0..colon];
        const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
        if (std.ascii.eqlIgnoreCase(name, "sec-websocket-accept")) {
            if (accepted != null) return error.HandshakeFailed;
            accepted = std.mem.eql(u8, value, &expected);
        } else if (std.ascii.eqlIgnoreCase(name, "upgrade")) {
            if (upgraded != null) return error.HandshakeFailed;
            upgraded = std.ascii.eqlIgnoreCase(value, "websocket");
        }
    }
    if (accepted != true or upgraded != true) return error.HandshakeFailed;
}

/// Accepts a WebSocket as its server: reads the upgrade request and
/// writes its answer, which the caller flushes through every layer below.
/// As C++'s server, it needs a `GET`, `Upgrade: websocket`, a key and
/// version 13, each header once: C++ joins a repeated header's values,
/// which then match nothing. As RFC 6455 4.2.1 asks, it also needs
/// `Connection: Upgrade` and a key of 16 bytes in base64, which KJ's
/// client always sends; but not `Host`, which KJ's client sends only when
/// its caller sets one. Any path is accepted. A head past `head_bytes_max`
/// is refused.
pub fn accept(in: *Io.Reader, out: *Io.Writer) HandshakeError!void {
    var buffer: [line_bytes_max]u8 = undefined;
    var left: usize = head_bytes_max;
    const request = try take_line(in, &buffer, &left);
    if (!std.mem.startsWith(u8, request, "GET ")) return error.HandshakeFailed;
    if (!std.mem.endsWith(u8, request, " HTTP/1.1")) return error.HandshakeFailed;
    var accepted: ?[28]u8 = null;
    var upgraded: ?bool = null;
    var version: ?bool = null;
    var connection_upgrade = false;
    while (true) {
        const line = try take_line(in, &buffer, &left);
        if (line.len == 0) break;
        const colon = std.mem.indexOfScalar(u8, line, ':') orelse return error.HandshakeFailed;
        const name = line[0..colon];
        const value = std.mem.trim(u8, line[colon + 1 ..], " \t");
        if (std.ascii.eqlIgnoreCase(name, "sec-websocket-key")) {
            if (accepted != null) return error.HandshakeFailed;
            const decoder = std.base64.standard.Decoder;
            var nonce: [16]u8 = undefined;
            const size = decoder.calcSizeForSlice(value) catch return error.HandshakeFailed;
            // Only 24 characters ending in `==` decode to 16 bytes.
            if (size != nonce.len) return error.HandshakeFailed;
            decoder.decode(&nonce, value) catch return error.HandshakeFailed;
            accepted = accept_key(value);
        } else if (std.ascii.eqlIgnoreCase(name, "connection")) {
            // A list of tokens, and may repeat, as HTTP joins it.
            var tokens = std.mem.tokenizeAny(u8, value, ", \t");
            while (tokens.next()) |item| {
                if (std.ascii.eqlIgnoreCase(item, "upgrade")) connection_upgrade = true;
            }
        } else if (std.ascii.eqlIgnoreCase(name, "upgrade")) {
            if (upgraded != null) return error.HandshakeFailed;
            upgraded = std.ascii.eqlIgnoreCase(value, "websocket");
        } else if (std.ascii.eqlIgnoreCase(name, "sec-websocket-version")) {
            if (version != null) return error.HandshakeFailed;
            version = std.mem.eql(u8, value, "13");
        }
    }
    if (upgraded != true or version != true or !connection_upgrade) return error.HandshakeFailed;
    const key = accepted orelse return error.HandshakeFailed;
    try out.print("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n" ++
        "Upgrade: websocket\r\nSec-WebSocket-Accept: {s}\r\n\r\n", .{&key});
}

/// One line of an HTTP head, without its line ending, copied into
/// `buffer`: a line is not peeked whole, as TLS's reader must keep room
/// for a record. Takes the line's bytes from the head's `left`.
fn take_line(
    in: *Io.Reader,
    buffer: *[line_bytes_max]u8,
    left: *usize,
) HandshakeError![]const u8 {
    var line: Io.Writer = .fixed(buffer);
    const limit: Io.Limit = .limited(@min(buffer.len, left.*));
    var kept = true;
    const n = in.streamDelimiterLimit(&line, '\n', limit) catch |err| switch (err) {
        error.ReadFailed => return error.ReadFailed,
        error.WriteFailed => unreachable,
        error.StreamTooLong => skip: {
            // Too long to keep but within the head: skipped, as a line no
            // name matches.
            if (left.* <= buffer.len) return error.HandshakeFailed;
            kept = false;
            const rest: Io.Limit = .limited(left.* - buffer.len);
            break :skip buffer.len + (in.discardDelimiterLimit('\n', rest) catch |e| switch (e) {
                error.ReadFailed => return error.ReadFailed,
                error.StreamTooLong => return error.HandshakeFailed,
            });
        },
    };
    const end = in.takeByte() catch |err| switch (err) {
        error.ReadFailed => return error.ReadFailed,
        error.EndOfStream => return error.HandshakeFailed,
    };
    assert(end == '\n');
    left.* -= n + 1;
    if (!kept) return ":";
    return std.mem.trimEnd(u8, buffer[0..n], "\r");
}

pub const FrameError = error{ProtocolError} || Io.Reader.Error;

/// Reads a frame's header, as the end of `role`: a server takes only
/// masked frames, and a client only unmasked ones.
pub fn read_header(in: *Io.Reader, role: Role) FrameError!Header {
    const head = try in.takeArray(2);
    const masked = head[1] & 0x80 != 0;
    if (head[0] & 0x70 != 0) return error.ProtocolError; // No extension was agreed.
    if (masked != (role == .server)) return error.ProtocolError;
    var header: Header = .{
        .fin = head[0] & 0x80 != 0,
        .opcode = @fromBackingInt(@intCast(@as(u4, @truncate(head[0])))),
        .mask = null,
        .len = head[1] & 0x7f,
    };
    switch (header.len) {
        126 => header.len = try in.takeInt(u16, .big),
        127 => {
            header.len = try in.takeInt(u64, .big);
            if (header.len >> 63 != 0) return error.ProtocolError;
        },
        else => {},
    }
    if (masked) header.mask = (try in.takeArray(4)).*;
    switch (header.opcode) {
        .close, .ping, .pong => if (!header.fin or header.len > control_bytes_max)
            return error.ProtocolError,
        .continuation, .text, .binary => {},
        _ => return error.ProtocolError,
    }
    return header;
}

/// Unmasks (or masks) `bytes`, which start `offset` bytes into a payload.
pub fn apply_mask(bytes: []u8, mask: [4]u8, offset: u64) void {
    // The mask as it lines up with `bytes[0]`, repeated across a vector.
    const shift: u2 = @truncate(offset);
    const lined: [4]u8 = .{ mask[shift], mask[shift +% 1], mask[shift +% 2], mask[shift +% 3] };
    const lanes = 32;
    const V = @Vector(lanes, u8);
    const words: @Vector(lanes / 4, u32) = @splat(@bitCast(lined));
    const wide: V = @bitCast(words);
    var i: usize = 0;
    while (i + lanes <= bytes.len) : (i += lanes) {
        const chunk: *[lanes]u8 = bytes[i..][0..lanes];
        chunk.* = @as(V, chunk.*) ^ wide;
    }
    for (bytes[i..], i..) |*b, j| b.* ^= lined[j % 4];
}

/// Writes one whole frame. A client masks it with `mask`; a server passes
/// null.
pub fn write_frame(
    out: *Io.Writer,
    opcode: Opcode,
    payload: []const u8,
    mask: ?[4]u8,
) Io.Writer.Error!void {
    var header: [header_bytes_max]u8 = undefined;
    header[0] = 0x80 | @as(u8, @backingInt(opcode));
    const mask_bit: u8 = if (mask != null) 0x80 else 0;
    var len: usize = 2;
    if (payload.len < 126) {
        header[1] = mask_bit | @as(u8, @intCast(payload.len));
    } else if (payload.len <= std.math.maxInt(u16)) {
        header[1] = mask_bit | 126;
        std.mem.writeInt(u16, header[2..4], @intCast(payload.len), .big);
        len = 4;
    } else {
        header[1] = mask_bit | 127;
        std.mem.writeInt(u64, header[2..10], payload.len, .big);
        len = 10;
    }
    const m = mask orelse {
        try out.writeAll(header[0..len]);
        return out.writeAll(payload);
    };
    header[len..][0..4].* = m;
    try out.writeAll(header[0 .. len + 4]);
    // Masked through the writer's buffer, so the payload is copied once,
    // or through a chunk here for a writer without one.
    var chunk: [256]u8 = undefined;
    const buffered = out.buffer.len > 0;
    var done: usize = 0;
    while (done < payload.len) {
        const dest = if (buffered) try out.writableSliceGreedy(1) else &chunk;
        const n = @min(dest.len, payload.len - done);
        @memcpy(dest[0..n], payload[done..][0..n]);
        apply_mask(dest[0..n], m, done);
        if (buffered) out.advance(n) else try out.writeAll(dest[0..n]);
        done += n;
    }
}
