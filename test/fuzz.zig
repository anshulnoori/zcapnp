//! Coverage-guided fuzz tests of the parsers that read a peer's bytes.
//! `zig build fuzz` runs each once on its corpus; `zig build fuzz --fuzz`
//! fuzzes them (see build.zig). Each checks that nothing panics or leaks,
//! and:
//!
//!   1. `read_message`, `read_packed_message`: a message that reads and
//!      canonicalizes reads back from its canonical bytes as canonical, and
//!      canonicalizes to the same bytes.
//!   2. WebSocket `read_header`, `read_response`, `accept`: an accepted
//!      upgrade is answered 101.
//!   3. `apply_mask` matches a byte-at-a-time XOR at any offset.

const std = @import("std");
const testing = std.testing;
const Io = std.Io;
const capnp = @import("capnp");
const websocket = capnp.rpc.websocket;

fn input(s: *testing.Smith, buf: []u8) []const u8 {
    return buf[0..s.slice(buf)];
}

const options: capnp.ReaderOptions = .{ .traversal_limit_words = 1 << 16, .nesting_limit = 32 };

fn check_canonical(msg: *capnp.Message) !void {
    const gpa = testing.allocator;
    const c1 = capnp.canonicalize(gpa, msg.reader.root()) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    defer gpa.free(c1);
    const segments = [_][]const u8{c1};
    var r = try capnp.MessageReader.init(&segments, options);
    try testing.expect(try r.is_canonical(gpa));
    var r2 = try capnp.MessageReader.init(&segments, options);
    const c2 = try capnp.canonicalize(gpa, r2.root());
    defer gpa.free(c2);
    try testing.expectEqualSlices(u8, c1, c2);
}

fn one_message(_: void, s: *testing.Smith) anyerror!void {
    var buf: [64 * 1024]u8 = undefined;
    var r: Io.Reader = .fixed(input(s, &buf));
    var msg = capnp.read_message(testing.allocator, &r, options) catch return;
    defer msg.deinit();
    try check_canonical(&msg);
}

fn one_packed(_: void, s: *testing.Smith) anyerror!void {
    var buf: [64 * 1024]u8 = undefined;
    var r: Io.Reader = .fixed(input(s, &buf));
    var msg = capnp.read_packed_message(testing.allocator, &r, options) catch return;
    defer msg.deinit();
    try check_canonical(&msg);
}

/// An empty struct root, and a struct with a data word and a text pointer.
const seed_empty = [_]u8{ 0, 0, 0, 0, 1, 0, 0, 0, 0xfc, 0xff, 0xff, 0xff, 0, 0, 0, 0 };
const seed_struct = [_]u8{ 0, 0, 0, 0, 3, 0, 0, 0 } ++ [_]u8{ 0, 0, 0, 0, 1, 0, 1, 0 } ++
    [_]u8{ 1, 2, 3, 4, 5, 6, 7, 8 } ++ [_]u8{ 1, 0, 0, 0, 0x22, 0, 0, 0 };
const seed_packed = [_]u8{ 0x10, 1, 0x50, 1, 0xff, 0xfc, 0xff, 0xff, 0xff, 0, 0, 0, 0, 0 };

test "fuzz read_message and canonicalize" {
    try testing.fuzz({}, one_message, .{ .corpus = &.{ &seed_empty, &seed_struct } });
}

test "fuzz read_packed_message and canonicalize" {
    try testing.fuzz({}, one_packed, .{ .corpus = &.{&seed_packed} });
}

fn one_header(_: void, s: *testing.Smith) anyerror!void {
    var buf: [64]u8 = undefined;
    const bytes = input(s, &buf);
    inline for (.{ .client, .server }) |role| {
        var r: Io.Reader = .fixed(bytes);
        while (websocket.read_header(&r, role)) |h| {
            // Skip the payload, as a reader would.
            if (h.len > r.bufferedLen()) break;
            r.toss(@intCast(h.len));
        } else |_| {}
    }
}

test "fuzz websocket read_header" {
    try testing.fuzz({}, one_header, .{ .corpus = &.{
        &[_]u8{ 0x82, 0x05, 'h', 'e', 'l', 'l', 'o' },
        &[_]u8{ 0x82, 0xfe, 0x01, 0x00, 1, 2, 3, 4 },
    } });
}

fn one_mask(_: void, s: *testing.Smith) anyerror!void {
    var buf: [600]u8 = undefined;
    const bytes = input(s, &buf);
    var mask: [4]u8 = undefined;
    s.bytes(&mask);
    const offset = s.value(u64);
    var got: [600]u8 = undefined;
    @memcpy(got[0..bytes.len], bytes);
    websocket.apply_mask(got[0..bytes.len], mask, offset);
    for (bytes, got[0..bytes.len], 0..) |b, g, i| {
        try testing.expectEqual(b ^ mask[@intCast((offset +% i) % 4)], g);
    }
}

test "fuzz websocket apply_mask against a byte loop" {
    try testing.fuzz({}, one_mask, .{});
}

const request_seed = "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n" ++
    "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" ++
    "Sec-WebSocket-Version: 13\r\n\r\n";

fn one_accept(_: void, s: *testing.Smith) anyerror!void {
    var buf: [20 * 1024]u8 = undefined;
    var r: Io.Reader = .fixed(input(s, &buf));
    var out_buf: [4096]u8 = undefined;
    var w: Io.Writer = .fixed(&out_buf);
    websocket.accept(&r, &w) catch return;
    try testing.expect(std.mem.startsWith(u8, w.buffered(), "HTTP/1.1 101"));
}

test "fuzz websocket accept" {
    try testing.fuzz({}, one_accept, .{ .corpus = &.{request_seed} });
}

const key = "dGhlIHNhbXBsZSBub25jZQ==".*;
const response_seed = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n" ++
    "Connection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";

fn one_response(_: void, s: *testing.Smith) anyerror!void {
    var buf: [20 * 1024]u8 = undefined;
    var r: Io.Reader = .fixed(input(s, &buf));
    websocket.read_response(&r, key) catch return;
}

test "fuzz websocket read_response" {
    // The seed must pass, or the fuzzer starts from nothing that does.
    var r: Io.Reader = .fixed(response_seed);
    try websocket.read_response(&r, key);
    try testing.fuzz({}, one_response, .{ .corpus = &.{response_seed} });
}
