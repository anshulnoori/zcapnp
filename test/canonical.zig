//! Ports of capnproto v1.1.0's c++/src/capnp/canonicalize-test.c++. Test
//! names match the C++ ones.

const std = @import("std");
const testing = std.testing;
const capnp = @import("capnp");
const t = @import("gen/test.capnp.zig");
const conformance = @import("conformance.zig");

const gpa = testing.allocator;

/// A reader over hand-written words, like C++ `SegmentArrayMessageReader`.
fn Fixture(comptime n: usize) type {
    return struct {
        words: [n]u64,
        segs: [1][]const u8 = undefined,
        reader: capnp.MessageReader = undefined,

        fn init(f: *@This()) !*capnp.MessageReader {
            f.segs = .{std.mem.sliceAsBytes(&f.words)};
            f.reader = try capnp.MessageReader.init(&f.segs, .{});
            return &f.reader;
        }
    };
}

fn rep(comptime byte: u8, comptime n: usize) *const [n]u8 {
    const a: [n]u8 = @splat(byte);
    return &a;
}

fn fixture(comptime bytes: []const u8) Fixture(bytes.len / 8) {
    var f: Fixture(bytes.len / 8) = .{ .words = undefined };
    @memcpy(std.mem.sliceAsBytes(&f.words), bytes);
    return f;
}

fn expectCanonical(comptime bytes: []const u8, want: bool) !void {
    var f = fixture(bytes);
    try testing.expectEqual(want, try (try f.init()).isCanonical(gpa));
}

fn expectCanonicalizesTo(comptime bytes: []const u8, comptime expected: []const u8) !void {
    var f = fixture(bytes);
    const out = try capnp.canonicalize(gpa, (try f.init()).root());
    defer gpa.free(out);
    try testing.expectEqualSlices(u8, expected, out);
}

test "canonicalize yields canonical message" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try conformance.initTestMessage(try mb.initRoot(t.TestAllTypes));
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    const out_segs = [_][]const u8{out};
    var canon = try capnp.MessageReader.init(&out_segs, .{});
    try testing.expect(try canon.isCanonical(gpa));
    try conformance.checkTestMessage(try canon.getRoot(t.TestAllTypes));
}

test "canonicalize succeeds on empty struct" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    _ = try mb.initRoot(t.TestAllTypes);
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    // An empty struct is a zero-sized struct pointer and nothing else.
    try testing.expectEqualSlices(u8, &.{ 0xfc, 0xff, 0xff, 0xff, 0, 0, 0, 0 }, out);
}

test "data word with only its most significant bit set does not get truncated" {
    const seg = comptime "\x00\x00\x00\x00\x02\x00\x00\x00" ++ rep(0x11, 8) ++ rep(0x00, 7) ++ "\x80";
    try expectCanonical(seg, true);
    try expectCanonicalizesTo(seg, seg);
}

test "INLINE_COMPOSITE data word with only its most significant bit set does not get truncated" {
    const seg = comptime "\x00\x00\x00\x00\x00\x00\x01\x00" ++
        "\x01\x00\x00\x00\x17\x00\x00\x00" ++
        "\x04\x00\x00\x00\x02\x00\x00\x00" ++
        rep(0x22, 8) ++
        rep(0x00, 7) ++ "\x80";
    try expectCanonical(seg, true);
    try expectCanonicalizesTo(seg, seg);
}

test "canonical non-null empty struct field" {
    try expectCanonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x04\x00\x00\x00\x01\x00\x00\x00" ++
        "\xfc\xff\xff\xff\x00\x00\x00\x00" ++
        rep(0xee, 8), true);
}

test "for pointers to empty structs, preorder is not canonical" {
    try expectCanonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x04\x00\x00\x00\x01\x00\x00\x00" ++
        "\x04\x00\x00\x00\x00\x00\x00\x00" ++
        rep(0xee, 8), false);
}

test "isCanonical requires pointer preorder" {
    try expectCanonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x08\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        "\x07\x06\x05\x04\x03\x02\x01\x00", false);
}

test "isCanonical requires dense packing" {
    try expectCanonical("\x03\x00\x00\x00\x01\x00\x00\x00" ++
        rep(0x00, 8) ++
        "\x00\x01\x02\x03\x04\x05\x06\x07", false);
}

test "isCanonical rejects multi-segment messages" {
    var far = [_]u64{0x0000_0001_0000_0002};
    var target = [_]u64{ 0x0000_0001_0000_0000, 0x0706050403020100 };
    const segs = [_][]const u8{ std.mem.sliceAsBytes(&far), std.mem.sliceAsBytes(&target) };
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expect(!try mr.isCanonical(gpa));
}

test "isCanonical rejects zero segment messages" {
    var mr = try capnp.MessageReader.init(&.{}, .{});
    try testing.expect(!try mr.isCanonical(gpa));
}

test "isCanonical requires truncation of 0-valued struct fields" {
    try expectCanonical("\x00\x00\x00\x00\x01\x00\x00\x00" ++ rep(0x00, 8), false);
}

test "isCanonical rejects unused trailing words" {
    try expectCanonical("\x00\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        rep(0x00, 8), false);
}

test "isCanonical accepts empty inline composite list of zero-sized structs" {
    try expectCanonical("\x00\x00\x00\x00\x00\x00\x01\x00" ++
        "\x01\x00\x00\x00\x07\x00\x00\x00" ++
        rep(0x00, 8), true);
}

test "isCanonical rejects inline composite list with inaccurate word-length" {
    try expectCanonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x05\x00\x00\x00\x17\x00\x00\x00" ++
        "\x08\x00\x00\x00\x01\x00\x00\x00" ++
        "\x04\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        "\x07\x06\x05\x04\x03\x02\x01\x00", false);
}

test "upgraded lists can be canonicalized" {
    var f = fixture("\x00\x00\x00\x00\x00\x00\x04\x00" ++
        rep(0x00, 24) ++
        "\x01\x00\x00\x00\x33\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x04\x05\x06" ++
        "\x07\x08\x09\x10\x00\x00\x00\x00");
    const mr = try f.init();
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
}

test "isCanonical requires truncation of 0-valued struct fields in all list members" {
    try expectCanonical("\x01\x00\x00\x00\x27\x00\x00\x00" ++
        "\x08\x00\x00\x00\x02\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        rep(0x00, 8) ++
        "\x07\x06\x05\x04\x03\x02\x01\x00" ++
        rep(0x00, 8), false);
}

test "primitive list with nonzero padding" {
    const seg = comptime "\x00\x00\x00\x00\x00\x00\x01\x00" ++ "\x01\x00\x00\x00\x1a\x00\x00\x00";
    try expectCanonical(seg ++ "\x01\x02\x03\x01\x00\x00\x00\x00", false);
    try expectCanonicalizesTo(seg ++ "\x01\x02\x03\x01\x00\x00\x00\x00", seg ++ "\x01\x02\x03\x00\x00\x00\x00\x00");
}

test "bit list with nonzero padding" {
    const seg = comptime "\x00\x00\x00\x00\x00\x00\x01\x00" ++ "\x01\x00\x00\x00\x59\x00\x00\x00";
    try expectCanonical(seg ++ "\xee\x0f\x00\x00\x00\x00\x00\x00", false);
    try expectCanonicalizesTo(seg ++ "\xee\x0f\x00\x00\x00\x00\x00\x00", seg ++ "\xee\x07\x00\x00\x00\x00\x00\x00");
}

test "totalSize counts every word a value takes" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try conformance.initTestMessage(try mb.initRoot(t.TestAllTypes));
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expectEqual(mb.segment(0).len / 8 - 1, try capnp.totalSize(mr.root()));
}
