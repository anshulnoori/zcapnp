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

fn expect_canonical(comptime bytes: []const u8, want: bool) !void {
    var f = fixture(bytes);
    try testing.expectEqual(want, try (try f.init()).is_canonical(gpa));
}

fn expect_canonicalizes_to(comptime bytes: []const u8, comptime expected: []const u8) !void {
    var f = fixture(bytes);
    const out = try capnp.canonicalize(gpa, (try f.init()).root());
    defer gpa.free(out);
    try testing.expectEqualSlices(u8, expected, out);
}

test "canonicalize yields canonical message" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try conformance.init_test_message(try mb.init_root(t.TestAllTypes));
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    const out_segs = [_][]const u8{out};
    var canon = try capnp.MessageReader.init(&out_segs, .{});
    try testing.expect(try canon.is_canonical(gpa));
    try conformance.check_test_message(try canon.get_root(t.TestAllTypes));
}

test "canonicalize succeeds on empty struct" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    _ = try mb.init_root(t.TestAllTypes);
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    // An empty struct is a zero-sized struct pointer and nothing else.
    try testing.expectEqualSlices(u8, &.{ 0xfc, 0xff, 0xff, 0xff, 0, 0, 0, 0 }, out);
}

test "data word with only its most significant bit set does not get truncated" {
    const seg = comptime "\x00\x00\x00\x00\x02\x00\x00\x00" ++ rep(0x11, 8) ++ rep(0x00, 7) ++ "\x80";
    try expect_canonical(seg, true);
    try expect_canonicalizes_to(seg, seg);
}

test "INLINE_COMPOSITE data word with only its most significant bit set does not get truncated" {
    const seg = comptime "\x00\x00\x00\x00\x00\x00\x01\x00" ++
        "\x01\x00\x00\x00\x17\x00\x00\x00" ++
        "\x04\x00\x00\x00\x02\x00\x00\x00" ++
        rep(0x22, 8) ++
        rep(0x00, 7) ++ "\x80";
    try expect_canonical(seg, true);
    try expect_canonicalizes_to(seg, seg);
}

test "canonical non-null empty struct field" {
    try expect_canonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x04\x00\x00\x00\x01\x00\x00\x00" ++
        "\xfc\xff\xff\xff\x00\x00\x00\x00" ++
        rep(0xee, 8), true);
}

test "for pointers to empty structs, preorder is not canonical" {
    try expect_canonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x04\x00\x00\x00\x01\x00\x00\x00" ++
        "\x04\x00\x00\x00\x00\x00\x00\x00" ++
        rep(0xee, 8), false);
}

test "is_canonical requires pointer preorder" {
    try expect_canonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
        "\x08\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        "\x07\x06\x05\x04\x03\x02\x01\x00", false);
}

test "is_canonical requires dense packing" {
    try expect_canonical("\x03\x00\x00\x00\x01\x00\x00\x00" ++
        rep(0x00, 8) ++
        "\x00\x01\x02\x03\x04\x05\x06\x07", false);
}

test "is_canonical rejects multi-segment messages" {
    var far = [_]u64{0x0000_0001_0000_0002};
    var target = [_]u64{ 0x0000_0001_0000_0000, 0x0706050403020100 };
    const segs = [_][]const u8{ std.mem.sliceAsBytes(&far), std.mem.sliceAsBytes(&target) };
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expect(!try mr.is_canonical(gpa));
}

test "is_canonical rejects zero segment messages" {
    var mr = try capnp.MessageReader.init(&.{}, .{});
    try testing.expect(!try mr.is_canonical(gpa));
}

test "is_canonical requires truncation of 0-valued struct fields" {
    try expect_canonical("\x00\x00\x00\x00\x01\x00\x00\x00" ++ rep(0x00, 8), false);
}

test "is_canonical rejects unused trailing words" {
    try expect_canonical("\x00\x00\x00\x00\x01\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        rep(0x00, 8), false);
}

test "is_canonical accepts empty inline composite list of zero-sized structs" {
    try expect_canonical("\x00\x00\x00\x00\x00\x00\x01\x00" ++
        "\x01\x00\x00\x00\x07\x00\x00\x00" ++
        rep(0x00, 8), true);
}

test "is_canonical rejects inline composite list with inaccurate word-length" {
    try expect_canonical("\x00\x00\x00\x00\x00\x00\x02\x00" ++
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

test "is_canonical requires truncation of 0-valued struct fields in all list members" {
    try expect_canonical("\x01\x00\x00\x00\x27\x00\x00\x00" ++
        "\x08\x00\x00\x00\x02\x00\x00\x00" ++
        "\x00\x01\x02\x03\x04\x05\x06\x07" ++
        rep(0x00, 8) ++
        "\x07\x06\x05\x04\x03\x02\x01\x00" ++
        rep(0x00, 8), false);
}

test "primitive list with nonzero padding" {
    const seg = comptime "\x00\x00\x00\x00\x00\x00\x01\x00" ++ "\x01\x00\x00\x00\x1a\x00\x00\x00";
    try expect_canonical(seg ++ "\x01\x02\x03\x01\x00\x00\x00\x00", false);
    try expect_canonicalizes_to(seg ++ "\x01\x02\x03\x01\x00\x00\x00\x00", seg ++ "\x01\x02\x03\x00\x00\x00\x00\x00");
}

test "bit list with nonzero padding" {
    const seg = comptime "\x00\x00\x00\x00\x00\x00\x01\x00" ++ "\x01\x00\x00\x00\x59\x00\x00\x00";
    try expect_canonical(seg ++ "\xee\x0f\x00\x00\x00\x00\x00\x00", false);
    try expect_canonicalizes_to(seg ++ "\xee\x0f\x00\x00\x00\x00\x00\x00", seg ++ "\xee\x07\x00\x00\x00\x00\x00\x00");
}

test "total_size counts every word a value takes" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try conformance.init_test_message(try mb.init_root(t.TestAllTypes));
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expectEqual(mb.segment(0).len / 8 - 1, try capnp.total_size(mr.root()));
}

// Far pointers resolve to what they land on: the value counts the same
// across many segments as in one.
test "total_size follows far pointers" {
    var one = try capnp.MessageBuilder.init(gpa);
    defer one.deinit();
    try conformance.init_test_message(try one.init_root(t.TestAllTypes));
    var many = try capnp.MessageBuilder.init(gpa);
    defer many.deinit();
    many.arena.next_size = 1;
    many.arena.grow = false;
    try conformance.init_test_message(try many.init_root(t.TestAllTypes));
    try testing.expect(many.segment_count() > 50);
    var segs: [capnp.max_segments][]const u8 = undefined;
    for (0..many.segment_count()) |i| segs[i] = many.segment(@intCast(i));
    var mr = try capnp.MessageReader.init(segs[0..many.segment_count()], .{});
    try testing.expectEqual(one.segment(0).len / 8 - 1, try capnp.total_size(mr.root()));
}
