//! Conformance with the C++ reference implementation, using its own test
//! schema and canonical messages from capnproto v1.1.0
//! (c++/src/capnp/test.capnp and testdata/). The init and check functions
//! port genericInitTestMessage and genericCheckTestMessage from
//! c++/src/capnp/test-util.c++.

const std = @import("std");
const testing = std.testing;
const capnp = @import("capnp");
const t = @import("gen/test.capnp.zig");

const gpa = testing.allocator;
const binary = @embedFile("conformance/testdata/binary");
const segmented = @embedFile("conformance/testdata/segmented");
const flat = @embedFile("conformance/testdata/flat");
const packed_bytes = @embedFile("conformance/testdata/packed");
const segmented_packed = @embedFile("conformance/testdata/segmented-packed");
const packedflat = @embedFile("conformance/testdata/packedflat");

fn fill(list: anytype, values: anytype) void {
    for (values, 0..) |v, i| list.set(@intCast(i), v);
}

fn fill_text(list: anytype, values: []const []const u8) !void {
    for (values, 0..) |v, i| try list.set(@intCast(i), v);
}

pub fn init_test_message(b: t.TestAllTypes.Builder) !void {
    b.set_bool_field(true);
    b.set_int8_field(-123);
    b.set_int16_field(-12345);
    b.set_int32_field(-12345678);
    b.set_int64_field(-123456789012345);
    b.set_u_int8_field(234);
    b.set_u_int16_field(45678);
    b.set_u_int32_field(3456789012);
    b.set_u_int64_field(12345678901234567890);
    b.set_float32_field(1234.5);
    b.set_float64_field(-123e45);
    try b.set_text_field("foo");
    try b.set_data_field("bar");
    {
        const s = try b.init_struct_field();
        s.set_bool_field(true);
        s.set_int8_field(-12);
        s.set_int16_field(3456);
        s.set_int32_field(-78901234);
        s.set_int64_field(56789012345678);
        s.set_u_int8_field(90);
        s.set_u_int16_field(1234);
        s.set_u_int32_field(56789012);
        s.set_u_int64_field(345678901234567890);
        s.set_float32_field(-1.25e-10);
        s.set_float64_field(345);
        try s.set_text_field("baz");
        try s.set_data_field("qux");
        {
            const ss = try s.init_struct_field();
            try ss.set_text_field("nested");
            try (try ss.init_struct_field()).set_text_field("really nested");
        }
        s.set_enum_field(.baz);
        _ = try s.init_void_list(3);
        fill(try s.init_bool_list(5), [_]bool{ false, true, false, true, true });
        fill(try s.init_int8_list(4), [_]i8{ 12, -34, -0x80, 0x7f });
        fill(try s.init_int16_list(4), [_]i16{ 1234, -5678, -0x8000, 0x7fff });
        fill(try s.init_int32_list(4), [_]i32{ 12345678, -90123456, -0x80000000, 0x7fffffff });
        fill(try s.init_int64_list(4), [_]i64{ 123456789012345, -678901234567890, std.math.minInt(i64), std.math.maxInt(i64) });
        fill(try s.init_u_int8_list(4), [_]u8{ 12, 34, 0, 0xff });
        fill(try s.init_u_int16_list(4), [_]u16{ 1234, 5678, 0, 0xffff });
        fill(try s.init_u_int32_list(4), [_]u32{ 12345678, 90123456, 0, 0xffffffff });
        fill(try s.init_u_int64_list(4), [_]u64{ 123456789012345, 678901234567890, 0, 0xffffffffffffffff });
        fill(try s.init_float32_list(6), [_]f32{ 0, 1234567, 1e37, -1e37, 1e-37, -1e-37 });
        fill(try s.init_float64_list(6), [_]f64{ 0, 123456789012345, 1e306, -1e306, 1e-306, -1e-306 });
        try fill_text(try s.init_text_list(3), &.{ "quux", "corge", "grault" });
        try fill_text(try s.init_data_list(3), &.{ "garply", "waldo", "fred" });
        const l = try s.init_struct_list(3);
        try l.get(0).set_text_field("x structlist 1");
        try l.get(1).set_text_field("x structlist 2");
        try l.get(2).set_text_field("x structlist 3");
        fill(try s.init_enum_list(3), [_]t.TestEnum{ .qux, .bar, .grault });
    }
    b.set_enum_field(.corge);
    _ = try b.init_void_list(6);
    fill(try b.init_bool_list(4), [_]bool{ true, false, false, true });
    fill(try b.init_int8_list(2), [_]i8{ 111, -111 });
    fill(try b.init_int16_list(2), [_]i16{ 11111, -11111 });
    fill(try b.init_int32_list(2), [_]i32{ 111111111, -111111111 });
    fill(try b.init_int64_list(2), [_]i64{ 1111111111111111111, -1111111111111111111 });
    fill(try b.init_u_int8_list(2), [_]u8{ 111, 222 });
    fill(try b.init_u_int16_list(2), [_]u16{ 33333, 44444 });
    fill(try b.init_u_int32_list(1), [_]u32{3333333333});
    fill(try b.init_u_int64_list(1), [_]u64{11111111111111111111});
    fill(try b.init_float32_list(4), [_]f32{ 5555.5, std.math.inf(f32), -std.math.inf(f32), std.math.nan(f32) });
    fill(try b.init_float64_list(4), [_]f64{ 7777.75, std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64) });
    try fill_text(try b.init_text_list(3), &.{ "plugh", "xyzzy", "thud" });
    try fill_text(try b.init_data_list(3), &.{ "oops", "exhausted", "rfc3092" });
    const l = try b.init_struct_list(3);
    try l.get(0).set_text_field("structlist 1");
    try l.get(1).set_text_field("structlist 2");
    try l.get(2).set_text_field("structlist 3");
    fill(try b.init_enum_list(2), [_]t.TestEnum{ .foo, .garply });
}

fn expect_list(list: anytype, expected: anytype) !void {
    try testing.expectEqual(expected.len, list.len());
    for (expected, 0..) |want, i| {
        const got = list.get(@intCast(i));
        switch (@typeInfo(@TypeOf(got))) {
            .error_union => try testing.expectEqualStrings(want, try got),
            .float => if (std.math.isNan(want)) try testing.expect(std.math.isNan(got)) else try testing.expectEqual(want, got),
            else => try testing.expectEqual(want, got),
        }
    }
}

/// Checks a reader or builder of TestAllTypes or TestDefaults.
pub fn check_test_message(r: anytype) !void {
    try testing.expect(r.get_bool_field());
    try testing.expectEqual(-123, r.get_int8_field());
    try testing.expectEqual(-12345, r.get_int16_field());
    try testing.expectEqual(-12345678, r.get_int32_field());
    try testing.expectEqual(-123456789012345, r.get_int64_field());
    try testing.expectEqual(234, r.get_u_int8_field());
    try testing.expectEqual(45678, r.get_u_int16_field());
    try testing.expectEqual(3456789012, r.get_u_int32_field());
    try testing.expectEqual(12345678901234567890, r.get_u_int64_field());
    try testing.expectEqual(1234.5, r.get_float32_field());
    try testing.expectEqual(-123e45, r.get_float64_field());
    try testing.expectEqualStrings("foo", try r.get_text_field());
    try testing.expectEqualStrings("bar", try r.get_data_field());
    {
        const s = try r.get_struct_field();
        try testing.expect(s.get_bool_field());
        try testing.expectEqual(-12, s.get_int8_field());
        try testing.expectEqual(3456, s.get_int16_field());
        try testing.expectEqual(-78901234, s.get_int32_field());
        try testing.expectEqual(56789012345678, s.get_int64_field());
        try testing.expectEqual(90, s.get_u_int8_field());
        try testing.expectEqual(1234, s.get_u_int16_field());
        try testing.expectEqual(56789012, s.get_u_int32_field());
        try testing.expectEqual(345678901234567890, s.get_u_int64_field());
        try testing.expectEqual(-1.25e-10, s.get_float32_field());
        try testing.expectEqual(345, s.get_float64_field());
        try testing.expectEqualStrings("baz", try s.get_text_field());
        try testing.expectEqualStrings("qux", try s.get_data_field());
        const ss = try s.get_struct_field();
        try testing.expectEqualStrings("nested", try ss.get_text_field());
        try testing.expectEqualStrings("really nested", try (try ss.get_struct_field()).get_text_field());
        try testing.expectEqual(t.TestEnum.baz, s.get_enum_field());
        try testing.expectEqual(3, (try s.get_void_list()).len());
        try expect_list(try s.get_bool_list(), [_]bool{ false, true, false, true, true });
        try expect_list(try s.get_int8_list(), [_]i8{ 12, -34, -0x80, 0x7f });
        try expect_list(try s.get_int16_list(), [_]i16{ 1234, -5678, -0x8000, 0x7fff });
        try expect_list(try s.get_int32_list(), [_]i32{ 12345678, -90123456, -0x80000000, 0x7fffffff });
        try expect_list(try s.get_int64_list(), [_]i64{ 123456789012345, -678901234567890, std.math.minInt(i64), std.math.maxInt(i64) });
        try expect_list(try s.get_u_int8_list(), [_]u8{ 12, 34, 0, 0xff });
        try expect_list(try s.get_u_int16_list(), [_]u16{ 1234, 5678, 0, 0xffff });
        try expect_list(try s.get_u_int32_list(), [_]u32{ 12345678, 90123456, 0, 0xffffffff });
        try expect_list(try s.get_u_int64_list(), [_]u64{ 123456789012345, 678901234567890, 0, 0xffffffffffffffff });
        try expect_list(try s.get_float32_list(), [_]f32{ 0, 1234567, 1e37, -1e37, 1e-37, -1e-37 });
        try expect_list(try s.get_float64_list(), [_]f64{ 0, 123456789012345, 1e306, -1e306, 1e-306, -1e-306 });
        try expect_list(try s.get_text_list(), [_][]const u8{ "quux", "corge", "grault" });
        try expect_list(try s.get_data_list(), [_][]const u8{ "garply", "waldo", "fred" });
        const l = try s.get_struct_list();
        try testing.expectEqual(3, l.len());
        try testing.expectEqualStrings("x structlist 1", try l.get(0).get_text_field());
        try testing.expectEqualStrings("x structlist 2", try l.get(1).get_text_field());
        try testing.expectEqualStrings("x structlist 3", try l.get(2).get_text_field());
        try expect_list(try s.get_enum_list(), [_]t.TestEnum{ .qux, .bar, .grault });
    }
    try testing.expectEqual(t.TestEnum.corge, r.get_enum_field());
    try testing.expectEqual(6, (try r.get_void_list()).len());
    try expect_list(try r.get_bool_list(), [_]bool{ true, false, false, true });
    try expect_list(try r.get_int8_list(), [_]i8{ 111, -111 });
    try expect_list(try r.get_int16_list(), [_]i16{ 11111, -11111 });
    try expect_list(try r.get_int32_list(), [_]i32{ 111111111, -111111111 });
    try expect_list(try r.get_int64_list(), [_]i64{ 1111111111111111111, -1111111111111111111 });
    try expect_list(try r.get_u_int8_list(), [_]u8{ 111, 222 });
    try expect_list(try r.get_u_int16_list(), [_]u16{ 33333, 44444 });
    try expect_list(try r.get_u_int32_list(), [_]u32{3333333333});
    try expect_list(try r.get_u_int64_list(), [_]u64{11111111111111111111});
    try expect_list(try r.get_float32_list(), [_]f32{ 5555.5, std.math.inf(f32), -std.math.inf(f32), std.math.nan(f32) });
    try expect_list(try r.get_float64_list(), [_]f64{ 7777.75, std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64) });
    try expect_list(try r.get_text_list(), [_][]const u8{ "plugh", "xyzzy", "thud" });
    try expect_list(try r.get_data_list(), [_][]const u8{ "oops", "exhausted", "rfc3092" });
    const l = try r.get_struct_list();
    try testing.expectEqual(3, l.len());
    try testing.expectEqualStrings("structlist 1", try l.get(0).get_text_field());
    try testing.expectEqualStrings("structlist 2", try l.get(1).get_text_field());
    try testing.expectEqualStrings("structlist 3", try l.get(2).get_text_field());
    try expect_list(try r.get_enum_list(), [_]t.TestEnum{ .foo, .garply });
}

fn read_framed(bytes: []const u8) !capnp.Message {
    var r: std.Io.Reader = .fixed(bytes);
    return capnp.read_message(gpa, &r, .{});
}

fn frame(mb: *capnp.MessageBuilder) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    try capnp.write_message(&out.writer, mb);
    return out.toOwnedSlice();
}

test "reads the reference message: binary, segmented, and flat" {
    for ([_][]const u8{ binary, segmented }) |bytes| {
        var msg = try read_framed(bytes);
        defer msg.deinit();
        try check_test_message(try msg.get_root(t.TestAllTypes));
    }
    const words = try gpa.alignedAlloc(u8, .@"8", flat.len);
    defer gpa.free(words);
    @memcpy(words, flat);
    const segs = [_][]const u8{words};
    var mr = try capnp.MessageReader.init(&segs, .{});
    try check_test_message(try mr.get_root(t.TestAllTypes));
}

test "writes the reference message byte for byte" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try init_test_message(try mb.init_root(t.TestAllTypes));
    try check_test_message(try mb.get_root(t.TestAllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    try testing.expectEqualSlices(u8, binary, bytes);
}

test "a deep copy of the reference message is byte for byte the same" {
    var msg = try read_framed(segmented);
    defer msg.deinit();
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try mb.set_root(t.TestAllTypes, try msg.get_root(t.TestAllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    try testing.expectEqualSlices(u8, binary, bytes);
}

test "reads the packed reference messages: packed, segmented-packed, and packedflat" {
    for ([_][]const u8{ packed_bytes, segmented_packed }) |bytes| {
        // One byte at a time, so runs straddle reads.
        var buf: [1]u8 = undefined;
        var r: testing.Reader = .init(&buf, &.{.{ .buffer = bytes }});
        r.artificial_limit = .limited(1);
        var msg = try capnp.read_packed_message(gpa, &r.interface, .{});
        defer msg.deinit();
        try check_test_message(try msg.get_root(t.TestAllTypes));
    }
    const words = try gpa.alignedAlloc(u8, .@"8", flat.len);
    defer gpa.free(words);
    var r: std.Io.Reader = .fixed(packedflat);
    try capnp.unpack(&r, words);
    try testing.expectEqualSlices(u8, flat, words);
}

test "writes the packed reference message byte for byte" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try init_test_message(try mb.init_root(t.TestAllTypes));
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try capnp.write_packed_message(&out.writer, &mb);
    try testing.expectEqualSlices(u8, packed_bytes, out.written());
    var flat_out: std.Io.Writer.Allocating = .init(gpa);
    defer flat_out.deinit();
    try capnp.pack(&flat_out.writer, mb.segment(0));
    try testing.expectEqualSlices(u8, packedflat, flat_out.written());
}

test "packed: hostile runs stop at the message's end" {
    // A table for one one-word segment, then a zero word that claims 255
    // more zero words.
    const bytes = [_]u8{ 0x10, 0x01, 0x00, 0xff };
    var r: std.Io.Reader = .fixed(&bytes);
    try testing.expectError(error.InvalidPackedInput, capnp.read_packed_message(gpa, &r, .{}));
}

test "packed: random corruption never crashes" {
    const copy = try gpa.dupe(u8, packed_bytes);
    defer gpa.free(copy);
    var prng = std.Random.DefaultPrng.init(0x9ac);
    const rand = prng.random();
    for (0..20_000) |_| {
        @memcpy(copy, packed_bytes);
        for (0..rand.intRangeAtMost(usize, 1, 4)) |_| copy[rand.uintLessThan(usize, copy.len)] = rand.int(u8);
        var r: std.Io.Reader = .fixed(copy);
        var msg = capnp.read_packed_message(gpa, &r, .{ .traversal_limit_words = 1 << 16 }) catch continue;
        defer msg.deinit();
        // Read everything without checking values, which corruption changes.
        _ = capnp.total_size(msg.reader.root()) catch {};
    }
}

test "TestDefaults: schema defaults equal the reference message" {
    try check_test_message(t.TestDefaults.Reader{ ._r = .{} });
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try check_test_message(try mb.init_root(t.TestDefaults));
}

test "writes segmented messages for the C++ decoder" {
    // test/run.sh decodes these with `capnp decode` and compares the text to
    // testdata/short.txt.
    const io = testing.io;
    try std.Io.Dir.cwd().createDirPath(io, "zig-out/conformance");
    for ([_]u32{ 1, 3, 1024 }, 0..) |words, i| {
        var mb = try capnp.MessageBuilder.init(gpa);
        defer mb.deinit();
        mb.arena.next_size = words;
        mb.arena.grow = false;
        try init_test_message(try mb.init_root(t.TestAllTypes));
        const bytes = try frame(&mb);
        defer gpa.free(bytes);
        var name: [64]u8 = undefined;
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&name, "zig-out/conformance/{d}.bin", .{i}), .data = bytes });
    }
}

test "everything generated from test.capnp compiles" {
    @setEvalBranchQuota(1_000_000);
    ref_all(t);
}

fn ref_all(comptime T: type) void {
    inline for (comptime std.meta.declarations(T)) |name| {
        const v = @field(T, name);
        if (@TypeOf(v) != type) {
            _ = &v;
        } else switch (@typeInfo(v)) {
            .@"struct", .@"enum" => ref_all(v),
            else => {},
        }
    }
}

test {
    _ = @import("encoding.zig");
}

test {
    _ = @import("canonical.zig");
}

test "initializing a group resets its union, as C++ does" {
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    const root = try mb.init_root(t.TestUnion);
    try root.get_union0().set_u0f0sp("abc");
    try testing.expectEqual(.u0f0sp, root.get_union0().which());
    // C++'s initUnion0() zeroes every slot of the group, its discriminant
    // included: the union holds its first member again.
    const group = root.init_union0();
    try testing.expectEqual(0, @backingInt(group.which()));
}

// the canonical size of a struct list is the largest element's, not
// the last one's: a pointer only the first element has must survive.
test "canonicalize keeps a pointer only an early list element has" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.init_root(t.TestAllTypes);
    const l = try root.init_struct_list(2);
    try l.get(0).set_text_field("kept");
    l.get(1).set_int32_field(7);
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    const out_segs = [_][]const u8{out};
    var canon = try capnp.MessageReader.init(&out_segs, .{});
    const r = try canon.get_root(t.TestAllTypes);
    const rl = try r.get_struct_list();
    try testing.expectEqualStrings("kept", try rl.get(0).get_text_field());
    try testing.expectEqual(7, rl.get(1).get_int32_field());
}

// encoding-test.c++ SetListToEmpty: a list set from an empty reader keeps
// the field's element size, so it reads back as the field's type.
test "a list field set from an empty list reads back" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.init_root(t.TestAllTypes);
    const empty: t.TestAllTypes.Reader = .{ ._r = .{} };
    try root.set_void_list(try empty.get_void_list());
    try root.set_bool_list(try empty.get_bool_list());
    try root.set_u_int8_list(try empty.get_u_int8_list());
    try root.set_int32_list(try empty.get_int32_list());
    try root.set_float64_list(try empty.get_float64_list());
    try root.set_text_list(try empty.get_text_list());
    try root.set_data_list(try empty.get_data_list());
    try root.set_struct_list(try empty.get_struct_list());
    const segments = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segments, .{});
    const r = try mr.get_root(t.TestAllTypes);
    try testing.expectEqual(0, (try r.get_void_list()).len());
    try testing.expectEqual(0, (try r.get_bool_list()).len());
    try testing.expectEqual(0, (try r.get_u_int8_list()).len());
    try testing.expectEqual(0, (try r.get_int32_list()).len());
    try testing.expectEqual(0, (try r.get_float64_list()).len());
    try testing.expectEqual(0, (try r.get_text_list()).len());
    try testing.expectEqual(0, (try r.get_data_list()).len());
    try testing.expectEqual(0, (try r.get_struct_list()).len());
}

// capnpc-c++ starts each union member's hasX() with
// `if (which() != X) return false;`: the member that shares its pointer
// slot does not make it present.
test "has_ is false for an inactive union member" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.init_root(t.TestUnion);
    try root.get_union0().set_u0f1sp("hi");
    const b = root.get_union0();
    try testing.expect(!b.has_u0f0sp());
    try testing.expect(b.has_u0f1sp());
    const segments = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segments, .{});
    const r = (try mr.get_root(t.TestUnion)).get_union0();
    try testing.expect(!r.has_u0f0sp());
    try testing.expect(r.has_u0f1sp());
}
