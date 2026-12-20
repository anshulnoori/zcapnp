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

fn fillText(list: anytype, values: []const []const u8) !void {
    for (values, 0..) |v, i| try list.set(@intCast(i), v);
}

pub fn initTestMessage(b: t.TestAllTypes.Builder) !void {
    b.setBoolField(true);
    b.setInt8Field(-123);
    b.setInt16Field(-12345);
    b.setInt32Field(-12345678);
    b.setInt64Field(-123456789012345);
    b.setUInt8Field(234);
    b.setUInt16Field(45678);
    b.setUInt32Field(3456789012);
    b.setUInt64Field(12345678901234567890);
    b.setFloat32Field(1234.5);
    b.setFloat64Field(-123e45);
    try b.setTextField("foo");
    try b.setDataField("bar");
    {
        const s = try b.initStructField();
        s.setBoolField(true);
        s.setInt8Field(-12);
        s.setInt16Field(3456);
        s.setInt32Field(-78901234);
        s.setInt64Field(56789012345678);
        s.setUInt8Field(90);
        s.setUInt16Field(1234);
        s.setUInt32Field(56789012);
        s.setUInt64Field(345678901234567890);
        s.setFloat32Field(-1.25e-10);
        s.setFloat64Field(345);
        try s.setTextField("baz");
        try s.setDataField("qux");
        {
            const ss = try s.initStructField();
            try ss.setTextField("nested");
            try (try ss.initStructField()).setTextField("really nested");
        }
        s.setEnumField(.baz);
        _ = try s.initVoidList(3);
        fill(try s.initBoolList(5), [_]bool{ false, true, false, true, true });
        fill(try s.initInt8List(4), [_]i8{ 12, -34, -0x80, 0x7f });
        fill(try s.initInt16List(4), [_]i16{ 1234, -5678, -0x8000, 0x7fff });
        fill(try s.initInt32List(4), [_]i32{ 12345678, -90123456, -0x80000000, 0x7fffffff });
        fill(try s.initInt64List(4), [_]i64{ 123456789012345, -678901234567890, std.math.minInt(i64), std.math.maxInt(i64) });
        fill(try s.initUInt8List(4), [_]u8{ 12, 34, 0, 0xff });
        fill(try s.initUInt16List(4), [_]u16{ 1234, 5678, 0, 0xffff });
        fill(try s.initUInt32List(4), [_]u32{ 12345678, 90123456, 0, 0xffffffff });
        fill(try s.initUInt64List(4), [_]u64{ 123456789012345, 678901234567890, 0, 0xffffffffffffffff });
        fill(try s.initFloat32List(6), [_]f32{ 0, 1234567, 1e37, -1e37, 1e-37, -1e-37 });
        fill(try s.initFloat64List(6), [_]f64{ 0, 123456789012345, 1e306, -1e306, 1e-306, -1e-306 });
        try fillText(try s.initTextList(3), &.{ "quux", "corge", "grault" });
        try fillText(try s.initDataList(3), &.{ "garply", "waldo", "fred" });
        const l = try s.initStructList(3);
        try l.get(0).setTextField("x structlist 1");
        try l.get(1).setTextField("x structlist 2");
        try l.get(2).setTextField("x structlist 3");
        fill(try s.initEnumList(3), [_]t.TestEnum{ .qux, .bar, .grault });
    }
    b.setEnumField(.corge);
    _ = try b.initVoidList(6);
    fill(try b.initBoolList(4), [_]bool{ true, false, false, true });
    fill(try b.initInt8List(2), [_]i8{ 111, -111 });
    fill(try b.initInt16List(2), [_]i16{ 11111, -11111 });
    fill(try b.initInt32List(2), [_]i32{ 111111111, -111111111 });
    fill(try b.initInt64List(2), [_]i64{ 1111111111111111111, -1111111111111111111 });
    fill(try b.initUInt8List(2), [_]u8{ 111, 222 });
    fill(try b.initUInt16List(2), [_]u16{ 33333, 44444 });
    fill(try b.initUInt32List(1), [_]u32{3333333333});
    fill(try b.initUInt64List(1), [_]u64{11111111111111111111});
    fill(try b.initFloat32List(4), [_]f32{ 5555.5, std.math.inf(f32), -std.math.inf(f32), std.math.nan(f32) });
    fill(try b.initFloat64List(4), [_]f64{ 7777.75, std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64) });
    try fillText(try b.initTextList(3), &.{ "plugh", "xyzzy", "thud" });
    try fillText(try b.initDataList(3), &.{ "oops", "exhausted", "rfc3092" });
    const l = try b.initStructList(3);
    try l.get(0).setTextField("structlist 1");
    try l.get(1).setTextField("structlist 2");
    try l.get(2).setTextField("structlist 3");
    fill(try b.initEnumList(2), [_]t.TestEnum{ .foo, .garply });
}

fn expectList(list: anytype, expected: anytype) !void {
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
pub fn checkTestMessage(r: anytype) !void {
    try testing.expect(r.getBoolField());
    try testing.expectEqual(-123, r.getInt8Field());
    try testing.expectEqual(-12345, r.getInt16Field());
    try testing.expectEqual(-12345678, r.getInt32Field());
    try testing.expectEqual(-123456789012345, r.getInt64Field());
    try testing.expectEqual(234, r.getUInt8Field());
    try testing.expectEqual(45678, r.getUInt16Field());
    try testing.expectEqual(3456789012, r.getUInt32Field());
    try testing.expectEqual(12345678901234567890, r.getUInt64Field());
    try testing.expectEqual(1234.5, r.getFloat32Field());
    try testing.expectEqual(-123e45, r.getFloat64Field());
    try testing.expectEqualStrings("foo", try r.getTextField());
    try testing.expectEqualStrings("bar", try r.getDataField());
    {
        const s = try r.getStructField();
        try testing.expect(s.getBoolField());
        try testing.expectEqual(-12, s.getInt8Field());
        try testing.expectEqual(3456, s.getInt16Field());
        try testing.expectEqual(-78901234, s.getInt32Field());
        try testing.expectEqual(56789012345678, s.getInt64Field());
        try testing.expectEqual(90, s.getUInt8Field());
        try testing.expectEqual(1234, s.getUInt16Field());
        try testing.expectEqual(56789012, s.getUInt32Field());
        try testing.expectEqual(345678901234567890, s.getUInt64Field());
        try testing.expectEqual(-1.25e-10, s.getFloat32Field());
        try testing.expectEqual(345, s.getFloat64Field());
        try testing.expectEqualStrings("baz", try s.getTextField());
        try testing.expectEqualStrings("qux", try s.getDataField());
        const ss = try s.getStructField();
        try testing.expectEqualStrings("nested", try ss.getTextField());
        try testing.expectEqualStrings("really nested", try (try ss.getStructField()).getTextField());
        try testing.expectEqual(t.TestEnum.baz, s.getEnumField());
        try testing.expectEqual(3, (try s.getVoidList()).len());
        try expectList(try s.getBoolList(), [_]bool{ false, true, false, true, true });
        try expectList(try s.getInt8List(), [_]i8{ 12, -34, -0x80, 0x7f });
        try expectList(try s.getInt16List(), [_]i16{ 1234, -5678, -0x8000, 0x7fff });
        try expectList(try s.getInt32List(), [_]i32{ 12345678, -90123456, -0x80000000, 0x7fffffff });
        try expectList(try s.getInt64List(), [_]i64{ 123456789012345, -678901234567890, std.math.minInt(i64), std.math.maxInt(i64) });
        try expectList(try s.getUInt8List(), [_]u8{ 12, 34, 0, 0xff });
        try expectList(try s.getUInt16List(), [_]u16{ 1234, 5678, 0, 0xffff });
        try expectList(try s.getUInt32List(), [_]u32{ 12345678, 90123456, 0, 0xffffffff });
        try expectList(try s.getUInt64List(), [_]u64{ 123456789012345, 678901234567890, 0, 0xffffffffffffffff });
        try expectList(try s.getFloat32List(), [_]f32{ 0, 1234567, 1e37, -1e37, 1e-37, -1e-37 });
        try expectList(try s.getFloat64List(), [_]f64{ 0, 123456789012345, 1e306, -1e306, 1e-306, -1e-306 });
        try expectList(try s.getTextList(), [_][]const u8{ "quux", "corge", "grault" });
        try expectList(try s.getDataList(), [_][]const u8{ "garply", "waldo", "fred" });
        const l = try s.getStructList();
        try testing.expectEqual(3, l.len());
        try testing.expectEqualStrings("x structlist 1", try l.get(0).getTextField());
        try testing.expectEqualStrings("x structlist 2", try l.get(1).getTextField());
        try testing.expectEqualStrings("x structlist 3", try l.get(2).getTextField());
        try expectList(try s.getEnumList(), [_]t.TestEnum{ .qux, .bar, .grault });
    }
    try testing.expectEqual(t.TestEnum.corge, r.getEnumField());
    try testing.expectEqual(6, (try r.getVoidList()).len());
    try expectList(try r.getBoolList(), [_]bool{ true, false, false, true });
    try expectList(try r.getInt8List(), [_]i8{ 111, -111 });
    try expectList(try r.getInt16List(), [_]i16{ 11111, -11111 });
    try expectList(try r.getInt32List(), [_]i32{ 111111111, -111111111 });
    try expectList(try r.getInt64List(), [_]i64{ 1111111111111111111, -1111111111111111111 });
    try expectList(try r.getUInt8List(), [_]u8{ 111, 222 });
    try expectList(try r.getUInt16List(), [_]u16{ 33333, 44444 });
    try expectList(try r.getUInt32List(), [_]u32{3333333333});
    try expectList(try r.getUInt64List(), [_]u64{11111111111111111111});
    try expectList(try r.getFloat32List(), [_]f32{ 5555.5, std.math.inf(f32), -std.math.inf(f32), std.math.nan(f32) });
    try expectList(try r.getFloat64List(), [_]f64{ 7777.75, std.math.inf(f64), -std.math.inf(f64), std.math.nan(f64) });
    try expectList(try r.getTextList(), [_][]const u8{ "plugh", "xyzzy", "thud" });
    try expectList(try r.getDataList(), [_][]const u8{ "oops", "exhausted", "rfc3092" });
    const l = try r.getStructList();
    try testing.expectEqual(3, l.len());
    try testing.expectEqualStrings("structlist 1", try l.get(0).getTextField());
    try testing.expectEqualStrings("structlist 2", try l.get(1).getTextField());
    try testing.expectEqualStrings("structlist 3", try l.get(2).getTextField());
    try expectList(try r.getEnumList(), [_]t.TestEnum{ .foo, .garply });
}

fn readFramed(bytes: []const u8) !capnp.Message {
    var r: std.Io.Reader = .fixed(bytes);
    return capnp.readMessage(gpa, &r, .{});
}

fn frame(mb: *capnp.MessageBuilder) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    try capnp.writeMessage(&out.writer, mb);
    return out.toOwnedSlice();
}

test "reads the reference message: binary, segmented, and flat" {
    for ([_][]const u8{ binary, segmented }) |bytes| {
        var msg = try readFramed(bytes);
        defer msg.deinit();
        try checkTestMessage(try msg.getRoot(t.TestAllTypes));
    }
    const words = try gpa.alignedAlloc(u8, .@"8", flat.len);
    defer gpa.free(words);
    @memcpy(words, flat);
    const segs = [_][]const u8{words};
    var mr = try capnp.MessageReader.init(&segs, .{});
    try checkTestMessage(try mr.getRoot(t.TestAllTypes));
}

test "writes the reference message byte for byte" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try initTestMessage(try mb.initRoot(t.TestAllTypes));
    try checkTestMessage(try mb.getRoot(t.TestAllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    try testing.expectEqualSlices(u8, binary, bytes);
}

test "a deep copy of the reference message is byte for byte the same" {
    var msg = try readFramed(segmented);
    defer msg.deinit();
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try mb.setRoot(t.TestAllTypes, try msg.getRoot(t.TestAllTypes));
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
        var msg = try capnp.readPackedMessage(gpa, &r.interface, .{});
        defer msg.deinit();
        try checkTestMessage(try msg.getRoot(t.TestAllTypes));
    }
    const words = try gpa.alignedAlloc(u8, .@"8", flat.len);
    defer gpa.free(words);
    var r: std.Io.Reader = .fixed(packedflat);
    try capnp.unpack(&r, words);
    try testing.expectEqualSlices(u8, flat, words);
}

test "writes the packed reference message byte for byte" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try initTestMessage(try mb.initRoot(t.TestAllTypes));
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try capnp.writePackedMessage(&out.writer, &mb);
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
    try testing.expectError(error.InvalidPackedInput, capnp.readPackedMessage(gpa, &r, .{}));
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
        var msg = capnp.readPackedMessage(gpa, &r, .{ .traversal_limit_words = 1 << 16 }) catch continue;
        defer msg.deinit();
        // Read everything without checking values, which corruption changes.
        _ = capnp.totalSize(msg.reader.root()) catch {};
    }
}

test "TestDefaults: schema defaults equal the reference message" {
    try checkTestMessage(t.TestDefaults.Reader{ ._r = .{} });
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try checkTestMessage(try mb.initRoot(t.TestDefaults));
}

test "writes segmented messages for the C++ decoder" {
    // test/run.sh decodes these with `capnp decode` and compares the text to
    // testdata/short.txt.
    const io = testing.io;
    try std.Io.Dir.cwd().createDirPath(io, "zig-out/conformance");
    for ([_]u32{ 1, 3, 1024 }, 0..) |words, i| {
        var mb = capnp.MessageBuilder.init(gpa);
        defer mb.deinit();
        mb.next_size = words;
        mb.grow = false;
        try initTestMessage(try mb.initRoot(t.TestAllTypes));
        const bytes = try frame(&mb);
        defer gpa.free(bytes);
        var name: [64]u8 = undefined;
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fmt.bufPrint(&name, "zig-out/conformance/{d}.bin", .{i}), .data = bytes });
    }
}

test "everything generated from test.capnp compiles" {
    @setEvalBranchQuota(1_000_000);
    refAll(t);
}

fn refAll(comptime T: type) void {
    inline for (comptime std.meta.declarations(T)) |name| {
        const v = @field(T, name);
        if (@TypeOf(v) != type) {
            _ = &v;
        } else switch (@typeInfo(v)) {
            .@"struct", .@"enum" => refAll(v),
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
