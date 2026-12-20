//! Ports of the list and struct upgrade, zeroing, and amplification cases in
//! capnproto v1.1.0's c++/src/capnp/encoding-test.c++. Test names match the
//! C++ ones.

const std = @import("std");
const testing = std.testing;
const capnp = @import("capnp");
const t = @import("gen/test.capnp.zig");
const conformance = @import("conformance.zig");

const gpa = testing.allocator;
const List = capnp.List;
const Old = t.TestOldVersion;
const New = t.TestNewVersion;

/// A reader over a builder's current segments, like C++ `asReader()`.
const Snapshot = struct {
    segs: [64][]const u8 = undefined,
    reader: capnp.MessageReader = undefined,

    fn init(s: *Snapshot, mb: *capnp.MessageBuilder) !void {
        for (0..mb.segmentCount()) |i| s.segs[i] = mb.segment(i);
        s.reader = try capnp.MessageReader.init(s.segs[0..mb.segmentCount()], .{});
    }

    fn any(s: *Snapshot) !capnp.PointerReader {
        const root = try s.reader.getRoot(t.TestAnyPointer);
        return root.getAnyPointerField();
    }
};

fn expectFails(result: anytype) !void {
    if (result) |_| return error.TestExpectedError else |_| {}
}

fn expectList(list: anytype, expected: anytype) !void {
    try testing.expectEqual(expected.len, list.len());
    for (expected, 0..) |want, i| {
        const got = list.get(@intCast(i));
        switch (@typeInfo(@TypeOf(got))) {
            .error_union => try testing.expectEqualStrings(want, try got),
            .void => {},
            else => try testing.expectEqual(want, got),
        }
    }
}

fn setList(comptime E: type, p: capnp.PointerBuilder, values: []const E) !void {
    const l = try capnp.initList(E, p, @intCast(values.len));
    for (values, 0..) |v, i| l.set(@intCast(i), v);
}

fn setTextList(p: capnp.PointerBuilder, values: []const []const u8) !void {
    const l = try capnp.initList(capnp.Text, p, @intCast(values.len));
    for (values, 0..) |v, i| try l.set(@intCast(i), v);
}

fn newRoot(mb: *capnp.MessageBuilder) !capnp.PointerBuilder {
    return (try mb.initRoot(t.TestAnyPointer)).getAnyPointerField();
}

test "ListUpgrade" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try newRoot(&mb);
    try setList(u16, any, &.{ 12, 34, 56 });

    try expectList(try capnp.getAs(List(u8), any), [_]u8{ 12, 34, 56 });
    {
        const l = try capnp.getAs(List(t.TestLists.Struct8), any);
        try testing.expectEqual(3, l.len());
        try testing.expectEqual(34, l.get(1).getF());
    }
    try expectList(try capnp.getAs(List(u16), any), [_]u16{ 12, 34, 56 });

    var snap: Snapshot = .{};
    try snap.init(&mb);
    var r = try snap.any();
    try expectList(try capnp.readAs(List(u8), r), [_]u8{ 12, 34, 56 });
    {
        const l = try capnp.readAs(List(t.TestLists.Struct8), r);
        try testing.expectEqual(56, l.get(2).getF());
    }

    // Set it again: reading it as structs above upgraded it in place.
    try setList(u16, any, &.{ 12, 34, 56 });
    try snap.init(&mb);
    r = try snap.any();
    try expectFails(capnp.readAs(List(u32), r));
    {
        // Structs too small for the field read its default.
        const l = try capnp.readAs(List(t.TestLists.Struct32), r);
        try testing.expectEqual(3, l.len());
        for (0..3) |i| try testing.expectEqual(0, l.get(@intCast(i)).getF());
    }
    try expectList(try capnp.readAs(List(u16), r), [_]u16{ 12, 34, 56 });
}

test "BitListDowngrade" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try newRoot(&mb);
    try setList(u16, any, &.{ 0x1201, 0x3400, 0x5601, 0x7801 });

    var snap: Snapshot = .{};
    try snap.init(&mb);
    const r = try snap.any();
    try expectFails(capnp.readAs(List(bool), r));
    {
        const l = try capnp.readAs(List(t.TestLists.Struct1), r);
        try testing.expectEqual(4, l.len());
        try testing.expect(l.get(0).getF());
        try testing.expect(!l.get(1).getF());
        try testing.expect(l.get(2).getF());
        try testing.expect(l.get(3).getF());
    }
    try expectList(try capnp.readAs(List(u16), r), [_]u16{ 0x1201, 0x3400, 0x5601, 0x7801 });

    try expectFails(capnp.getAs(List(bool), any));
    {
        const l = try capnp.getAs(List(t.TestLists.Struct1), any);
        try testing.expectEqual(4, l.len());
        try testing.expect(l.get(0).getF());
        try testing.expect(!l.get(1).getF());
        try testing.expect(l.get(3).getF());
    }
    try expectList(try capnp.getAs(List(u16), any), [_]u16{ 0x1201, 0x3400, 0x5601, 0x7801 });
}

test "BitListDowngradeFromStruct" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try newRoot(&mb);
    {
        const l = try capnp.initList(t.TestLists.Struct1c, any, 4);
        for ([_]bool{ true, false, true, true }, 0..) |v, i| l.get(@intCast(i)).setF(v);
    }
    try expectFails(capnp.getAs(List(bool), any));
    {
        const l = try capnp.getAs(List(t.TestLists.Struct1), any);
        try testing.expect(l.get(0).getF() and !l.get(1).getF() and l.get(2).getF() and l.get(3).getF());
    }
    var snap: Snapshot = .{};
    try snap.init(&mb);
    const r = try snap.any();
    try expectFails(capnp.readAs(List(bool), r));
    const l = try capnp.readAs(List(t.TestLists.Struct1), r);
    try testing.expect(l.get(0).getF() and !l.get(1).getF() and l.get(2).getF() and l.get(3).getF());
}

test "BitListUpgrade" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try newRoot(&mb);
    try setList(bool, any, &.{ true, false, true, true });
    try expectFails(capnp.getAs(List(t.TestLists.Struct1), any));
    var snap: Snapshot = .{};
    try snap.init(&mb);
    try expectFails(capnp.readAs(List(t.TestLists.Struct1), try snap.any()));
}

fn segmentWords(mb: *capnp.MessageBuilder, i: usize) usize {
    return mb.segment(i).len / 8;
}

/// The body shared by UpgradeStructInBuilder and its multi-segment variant.
/// `size` reports the message size the C++ test compares: words of the
/// first segment, or the number of segments.
fn upgradeStructInBuilder(mb: *capnp.MessageBuilder, comptime size: fn (*capnp.MessageBuilder) usize, multi: bool) !void {
    const any = try newRoot(mb);
    const size0 = size(mb);
    {
        const old = try capnp.initAs(Old, any);
        old.setOld1(123);
        try old.setOld2("foo");
        const sub = try old.initOld3();
        sub.setOld1(456);
        try sub.setOld2("bar");
    }
    const size1 = size(mb);
    if (multi) try testing.expectEqual(size0 + 4, size1);

    var snap: Snapshot = .{};
    try snap.init(mb);
    const old_reader = try capnp.readAs(Old, try snap.any());

    var size3: usize = undefined;
    {
        const nv = try capnp.getAs(New, any);
        // The old instance is zeroed.
        try testing.expectEqual(0, old_reader.getOld1());
        try testing.expectEqualStrings("", try old_reader.getOld2());
        if (multi) try testing.expectEqual(size1 + 1, size(mb)) else try testing.expect(size(mb) > size1);
        const size2 = size(mb);
        const sub = try nv.getOld3();
        size3 = size(mb);
        if (multi) try testing.expectEqual(size2 + 1, size3) else try testing.expect(size3 > size2);

        try testing.expectEqual(123, nv.getOld1());
        try testing.expectEqualStrings("foo", try nv.getOld2());
        try testing.expectEqual(987, nv.getNew1());
        try testing.expectEqualStrings("baz", try nv.getNew2());
        try testing.expectEqual(456, sub.getOld1());
        try testing.expectEqualStrings("bar", try sub.getOld2());
        try testing.expectEqual(987, sub.getNew1());
        try testing.expectEqualStrings("baz", try sub.getNew2());

        nv.setOld1(234);
        try nv.setOld2("qux");
        nv.setNew1(321);
        try nv.setNew2("quux");
        sub.setOld1(567);
        try sub.setOld2("corge");
        sub.setNew1(654);
        try sub.setNew2("grault");
    }
    // Four texts set and two defaults copied in by the getters.
    const size4 = size(mb);
    try testing.expectEqual(size3 + 6, size4);
    {
        const old = try capnp.getAs(Old, any);
        try testing.expectEqual(234, old.getOld1());
        try testing.expectEqualStrings("qux", try old.getOld2());
        const sub = try old.getOld3();
        try testing.expectEqual(567, sub.getOld1());
        try testing.expectEqualStrings("corge", try sub.getOld2());
        old.setOld1(345);
        try old.setOld2("garply");
        sub.setOld1(678);
        try sub.setOld2("waldo");
    }
    const size5 = size(mb);
    try testing.expectEqual(size4 + 2, size5);
    {
        const nv = try capnp.getAs(New, any);
        try testing.expectEqual(345, nv.getOld1());
        try testing.expectEqualStrings("garply", try nv.getOld2());
        try testing.expectEqual(321, nv.getNew1());
        try testing.expectEqualStrings("quux", try nv.getNew2());
        const sub = try nv.getOld3();
        try testing.expectEqual(678, sub.getOld1());
        try testing.expectEqualStrings("waldo", try sub.getOld2());
        try testing.expectEqual(654, sub.getNew1());
        try testing.expectEqualStrings("grault", try sub.getNew2());
    }
    try testing.expectEqual(size5, size(mb));
}

fn firstSegmentWords(mb: *capnp.MessageBuilder) usize {
    return segmentWords(mb, 0);
}

fn segmentCount(mb: *capnp.MessageBuilder) usize {
    return mb.segmentCount();
}

test "UpgradeStructInBuilder" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try upgradeStructInBuilder(&mb, firstSegmentWords, false);
}

test "UpgradeStructInBuilderMultiSegment" {
    // Every object gets its own segment, so every pointer is a far pointer.
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.next_size = 0;
    mb.grow = false;
    _ = try newRoot(&mb);
    try testing.expectEqual(2, mb.segmentCount());
    try upgradeStructInBuilder(&mb, segmentCount, true);
}

test "UpgradeStructInBuilderFarPointers" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.next_size = 7;
    mb.grow = false;
    const any = try newRoot(&mb);
    try (try capnp.initAs(Old, any)).setOld2("foo");
    try testing.expectEqual(1, mb.segmentCount());
    try testing.expectEqual(6, segmentWords(&mb, 0));
    try testing.expectEqualStrings("foo", try (try capnp.getAs(New, any)).getOld2());
    // The new struct goes in a new segment; its text keeps a landing pad in
    // the first segment.
    try testing.expectEqual(2, mb.segmentCount());
    try testing.expectEqual(7, segmentWords(&mb, 0));
    try testing.expectEqual(6, segmentWords(&mb, 1));
}

test "UpgradeStructInBuilderDoubleFarPointers" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.next_size = 6;
    mb.grow = false;
    const any = try newRoot(&mb);
    try (try capnp.initAs(Old, any)).setOld2("foo");
    try testing.expectEqual(1, mb.segmentCount());
    try testing.expectEqual(6, segmentWords(&mb, 0));
    try testing.expectEqualStrings("foo", try (try capnp.getAs(New, any)).getOld2());
    // The first segment is full, so the text needs a double-far pad in a
    // third segment.
    try testing.expectEqual(3, mb.segmentCount());
    try testing.expectEqual(6, segmentWords(&mb, 0));
    try testing.expectEqual(6, segmentWords(&mb, 1));
    try testing.expectEqual(2, segmentWords(&mb, 2));
}

fn checkUpgradedList(any: capnp.PointerBuilder, data: []const i64, ptrs: []const []const u8) !void {
    var buf: [32]u8 = undefined;
    var buf2: [32]u8 = undefined;
    {
        const l = try capnp.getAs(List(New), any);
        try testing.expectEqual(data.len, l.len());
        for (data, ptrs, 0..) |d, p, i| {
            const e = l.get(@intCast(i));
            try testing.expectEqual(d, e.getOld1());
            try testing.expectEqualStrings(p, try e.getOld2());
            try testing.expect(!e.hasOld3());
            try testing.expectEqual(987, e.getNew1());
            try testing.expectEqualStrings("baz", try e.getNew2());
            e.setOld1(@as(i64, @intCast(i)) * 123);
            try e.setOld2(try std.fmt.bufPrint(&buf, "qux{d}", .{i}));
            e.setNew1(@as(i64, @intCast(i)) * 456);
            try e.setNew2(try std.fmt.bufPrint(&buf, "corge{d}", .{i}));
        }
    }
    {
        const l = try capnp.getAs(List(Old), any);
        try testing.expectEqual(data.len, l.len());
        for (0..data.len) |i| {
            try testing.expectEqual(@as(i64, @intCast(i)) * 123, l.get(@intCast(i)).getOld1());
            try testing.expectEqualStrings(try std.fmt.bufPrint(&buf, "qux{d}", .{i}), try l.get(@intCast(i)).getOld2());
        }
    }
    {
        const l = try capnp.getAs(List(New), any);
        for (0..data.len) |i| {
            const e = l.get(@intCast(i));
            try testing.expectEqual(@as(i64, @intCast(i)) * 123, e.getOld1());
            try testing.expectEqualStrings(try std.fmt.bufPrint(&buf, "qux{d}", .{i}), try e.getOld2());
            try testing.expectEqual(@as(i64, @intCast(i)) * 456, e.getNew1());
            try testing.expectEqualStrings(try std.fmt.bufPrint(&buf2, "corge{d}", .{i}), try e.getNew2());
        }
    }
}

/// Checks which element types the list at `any` can be read as. `ok` holds
/// one flag per type: void, bool, u8, u16, u32, u64, Text.
fn checkReadableAs(any: capnp.PointerBuilder, ok: [7]bool) !void {
    const results = [7]bool{
        if (capnp.getAs(List(void), any)) |_| true else |_| false,
        if (capnp.getAs(List(bool), any)) |_| true else |_| false,
        if (capnp.getAs(List(u8), any)) |_| true else |_| false,
        if (capnp.getAs(List(u16), any)) |_| true else |_| false,
        if (capnp.getAs(List(u32), any)) |_| true else |_| false,
        if (capnp.getAs(List(u64), any)) |_| true else |_| false,
        if (capnp.getAs(List(capnp.Text), any)) |_| true else |_| false,
    };
    try testing.expectEqual(ok, results);
}

test "UpgradeListInBuilder" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try newRoot(&mb);
    var snap: Snapshot = .{};

    try setList(void, any, &.{ {}, {}, {}, {} });
    try checkReadableAs(any, .{ true, false, false, false, false, false, false });
    try checkUpgradedList(any, &.{ 0, 0, 0, 0 }, &.{ "", "", "", "" });

    try setList(bool, any, &.{ true, false, true, true });
    try checkReadableAs(any, .{ false, true, false, false, false, false, false });
    try expectList(try capnp.getAs(List(bool), any), [_]bool{ true, false, true, true });
    try expectFails(capnp.getAs(List(New), any));

    try setList(u8, any, &.{ 0x12, 0x23, 0x33, 0x44 });
    try snap.init(&mb);
    var orig = try capnp.readAs(List(u8), try snap.any());
    try checkReadableAs(any, .{ true, false, true, false, false, false, false });
    try checkUpgradedList(any, &.{ 0x12, 0x23, 0x33, 0x44 }, &.{ "", "", "", "" });
    try expectList(orig, [_]u8{ 0, 0, 0, 0 }); // the old location is zeroed

    try setList(u16, any, &.{ 0x5612, 0x7823, 0xab33, 0xcd44 });
    try snap.init(&mb);
    const orig16 = try capnp.readAs(List(u16), try snap.any());
    try checkReadableAs(any, .{ true, false, true, true, false, false, false });
    try expectList(try capnp.getAs(List(u8), any), [_]u8{ 0x12, 0x23, 0x33, 0x44 });
    try checkUpgradedList(any, &.{ 0x5612, 0x7823, 0xab33, 0xcd44 }, &.{ "", "", "", "" });
    try expectList(orig16, [_]u16{ 0, 0, 0, 0 });

    try setList(u32, any, &.{ 0x17595612, 0x29347823, 0x5923ab32, 0x1a39cd45 });
    try snap.init(&mb);
    const orig32 = try capnp.readAs(List(u32), try snap.any());
    try checkReadableAs(any, .{ true, false, true, true, true, false, false });
    try expectList(try capnp.getAs(List(u8), any), [_]u8{ 0x12, 0x23, 0x32, 0x45 });
    try expectList(try capnp.getAs(List(u16), any), [_]u16{ 0x5612, 0x7823, 0xab32, 0xcd45 });
    try checkUpgradedList(any, &.{ 0x17595612, 0x29347823, 0x5923ab32, 0x1a39cd45 }, &.{ "", "", "", "" });
    try expectList(orig32, [_]u32{ 0, 0, 0, 0 });

    try setList(u64, any, &.{ 0x1234abcd8735fe21, 0x7173bc0e1923af36 });
    try snap.init(&mb);
    const orig64 = try capnp.readAs(List(u64), try snap.any());
    try checkReadableAs(any, .{ true, false, true, true, true, true, false });
    try expectList(try capnp.getAs(List(u32), any), [_]u32{ 0x8735fe21, 0x1923af36 });
    try checkUpgradedList(any, &.{ 0x1234abcd8735fe21, 0x7173bc0e1923af36 }, &.{ "", "" });
    try expectList(orig64, [_]u64{ 0, 0 });

    try setTextList(any, &.{ "foo", "bar", "baz" });
    try snap.init(&mb);
    const orig_text = try capnp.readAs(List(capnp.Text), try snap.any());
    try checkReadableAs(any, .{ true, false, false, false, false, false, true });
    try checkUpgradedList(any, &.{ 0, 0, 0 }, &.{ "foo", "bar", "baz" });
    try expectList(orig_text, [_][]const u8{ "", "", "" });

    {
        const l = try capnp.initList(Old, any, 3);
        l.get(0).setOld1(0x1234567890abcdef);
        l.get(1).setOld1(0x234567890abcdef1);
        l.get(2).setOld1(0x34567890abcdef12);
        try l.get(0).setOld2("foo");
        try l.get(1).setOld2("bar");
        try l.get(2).setOld2("baz");
    }
    try snap.init(&mb);
    const orig_old = try capnp.readAs(List(Old), try snap.any());
    try checkReadableAs(any, .{ true, false, true, true, true, true, true });
    try expectList(try capnp.getAs(List(u8), any), [_]u8{ 0xef, 0xf1, 0x12 });
    try expectList(try capnp.getAs(List(u16), any), [_]u16{ 0xcdef, 0xdef1, 0xef12 });
    try expectList(try capnp.getAs(List(u32), any), [_]u32{ 0x90abcdef, 0x0abcdef1, 0xabcdef12 });
    try expectList(try capnp.getAs(List(capnp.Text), any), [_][]const u8{ "foo", "bar", "baz" });
    try checkUpgradedList(any, &.{ 0x1234567890abcdef, 0x234567890abcdef1, 0x34567890abcdef12 }, &.{ "foo", "bar", "baz" });
    for (0..3) |i| {
        try testing.expectEqual(0, orig_old.get(@intCast(i)).getOld1());
        try testing.expectEqualStrings("", try orig_old.get(@intCast(i)).getOld2());
    }

    // Multi-byte, sub-word data to a one-word struct.
    try setList(u16, any, &.{ 12, 34, 56, 78 });
    try snap.init(&mb);
    orig = try capnp.readAs(List(u8), try snap.any());
    {
        const l = try capnp.getAs(List(t.TestLists.Struct32), any);
        try testing.expectEqual(4, l.len());
        try testing.expectEqual(78, l.get(3).getF());
        for ([_]u32{ 0x65ac1235, 0x13f12879, 0x33423082, 0x12988948 }, 0..) |v, i| l.get(@intCast(i)).setF(v);
    }
    try expectList(orig, [_]u8{ 0, 0, 0, 0 });
    try checkReadableAs(any, .{ true, false, true, true, true, true, false });
    try expectList(try capnp.getAs(List(u16), any), [_]u16{ 0x1235, 0x2879, 0x3082, 0x8948 });
    try expectList(try capnp.getAs(List(u64), any), [_]u64{ 0x65ac1235, 0x13f12879, 0x33423082, 0x12988948 });

    // Void to a data struct.
    try setList(void, any, &.{ {}, {}, {}, {} });
    {
        const l = try capnp.getAs(List(t.TestLists.Struct16), any);
        try testing.expectEqual(0, l.get(0).getF());
        for ([_]u16{ 12573, 3251, 9238, 5832 }, 0..) |v, i| l.get(@intCast(i)).setF(v);
    }
    try expectFails(capnp.getAs(List(bool), any));
    try expectList(try capnp.getAs(List(u32), any), [_]u32{ 12573, 3251, 9238, 5832 });
    try expectFails(capnp.getAs(List(capnp.Text), any));

    // Void to a pointer struct.
    try setList(void, any, &.{ {}, {}, {}, {} });
    {
        const l = try capnp.getAs(List(t.TestLists.StructP), any);
        try testing.expectEqualStrings("", try l.get(0).getF());
        for ([_][]const u8{ "foo", "bar", "baz", "qux" }, 0..) |v, i| try l.get(@intCast(i)).setF(v);
    }
    try expectFails(capnp.getAs(List(u16), any));
    try expectList(try capnp.getAs(List(capnp.Text), any), [_][]const u8{ "foo", "bar", "baz", "qux" });

    // No side-grades between pointer and data lists.
    try setTextList(any, &.{ "foo", "bar", "baz", "qux" });
    try expectFails(capnp.getAs(List(u32), any));
    try setList(u32, any, &.{ 12, 34, 56, 78 });
    try expectFails(capnp.getAs(List(capnp.Text), any));
}

test "UpgradeUnion" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    (try mb.getRoot(t.TestOldUnionVersion)).setB(123);
    const root = try mb.getRoot(t.TestNewUnionVersion);
    try testing.expectEqual(t.TestNewUnionVersion.Which.b, root.which());
    try testing.expectEqual(123, root.getB());
}

fn checkAllZero(r: t.TestAllTypes.Reader) !void {
    try testing.expect(!r.getBoolField());
    try testing.expectEqual(0, r.getInt64Field());
    try testing.expectEqual(0, r.getUInt32Field());
    try testing.expectEqual(0, r.getFloat64Field());
    try testing.expectEqualStrings("", try r.getTextField());
    try testing.expectEqualStrings("", try r.getDataField());
    try testing.expect(!r.hasStructField());
    try testing.expectEqual(t.TestEnum.foo, r.getEnumField());
    try testing.expectEqual(0, (try r.getVoidList()).len());
    try testing.expectEqual(0, (try r.getInt32List()).len());
    try testing.expectEqual(0, (try r.getTextList()).len());
    try testing.expectEqual(0, (try r.getStructList()).len());
}

test "ZeroOldObject" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try conformance.initTestMessage(try mb.initRoot(t.TestAllTypes));
    var snap: Snapshot = .{};
    try snap.init(&mb);
    const old_root = try snap.reader.getRoot(t.TestAllTypes);
    try conformance.checkTestMessage(old_root);
    const old_sub = try old_root.getStructField();
    const old_sub2 = (try old_root.getStructList()).get(0);

    _ = try mb.initRoot(t.TestAllTypes);
    try checkAllZero(old_root);
    try checkAllZero(old_sub);
    try checkAllZero(old_sub2);
    // Nothing but the new root's pointer and struct is left.
    for (mb.segment(0)[8..], 0..) |b, i| if (b != 0) {
        std.debug.print("nonzero byte {d}\n", .{i + 8});
        return error.TestUnexpectedResult;
    };
}

test "Has" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.initRoot(t.TestAllTypes);
    try testing.expect(!root.hasTextField() and !root.hasDataField() and !root.hasStructField() and !root.hasInt32List());
    try conformance.initTestMessage(root);
    try testing.expect(root.hasTextField() and root.hasDataField() and root.hasStructField() and root.hasInt32List());
}

test "HasEmptyStruct, HasEmptyList, HasEmptyStructList" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try newRoot(&mb);
    try testing.expect(any.isNull());
    _ = try capnp.initAs(t.TestEmptyStruct, any);
    try testing.expect(!any.isNull());
    try testing.expectEqual(2, segmentWords(&mb, 0)); // the empty struct takes no space
    _ = try capnp.initList(i32, any, 0);
    try testing.expect(!any.isNull());
    try testing.expectEqual(2, segmentWords(&mb, 0));
    _ = try capnp.initList(t.TestAllTypes, any, 0);
    try testing.expect(!any.isNull());
    try testing.expectEqual(3, segmentWords(&mb, 0)); // just the list tag
}

test "VoidListAmplification" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    _ = try capnp.initList(void, try newRoot(&mb), 1 << 28);
    try testing.expectEqual(1, mb.segmentCount());
    try testing.expect(segmentWords(&mb, 0) < 16);

    var snap: Snapshot = .{};
    try snap.init(&mb);
    try expectFails(capnp.readAs(List(t.TestAllTypes), try snap.any()));
    var copy = capnp.MessageBuilder.init(gpa);
    defer copy.deinit();
    try expectFails((try copy.rootPointer()).copyFrom(snap.reader.root()));
}

test "EmptyStructListAmplification" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const outer = try capnp.initList(List(t.TestEmptyStruct), try newRoot(&mb), 500);
    for (0..500) |i| _ = try outer.init(@intCast(i), 1 << 28);
    try testing.expectEqual(1, mb.segmentCount());

    var snap: Snapshot = .{};
    try snap.init(&mb);
    const l = try capnp.readAs(List(List(t.TestAllTypes)), try snap.any());
    try expectFails(l.get(0));
    try expectFails(l.get(10));
}
