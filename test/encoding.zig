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
        for (0..mb.segment_count()) |i| s.segs[i] = mb.segment(i);
        s.reader = try capnp.MessageReader.init(s.segs[0..mb.segment_count()], .{});
    }

    fn any(s: *Snapshot) !capnp.PointerReader {
        const root = try s.reader.get_root(t.TestAnyPointer);
        return root.get_any_pointer_field();
    }
};

fn expect_fails(result: anytype) !void {
    if (result) |_| return error.TestExpectedError else |_| {}
}

fn expect_list(list: anytype, expected: anytype) !void {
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

fn set_list(comptime E: type, p: capnp.PointerBuilder, values: []const E) !void {
    const l = try capnp.init_list(E, p, @intCast(values.len));
    for (values, 0..) |v, i| l.set(@intCast(i), v);
}

fn set_text_list(p: capnp.PointerBuilder, values: []const []const u8) !void {
    const l = try capnp.init_list(capnp.Text, p, @intCast(values.len));
    for (values, 0..) |v, i| try l.set(@intCast(i), v);
}

fn new_root(mb: *capnp.MessageBuilder) !capnp.PointerBuilder {
    return (try mb.init_root(t.TestAnyPointer)).get_any_pointer_field();
}

test "ListUpgrade" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try new_root(&mb);
    try set_list(u16, any, &.{ 12, 34, 56 });

    try expect_list(try capnp.get_as(List(u8), any), [_]u8{ 12, 34, 56 });
    {
        const l = try capnp.get_as(List(t.TestLists.Struct8), any);
        try testing.expectEqual(3, l.len());
        try testing.expectEqual(34, l.get(1).get_f());
    }
    try expect_list(try capnp.get_as(List(u16), any), [_]u16{ 12, 34, 56 });

    var snap: Snapshot = .{};
    try snap.init(&mb);
    var r = try snap.any();
    try expect_list(try capnp.read_as(List(u8), r), [_]u8{ 12, 34, 56 });
    {
        const l = try capnp.read_as(List(t.TestLists.Struct8), r);
        try testing.expectEqual(56, l.get(2).get_f());
    }

    // Set it again: reading it as structs above upgraded it in place.
    try set_list(u16, any, &.{ 12, 34, 56 });
    try snap.init(&mb);
    r = try snap.any();
    try expect_fails(capnp.read_as(List(u32), r));
    {
        // Structs too small for the field read its default.
        const l = try capnp.read_as(List(t.TestLists.Struct32), r);
        try testing.expectEqual(3, l.len());
        for (0..3) |i| try testing.expectEqual(0, l.get(@intCast(i)).get_f());
    }
    try expect_list(try capnp.read_as(List(u16), r), [_]u16{ 12, 34, 56 });
}

test "BitListDowngrade" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try new_root(&mb);
    try set_list(u16, any, &.{ 0x1201, 0x3400, 0x5601, 0x7801 });

    var snap: Snapshot = .{};
    try snap.init(&mb);
    const r = try snap.any();
    try expect_fails(capnp.read_as(List(bool), r));
    {
        const l = try capnp.read_as(List(t.TestLists.Struct1), r);
        try testing.expectEqual(4, l.len());
        try testing.expect(l.get(0).get_f());
        try testing.expect(!l.get(1).get_f());
        try testing.expect(l.get(2).get_f());
        try testing.expect(l.get(3).get_f());
    }
    try expect_list(try capnp.read_as(List(u16), r), [_]u16{ 0x1201, 0x3400, 0x5601, 0x7801 });

    try expect_fails(capnp.get_as(List(bool), any));
    {
        const l = try capnp.get_as(List(t.TestLists.Struct1), any);
        try testing.expectEqual(4, l.len());
        try testing.expect(l.get(0).get_f());
        try testing.expect(!l.get(1).get_f());
        try testing.expect(l.get(3).get_f());
    }
    try expect_list(try capnp.get_as(List(u16), any), [_]u16{ 0x1201, 0x3400, 0x5601, 0x7801 });
}

test "BitListDowngradeFromStruct" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try new_root(&mb);
    {
        const l = try capnp.init_list(t.TestLists.Struct1c, any, 4);
        for ([_]bool{ true, false, true, true }, 0..) |v, i| l.get(@intCast(i)).set_f(v);
    }
    try expect_fails(capnp.get_as(List(bool), any));
    {
        const l = try capnp.get_as(List(t.TestLists.Struct1), any);
        try testing.expect(l.get(0).get_f() and !l.get(1).get_f() and l.get(2).get_f() and l.get(3).get_f());
    }
    var snap: Snapshot = .{};
    try snap.init(&mb);
    const r = try snap.any();
    try expect_fails(capnp.read_as(List(bool), r));
    const l = try capnp.read_as(List(t.TestLists.Struct1), r);
    try testing.expect(l.get(0).get_f() and !l.get(1).get_f() and l.get(2).get_f() and l.get(3).get_f());
}

test "BitListUpgrade" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try new_root(&mb);
    try set_list(bool, any, &.{ true, false, true, true });
    try expect_fails(capnp.get_as(List(t.TestLists.Struct1), any));
    var snap: Snapshot = .{};
    try snap.init(&mb);
    try expect_fails(capnp.read_as(List(t.TestLists.Struct1), try snap.any()));
}

fn segment_words(mb: *capnp.MessageBuilder, i: usize) usize {
    return mb.segment(i).len / 8;
}

/// The body shared by UpgradeStructInBuilder and its multi-segment variant.
/// `size` reports the message size the C++ test compares: words of the
/// first segment, or the number of segments.
fn upgrade_struct_in_builder(mb: *capnp.MessageBuilder, comptime size: fn (*capnp.MessageBuilder) usize, multi: bool) !void {
    const any = try new_root(mb);
    const size0 = size(mb);
    {
        const old = try capnp.init_as(Old, any);
        old.set_old1(123);
        try old.set_old2("foo");
        const sub = try old.init_old3();
        sub.set_old1(456);
        try sub.set_old2("bar");
    }
    const size1 = size(mb);
    if (multi) try testing.expectEqual(size0 + 4, size1);

    var snap: Snapshot = .{};
    try snap.init(mb);
    const old_reader = try capnp.read_as(Old, try snap.any());

    var size3: usize = undefined;
    {
        const nv = try capnp.get_as(New, any);
        // The old instance is zeroed.
        try testing.expectEqual(0, old_reader.get_old1());
        try testing.expectEqualStrings("", try old_reader.get_old2());
        if (multi) try testing.expectEqual(size1 + 1, size(mb)) else try testing.expect(size(mb) > size1);
        const size2 = size(mb);
        const sub = try nv.get_old3();
        size3 = size(mb);
        if (multi) try testing.expectEqual(size2 + 1, size3) else try testing.expect(size3 > size2);

        try testing.expectEqual(123, nv.get_old1());
        try testing.expectEqualStrings("foo", try nv.get_old2());
        try testing.expectEqual(987, nv.get_new1());
        try testing.expectEqualStrings("baz", try nv.get_new2());
        try testing.expectEqual(456, sub.get_old1());
        try testing.expectEqualStrings("bar", try sub.get_old2());
        try testing.expectEqual(987, sub.get_new1());
        try testing.expectEqualStrings("baz", try sub.get_new2());

        nv.set_old1(234);
        try nv.set_old2("qux");
        nv.set_new1(321);
        try nv.set_new2("quux");
        sub.set_old1(567);
        try sub.set_old2("corge");
        sub.set_new1(654);
        try sub.set_new2("grault");
    }
    // Four texts set and two defaults copied in by the getters.
    const size4 = size(mb);
    try testing.expectEqual(size3 + 6, size4);
    {
        const old = try capnp.get_as(Old, any);
        try testing.expectEqual(234, old.get_old1());
        try testing.expectEqualStrings("qux", try old.get_old2());
        const sub = try old.get_old3();
        try testing.expectEqual(567, sub.get_old1());
        try testing.expectEqualStrings("corge", try sub.get_old2());
        old.set_old1(345);
        try old.set_old2("garply");
        sub.set_old1(678);
        try sub.set_old2("waldo");
    }
    const size5 = size(mb);
    try testing.expectEqual(size4 + 2, size5);
    {
        const nv = try capnp.get_as(New, any);
        try testing.expectEqual(345, nv.get_old1());
        try testing.expectEqualStrings("garply", try nv.get_old2());
        try testing.expectEqual(321, nv.get_new1());
        try testing.expectEqualStrings("quux", try nv.get_new2());
        const sub = try nv.get_old3();
        try testing.expectEqual(678, sub.get_old1());
        try testing.expectEqualStrings("waldo", try sub.get_old2());
        try testing.expectEqual(654, sub.get_new1());
        try testing.expectEqualStrings("grault", try sub.get_new2());
    }
    try testing.expectEqual(size5, size(mb));
}

fn first_segment_words(mb: *capnp.MessageBuilder) usize {
    return segment_words(mb, 0);
}

fn segment_count(mb: *capnp.MessageBuilder) usize {
    return mb.segment_count();
}

test "UpgradeStructInBuilder" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try upgrade_struct_in_builder(&mb, first_segment_words, false);
}

test "UpgradeStructInBuilderMultiSegment" {
    // Every object gets its own segment, so every pointer is a far pointer.
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 0;
    mb.arena.grow = false;
    _ = try new_root(&mb);
    try testing.expectEqual(2, mb.segment_count());
    try upgrade_struct_in_builder(&mb, segment_count, true);
}

test "UpgradeStructInBuilderFarPointers" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 7;
    mb.arena.grow = false;
    const any = try new_root(&mb);
    try (try capnp.init_as(Old, any)).set_old2("foo");
    try testing.expectEqual(1, mb.segment_count());
    try testing.expectEqual(6, segment_words(&mb, 0));
    try testing.expectEqualStrings("foo", try (try capnp.get_as(New, any)).get_old2());
    // The new struct goes in a new segment; its text keeps a landing pad in
    // the first segment.
    try testing.expectEqual(2, mb.segment_count());
    try testing.expectEqual(7, segment_words(&mb, 0));
    try testing.expectEqual(6, segment_words(&mb, 1));
}

test "UpgradeStructInBuilderDoubleFarPointers" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 6;
    mb.arena.grow = false;
    const any = try new_root(&mb);
    try (try capnp.init_as(Old, any)).set_old2("foo");
    try testing.expectEqual(1, mb.segment_count());
    try testing.expectEqual(6, segment_words(&mb, 0));
    try testing.expectEqualStrings("foo", try (try capnp.get_as(New, any)).get_old2());
    // The first segment is full, so the text needs a double-far pad in a
    // third segment.
    try testing.expectEqual(3, mb.segment_count());
    try testing.expectEqual(6, segment_words(&mb, 0));
    try testing.expectEqual(6, segment_words(&mb, 1));
    try testing.expectEqual(2, segment_words(&mb, 2));
}

fn check_upgraded_list(any: capnp.PointerBuilder, data: []const i64, ptrs: []const []const u8) !void {
    var buf: [32]u8 = undefined;
    var buf2: [32]u8 = undefined;
    {
        const l = try capnp.get_as(List(New), any);
        try testing.expectEqual(data.len, l.len());
        for (data, ptrs, 0..) |d, p, i| {
            const e = l.get(@intCast(i));
            try testing.expectEqual(d, e.get_old1());
            try testing.expectEqualStrings(p, try e.get_old2());
            try testing.expect(!e.has_old3());
            try testing.expectEqual(987, e.get_new1());
            try testing.expectEqualStrings("baz", try e.get_new2());
            e.set_old1(@as(i64, @intCast(i)) * 123);
            try e.set_old2(try std.fmt.bufPrint(&buf, "qux{d}", .{i}));
            e.set_new1(@as(i64, @intCast(i)) * 456);
            try e.set_new2(try std.fmt.bufPrint(&buf, "corge{d}", .{i}));
        }
    }
    {
        const l = try capnp.get_as(List(Old), any);
        try testing.expectEqual(data.len, l.len());
        for (0..data.len) |i| {
            try testing.expectEqual(@as(i64, @intCast(i)) * 123, l.get(@intCast(i)).get_old1());
            try testing.expectEqualStrings(try std.fmt.bufPrint(&buf, "qux{d}", .{i}), try l.get(@intCast(i)).get_old2());
        }
    }
    {
        const l = try capnp.get_as(List(New), any);
        for (0..data.len) |i| {
            const e = l.get(@intCast(i));
            try testing.expectEqual(@as(i64, @intCast(i)) * 123, e.get_old1());
            try testing.expectEqualStrings(try std.fmt.bufPrint(&buf, "qux{d}", .{i}), try e.get_old2());
            try testing.expectEqual(@as(i64, @intCast(i)) * 456, e.get_new1());
            try testing.expectEqualStrings(try std.fmt.bufPrint(&buf2, "corge{d}", .{i}), try e.get_new2());
        }
    }
}

/// Checks which element types the list at `any` can be read as. `ok` holds
/// one flag per type: void, bool, u8, u16, u32, u64, Text.
fn check_readable_as(any: capnp.PointerBuilder, ok: [7]bool) !void {
    const results = [7]bool{
        if (capnp.get_as(List(void), any)) |_| true else |_| false,
        if (capnp.get_as(List(bool), any)) |_| true else |_| false,
        if (capnp.get_as(List(u8), any)) |_| true else |_| false,
        if (capnp.get_as(List(u16), any)) |_| true else |_| false,
        if (capnp.get_as(List(u32), any)) |_| true else |_| false,
        if (capnp.get_as(List(u64), any)) |_| true else |_| false,
        if (capnp.get_as(List(capnp.Text), any)) |_| true else |_| false,
    };
    try testing.expectEqual(ok, results);
}

test "UpgradeListInBuilder" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try new_root(&mb);
    var snap: Snapshot = .{};

    try set_list(void, any, &.{ {}, {}, {}, {} });
    try check_readable_as(any, .{ true, false, false, false, false, false, false });
    try check_upgraded_list(any, &.{ 0, 0, 0, 0 }, &.{ "", "", "", "" });

    try set_list(bool, any, &.{ true, false, true, true });
    try check_readable_as(any, .{ false, true, false, false, false, false, false });
    try expect_list(try capnp.get_as(List(bool), any), [_]bool{ true, false, true, true });
    try expect_fails(capnp.get_as(List(New), any));

    try set_list(u8, any, &.{ 0x12, 0x23, 0x33, 0x44 });
    try snap.init(&mb);
    var orig = try capnp.read_as(List(u8), try snap.any());
    try check_readable_as(any, .{ true, false, true, false, false, false, false });
    try check_upgraded_list(any, &.{ 0x12, 0x23, 0x33, 0x44 }, &.{ "", "", "", "" });
    try expect_list(orig, [_]u8{ 0, 0, 0, 0 }); // the old location is zeroed

    try set_list(u16, any, &.{ 0x5612, 0x7823, 0xab33, 0xcd44 });
    try snap.init(&mb);
    const orig16 = try capnp.read_as(List(u16), try snap.any());
    try check_readable_as(any, .{ true, false, true, true, false, false, false });
    try expect_list(try capnp.get_as(List(u8), any), [_]u8{ 0x12, 0x23, 0x33, 0x44 });
    try check_upgraded_list(any, &.{ 0x5612, 0x7823, 0xab33, 0xcd44 }, &.{ "", "", "", "" });
    try expect_list(orig16, [_]u16{ 0, 0, 0, 0 });

    try set_list(u32, any, &.{ 0x17595612, 0x29347823, 0x5923ab32, 0x1a39cd45 });
    try snap.init(&mb);
    const orig32 = try capnp.read_as(List(u32), try snap.any());
    try check_readable_as(any, .{ true, false, true, true, true, false, false });
    try expect_list(try capnp.get_as(List(u8), any), [_]u8{ 0x12, 0x23, 0x32, 0x45 });
    try expect_list(try capnp.get_as(List(u16), any), [_]u16{ 0x5612, 0x7823, 0xab32, 0xcd45 });
    try check_upgraded_list(any, &.{ 0x17595612, 0x29347823, 0x5923ab32, 0x1a39cd45 }, &.{ "", "", "", "" });
    try expect_list(orig32, [_]u32{ 0, 0, 0, 0 });

    try set_list(u64, any, &.{ 0x1234abcd8735fe21, 0x7173bc0e1923af36 });
    try snap.init(&mb);
    const orig64 = try capnp.read_as(List(u64), try snap.any());
    try check_readable_as(any, .{ true, false, true, true, true, true, false });
    try expect_list(try capnp.get_as(List(u32), any), [_]u32{ 0x8735fe21, 0x1923af36 });
    try check_upgraded_list(any, &.{ 0x1234abcd8735fe21, 0x7173bc0e1923af36 }, &.{ "", "" });
    try expect_list(orig64, [_]u64{ 0, 0 });

    try set_text_list(any, &.{ "foo", "bar", "baz" });
    try snap.init(&mb);
    const orig_text = try capnp.read_as(List(capnp.Text), try snap.any());
    try check_readable_as(any, .{ true, false, false, false, false, false, true });
    try check_upgraded_list(any, &.{ 0, 0, 0 }, &.{ "foo", "bar", "baz" });
    try expect_list(orig_text, [_][]const u8{ "", "", "" });

    {
        const l = try capnp.init_list(Old, any, 3);
        l.get(0).set_old1(0x1234567890abcdef);
        l.get(1).set_old1(0x234567890abcdef1);
        l.get(2).set_old1(0x34567890abcdef12);
        try l.get(0).set_old2("foo");
        try l.get(1).set_old2("bar");
        try l.get(2).set_old2("baz");
    }
    try snap.init(&mb);
    const orig_old = try capnp.read_as(List(Old), try snap.any());
    try check_readable_as(any, .{ true, false, true, true, true, true, true });
    try expect_list(try capnp.get_as(List(u8), any), [_]u8{ 0xef, 0xf1, 0x12 });
    try expect_list(try capnp.get_as(List(u16), any), [_]u16{ 0xcdef, 0xdef1, 0xef12 });
    try expect_list(try capnp.get_as(List(u32), any), [_]u32{ 0x90abcdef, 0x0abcdef1, 0xabcdef12 });
    try expect_list(try capnp.get_as(List(capnp.Text), any), [_][]const u8{ "foo", "bar", "baz" });
    try check_upgraded_list(any, &.{ 0x1234567890abcdef, 0x234567890abcdef1, 0x34567890abcdef12 }, &.{ "foo", "bar", "baz" });
    for (0..3) |i| {
        try testing.expectEqual(0, orig_old.get(@intCast(i)).get_old1());
        try testing.expectEqualStrings("", try orig_old.get(@intCast(i)).get_old2());
    }

    // Multi-byte, sub-word data to a one-word struct.
    try set_list(u16, any, &.{ 12, 34, 56, 78 });
    try snap.init(&mb);
    orig = try capnp.read_as(List(u8), try snap.any());
    {
        const l = try capnp.get_as(List(t.TestLists.Struct32), any);
        try testing.expectEqual(4, l.len());
        try testing.expectEqual(78, l.get(3).get_f());
        for ([_]u32{ 0x65ac1235, 0x13f12879, 0x33423082, 0x12988948 }, 0..) |v, i| l.get(@intCast(i)).set_f(v);
    }
    try expect_list(orig, [_]u8{ 0, 0, 0, 0 });
    try check_readable_as(any, .{ true, false, true, true, true, true, false });
    try expect_list(try capnp.get_as(List(u16), any), [_]u16{ 0x1235, 0x2879, 0x3082, 0x8948 });
    try expect_list(try capnp.get_as(List(u64), any), [_]u64{ 0x65ac1235, 0x13f12879, 0x33423082, 0x12988948 });

    // Void to a data struct.
    try set_list(void, any, &.{ {}, {}, {}, {} });
    {
        const l = try capnp.get_as(List(t.TestLists.Struct16), any);
        try testing.expectEqual(0, l.get(0).get_f());
        for ([_]u16{ 12573, 3251, 9238, 5832 }, 0..) |v, i| l.get(@intCast(i)).set_f(v);
    }
    try expect_fails(capnp.get_as(List(bool), any));
    try expect_list(try capnp.get_as(List(u32), any), [_]u32{ 12573, 3251, 9238, 5832 });
    try expect_fails(capnp.get_as(List(capnp.Text), any));

    // Void to a pointer struct.
    try set_list(void, any, &.{ {}, {}, {}, {} });
    {
        const l = try capnp.get_as(List(t.TestLists.StructP), any);
        try testing.expectEqualStrings("", try l.get(0).get_f());
        for ([_][]const u8{ "foo", "bar", "baz", "qux" }, 0..) |v, i| try l.get(@intCast(i)).set_f(v);
    }
    try expect_fails(capnp.get_as(List(u16), any));
    try expect_list(try capnp.get_as(List(capnp.Text), any), [_][]const u8{ "foo", "bar", "baz", "qux" });

    // No side-grades between pointer and data lists.
    try set_text_list(any, &.{ "foo", "bar", "baz", "qux" });
    try expect_fails(capnp.get_as(List(u32), any));
    try set_list(u32, any, &.{ 12, 34, 56, 78 });
    try expect_fails(capnp.get_as(List(capnp.Text), any));
}

test "UpgradeUnion" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    (try mb.get_root(t.TestOldUnionVersion)).set_b(123);
    const root = try mb.get_root(t.TestNewUnionVersion);
    try testing.expectEqual(t.TestNewUnionVersion.Which.b, root.which());
    try testing.expectEqual(123, root.get_b());
}

fn check_all_zero(r: t.TestAllTypes.Reader) !void {
    try testing.expect(!r.get_bool_field());
    try testing.expectEqual(0, r.get_int64_field());
    try testing.expectEqual(0, r.get_u_int32_field());
    try testing.expectEqual(0, r.get_float64_field());
    try testing.expectEqualStrings("", try r.get_text_field());
    try testing.expectEqualStrings("", try r.get_data_field());
    try testing.expect(!r.has_struct_field());
    try testing.expectEqual(t.TestEnum.foo, r.get_enum_field());
    try testing.expectEqual(0, (try r.get_void_list()).len());
    try testing.expectEqual(0, (try r.get_int32_list()).len());
    try testing.expectEqual(0, (try r.get_text_list()).len());
    try testing.expectEqual(0, (try r.get_struct_list()).len());
}

test "ZeroOldObject" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try conformance.init_test_message(try mb.init_root(t.TestAllTypes));
    var snap: Snapshot = .{};
    try snap.init(&mb);
    const old_root = try snap.reader.get_root(t.TestAllTypes);
    try conformance.check_test_message(old_root);
    const old_sub = try old_root.get_struct_field();
    const old_sub2 = (try old_root.get_struct_list()).get(0);

    _ = try mb.init_root(t.TestAllTypes);
    try check_all_zero(old_root);
    try check_all_zero(old_sub);
    try check_all_zero(old_sub2);
    // Nothing but the new root's pointer and struct is left.
    for (mb.segment(0)[8..], 0..) |b, i| if (b != 0) {
        std.debug.print("nonzero byte {d}\n", .{i + 8});
        return error.TestUnexpectedResult;
    };
}

test "Has" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.init_root(t.TestAllTypes);
    try testing.expect(!root.has_text_field() and !root.has_data_field() and !root.has_struct_field() and !root.has_int32_list());
    try conformance.init_test_message(root);
    try testing.expect(root.has_text_field() and root.has_data_field() and root.has_struct_field() and root.has_int32_list());
}

test "HasEmptyStruct, HasEmptyList, HasEmptyStructList" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const any = try new_root(&mb);
    try testing.expect(any.is_null());
    _ = try capnp.init_as(t.TestEmptyStruct, any);
    try testing.expect(!any.is_null());
    try testing.expectEqual(2, segment_words(&mb, 0)); // the empty struct takes no space
    _ = try capnp.init_list(i32, any, 0);
    try testing.expect(!any.is_null());
    try testing.expectEqual(2, segment_words(&mb, 0));
    _ = try capnp.init_list(t.TestAllTypes, any, 0);
    try testing.expect(!any.is_null());
    try testing.expectEqual(3, segment_words(&mb, 0)); // just the list tag
}

test "VoidListAmplification" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    _ = try capnp.init_list(void, try new_root(&mb), 1 << 28);
    try testing.expectEqual(1, mb.segment_count());
    try testing.expect(segment_words(&mb, 0) < 16);

    var snap: Snapshot = .{};
    try snap.init(&mb);
    try expect_fails(capnp.read_as(List(t.TestAllTypes), try snap.any()));
    var copy = try capnp.MessageBuilder.init(gpa);
    defer copy.deinit();
    try expect_fails((try copy.root_pointer()).copy_from(snap.reader.root()));
}

test "EmptyStructListAmplification" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const outer = try capnp.init_list(List(t.TestEmptyStruct), try new_root(&mb), 500);
    for (0..500) |i| _ = try outer.init(@intCast(i), 1 << 28);
    try testing.expectEqual(1, mb.segment_count());

    var snap: Snapshot = .{};
    try snap.init(&mb);
    const l = try capnp.read_as(List(List(t.TestAllTypes)), try snap.any());
    try expect_fails(l.get(0));
    try expect_fails(l.get(10));
}

// As C++'s `zeroPointerAndFars`: an upgrade through a far pointer zeroes the
// old landing pad, so the message carries nothing that no pointer reaches.
test "an upgrade through a far pointer zeroes its landing pad" {
    for ([_]bool{ false, true }) |list| {
        var mb = try capnp.MessageBuilder.init(gpa);
        defer mb.deinit();
        mb.arena.next_size = 2;
        mb.arena.grow = false;
        const root = try (try mb.root_pointer()).init_struct(0, 1);
        const p = root.get_pointer(0);
        if (list) {
            const l = try p.init_list(.four_bytes, 2);
            l.write_data(u32, 0, 7);
            const upgraded = try p.get_list(.inline_composite, 1, 0, null);
            try testing.expectEqual(7, upgraded.get_struct(0).read_data(u32, 0, 0));
        } else {
            const old = try p.init_struct(1, 0);
            old.write_data(u64, 0, 0x1111, 0);
            const upgraded = try p.get_struct(2, 0, null);
            try testing.expectEqual(0x1111, upgraded.read_data(u64, 0, 0));
        }
        // Segment 1 held the pad and the old object.
        try testing.expect(std.mem.allEqual(u8, mb.segment(1), 0));
    }
}

// As in C++, a builder's getters fail on a capability pointer instead of
// replacing it with a new object.
test "builder getters fail on a capability pointer" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try (try mb.root_pointer()).init_struct(0, 3);
    // Capability pointers to index 0, as a payload's could hold.
    const seg: []u8 = @constCast(mb.segment(0));
    for (0..3) |i| std.mem.writeInt(u64, seg[8 + 8 * i ..][0..8], 3, .little);
    try testing.expectError(error.UnexpectedPointerType, root.get_pointer(0).get_struct(1, 0, null));
    try testing.expectError(error.UnexpectedPointerType, root.get_pointer(1).get_list(.byte, 0, 0, null));
    try testing.expectError(error.UnexpectedPointerType, root.get_pointer(2).get_text("dflt"));
    for (0..3) |i| try testing.expectEqual(3, std.mem.readInt(u64, seg[8 + 8 * i ..][0..8], .little));
}

test "a builder's buffer that is not whole words uses its whole words" {
    var buffer: [12]u8 align(8) = undefined;
    var mb = try capnp.MessageBuilder.init_buffer(gpa, &buffer);
    defer mb.deinit();
    const root = try (try mb.root_pointer()).init_struct(1, 0);
    root.write_data(u64, 0, 42, 0);
    try testing.expectEqual(42, root.read_data(u64, 0, 0));
}

// Not in C++, whose struct list builders have `setWithCaveats` instead.
test "a struct list element is set to a deep copy of a struct, in place" {
    var src = try capnp.MessageBuilder.init(gpa);
    defer src.deinit();
    const elems = try (try src.init_root(t.TestAllTypes)).init_struct_list(3);
    for (0..3) |i| {
        var buf: [16]u8 = undefined;
        const e = elems.get(@intCast(i));
        e.set_int32_field(@intCast(i + 1));
        try e.set_text_field(try std.fmt.bufPrint(&buf, "e{d}", .{i}));
        try (try e.init_struct_field()).set_text_field(try std.fmt.bufPrint(&buf, "nested{d}", .{i}));
    }
    var src_snap: Snapshot = .{};
    try src_snap.init(&src);
    const from = try (try src_snap.reader.get_root(t.TestAllTypes)).get_struct_list();

    // Copied in reverse into another message: each element and what it
    // points to arrive whole.
    var dst = try capnp.MessageBuilder.init(gpa);
    defer dst.deinit();
    const to = try (try dst.init_root(t.TestAllTypes)).init_struct_list(3);
    for (0..3) |i| try to.set(@intCast(i), from.get(@intCast(2 - i)));
    {
        var snap: Snapshot = .{};
        try snap.init(&dst);
        const got = try (try snap.reader.get_root(t.TestAllTypes)).get_struct_list();
        try testing.expectEqual(3, got.get(0).get_int32_field());
        try testing.expectEqualStrings("e2", try got.get(0).get_text_field());
        try testing.expectEqualStrings("nested2", try (try got.get(0).get_struct_field()).get_text_field());
        try testing.expectEqualStrings("nested0", try (try got.get(2).get_struct_field()).get_text_field());
    }

    // Overwriting an element with one that has no pointers clears its
    // pointers, and zeroes what they held so it never reaches the output.
    var bare = try capnp.MessageBuilder.init(gpa);
    defer bare.deinit();
    (try bare.init_root(t.TestAllTypes)).set_int64_field(-7);
    var bare_snap: Snapshot = .{};
    try bare_snap.init(&bare);
    try to.set(0, try bare_snap.reader.get_root(t.TestAllTypes));
    {
        var snap: Snapshot = .{};
        try snap.init(&dst);
        const got = (try (try snap.reader.get_root(t.TestAllTypes)).get_struct_list()).get(0);
        try testing.expectEqual(0, got.get_int32_field());
        try testing.expectEqual(-7, got.get_int64_field());
        try testing.expect(!got.has_text_field() and !got.has_struct_field());
        for (0..dst.segment_count()) |s|
            try testing.expect(std.mem.find(u8, dst.segment(s), "nested2") == null);
    }

    // Sizes differ: fields the destination lacks are dropped, and fields
    // the source lacks read as their defaults.
    var old = try capnp.MessageBuilder.init(gpa);
    defer old.deinit();
    const o = try old.init_root(Old);
    o.set_old1(5);
    try o.set_old2("kept");
    var old_snap: Snapshot = .{};
    try old_snap.init(&old);
    var mixed = try capnp.MessageBuilder.init(gpa);
    defer mixed.deinit();
    const any = (try mixed.init_root(t.TestAnyPointer)).get_any_pointer_field();
    const news = try capnp.init_list(New, any, 1);
    news.get(0).set_new1(1);
    try news.get(0).set_new2("stale");
    // The old message read as the new type: its sections are the old size.
    try news.set(0, try old_snap.reader.get_root(New));
    var mixed_snap: Snapshot = .{};
    try mixed_snap.init(&mixed);
    const n = (try capnp.read_as(List(New), try mixed_snap.any())).get(0);
    try testing.expectEqual(5, n.get_old1());
    try testing.expectEqualStrings("kept", try n.get_old2());
    try testing.expectEqual(987, n.get_new1());
    try testing.expectEqualStrings("baz", try n.get_new2());
}
