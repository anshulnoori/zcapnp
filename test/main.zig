//! Tests through generated code. Run with test/run.sh, which regenerates
//! test/gen first.

const std = @import("std");
const testing = std.testing;
const capnp = @import("capnp");
const ani = @import("gen/ani.capnp.zig");
const all = @import("gen/all.capnp.zig");
const imp = @import("gen/uses_import.capnp.zig");
const v1 = @import("gen/evolve_v1.capnp.zig");
const t = @import("gen/test.capnp.zig");
const gaps = @import("gen/gaps.capnp.zig");
const v2 = @import("gen/evolve_v2.capnp.zig");

const gpa = testing.allocator;

/// Frames a built message into bytes.
fn frame(mb: *capnp.MessageBuilder) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    try capnp.write_message(&out.writer, mb);
    return out.toOwnedSlice();
}

/// Reads a framed message from a stream that hands over `chunk` bytes per read.
fn read_chunked(bytes: []const u8, chunk: usize, options: capnp.ReaderOptions) !capnp.Message {
    var buf: [16]u8 = undefined;
    var r: testing.Reader = .init(&buf, &.{.{ .buffer = bytes }});
    r.artificial_limit = .limited(chunk);
    return capnp.read_message(gpa, &r.interface, options);
}

test "ani-tui: request and response round trip over a byte-at-a-time stream" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const resp = try mb.init_root(ani.Response);
    resp.set_id(99);
    const changes = try resp.init_changes(3);
    try testing.expectEqual(ani.Response.Which.changes, resp.which());

    const c0 = changes.get(0);
    const stamp = try c0.init_stamp();
    stamp.set_wall(-1_700_000_000_000);
    stamp.set_counter(3);
    stamp.set_device(0xdead_beef_cafe_f00d);
    c0.set_origin(1);
    c0.set_seq(2);
    c0.set_media_id(21);
    c0.set_status(.repeating);

    const c1 = changes.get(1);
    c1.set_media_id(-5);
    const res = c1.init_resume();
    res.set_episode(7);
    res.set_position(812.25);
    res.set_length(1420.5);

    const c2 = changes.get(2);
    c2.set_progress(12);
    c2.set_remove();

    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    for ([_]usize{ 1, 3, 4096 }) |chunk| {
        var msg = try read_chunked(bytes, chunk, .{});
        defer msg.deinit();
        const r = try msg.get_root(ani.Response);
        try testing.expectEqual(99, r.get_id());
        try testing.expectEqual(ani.Response.Which.changes, r.which());
        const list = try r.get_changes();
        try testing.expectEqual(3, list.len());

        const r0 = list.get(0);
        const s = try r0.get_stamp();
        try testing.expectEqual(-1_700_000_000_000, s.get_wall());
        try testing.expectEqual(3, s.get_counter());
        try testing.expectEqual(0xdead_beef_cafe_f00d, s.get_device());
        try testing.expectEqual(ani.Change.Which.status, r0.which());
        try testing.expectEqual(ani.ListStatus.repeating, r0.get_status());

        const r1 = list.get(1);
        try testing.expectEqual(-5, r1.get_media_id());
        try testing.expectEqual(ani.Change.Which.@"resume", r1.which());
        try testing.expectEqual(7, r1.get_resume().get_episode());
        try testing.expectEqual(812.25, r1.get_resume().get_position());
        try testing.expectEqual(1420.5, r1.get_resume().get_length());
        // A missing struct reads as its defaults.
        try testing.expect(!r1.has_stamp());
        try testing.expectEqual(0, (try r1.get_stamp()).get_wall());

        try testing.expectEqual(ani.Change.Which.remove, list.get(2).which());
    }
}

test "ani-tui: request union members, and copying a change from a reader" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const req = try mb.init_root(ani.Request);
    req.set_id(1);
    try req.set_hello("ani-tui 0.4");
    try testing.expectEqual(ani.Request.Which.hello, req.which());
    try testing.expectEqualStrings("ani-tui 0.4", try req.get_hello());
    req.set_changes_after(1234);
    try testing.expectEqual(ani.Request.Which.changes_after, req.which());

    // Build a change elsewhere, then copy it in as a sync server forwards one.
    var src = try capnp.MessageBuilder.init(gpa);
    defer src.deinit();
    const ch = try src.init_root(ani.Change);
    ch.set_seq(77);
    (try ch.init_stamp()).set_counter(4);
    ch.set_progress(9);
    const src_bytes = try frame(&src);
    defer gpa.free(src_bytes);
    var src_msg = try read_chunked(src_bytes, 4096, .{});
    defer src_msg.deinit();

    try req.set_change(try src_msg.get_root(ani.Change));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.get_root(ani.Request);
    try testing.expectEqual(ani.Request.Which.change, r.which());
    const c = try r.get_change();
    try testing.expectEqual(77, c.get_seq());
    try testing.expectEqual(4, (try c.get_stamp()).get_counter());
    try testing.expectEqual(ani.Change.Which.progress, c.which());
    try testing.expectEqual(9, c.get_progress());
}

fn fill_all_types(b: all.AllTypes.Builder) !void {
    b.set_bool_field(true);
    b.set_int8_field(-8);
    b.set_int16_field(-16000);
    b.set_int32_field(-32_000_000);
    b.set_int64_field(std.math.minInt(i64));
    b.set_uint8_field(250);
    b.set_uint16_field(65000);
    b.set_uint32_field(4_000_000_000);
    b.set_uint64_field(std.math.maxInt(u64));
    b.set_float32_field(-1.25);
    b.set_float64_field(6.02214076e23);
    try b.set_text_field("héllo");
    try b.set_data_field(&.{ 0, 1, 2, 255 });
    const inner = try b.init_struct_field();
    inner.set_n(5);
    try inner.set_label("five");
    b.set_enum_field(.blue);

    const bools = try b.init_bool_list(10);
    for (0..10) |i| bools.set(@intCast(i), i % 3 == 0);
    const i8s = try b.init_int8_list(2);
    i8s.set(0, -1);
    i8s.set(1, 127);
    const i16s = try b.init_int16_list(1);
    i16s.set(0, -300);
    const i32s = try b.init_int32_list(3);
    for (0..3) |i| i32s.set(@intCast(i), @as(i32, @intCast(i)) * -100);
    const i64s = try b.init_int64_list(1);
    i64s.set(0, 1 << 40);
    const u64s = try b.init_uint64_list(1);
    u64s.set(0, 1 << 63);
    const f32s = try b.init_float32_list(1);
    f32s.set(0, 0.5);
    const f64s = try b.init_float64_list(2);
    f64s.set(0, -0.0);
    f64s.set(1, std.math.inf(f64));
    const texts = try b.init_text_list(3);
    try texts.set(0, "");
    try texts.set(1, "one");
    try texts.set(2, "two two");
    const datas = try b.init_data_list(1);
    try datas.set(0, "\x00\x01");
    const structs = try b.init_struct_list(2);
    structs.get(0).set_n(10);
    try structs.get(1).set_label("second");
    const enums = try b.init_enum_list(3);
    enums.set(0, .green);
    enums.set(1, .red);
    enums.set(2, @fromBackingInt(9)); // a value from a newer schema
    _ = try b.init_void_list(1000);
    const nested = try b.init_nested_list(2);
    const n0 = try nested.init(0, 2);
    n0.set(0, 1);
    n0.set(1, 2);
    _ = try nested.init(1, 0);
    try (b.get_any_field()).set_text("any");
    const self = try b.init_self();
    self.set_int32_field(123);
}

fn check_all_types(r: all.AllTypes.Reader) !void {
    try testing.expect(r.get_bool_field());
    try testing.expectEqual(-8, r.get_int8_field());
    try testing.expectEqual(-16000, r.get_int16_field());
    try testing.expectEqual(-32_000_000, r.get_int32_field());
    try testing.expectEqual(std.math.minInt(i64), r.get_int64_field());
    try testing.expectEqual(250, r.get_uint8_field());
    try testing.expectEqual(65000, r.get_uint16_field());
    try testing.expectEqual(4_000_000_000, r.get_uint32_field());
    try testing.expectEqual(std.math.maxInt(u64), r.get_uint64_field());
    try testing.expectEqual(-1.25, r.get_float32_field());
    try testing.expectEqual(6.02214076e23, r.get_float64_field());
    try testing.expectEqualStrings("héllo", try r.get_text_field());
    try testing.expectEqualSlices(u8, &.{ 0, 1, 2, 255 }, try r.get_data_field());
    const inner = try r.get_struct_field();
    try testing.expectEqual(5, inner.get_n());
    try testing.expectEqualStrings("five", try inner.get_label());
    try testing.expectEqual(all.Color.blue, r.get_enum_field());

    const bools = try r.get_bool_list();
    try testing.expectEqual(10, bools.len());
    for (0..10) |i| try testing.expectEqual(i % 3 == 0, bools.get(@intCast(i)));
    try testing.expectEqual(127, (try r.get_int8_list()).get(1));
    try testing.expectEqual(-300, (try r.get_int16_list()).get(0));
    try testing.expectEqual(-200, (try r.get_int32_list()).get(2));
    try testing.expectEqual(1 << 40, (try r.get_int64_list()).get(0));
    try testing.expectEqual(1 << 63, (try r.get_uint64_list()).get(0));
    try testing.expectEqual(0.5, (try r.get_float32_list()).get(0));
    try testing.expect(std.math.isNegativeZero((try r.get_float64_list()).get(0)));
    try testing.expect(std.math.isPositiveInf((try r.get_float64_list()).get(1)));
    const texts = try r.get_text_list();
    try testing.expectEqualStrings("", try texts.get(0));
    try testing.expectEqualStrings("two two", try texts.get(2));
    try testing.expectEqualSlices(u8, "\x00\x01", try (try r.get_data_list()).get(0));
    const structs = try r.get_struct_list();
    try testing.expectEqual(10, structs.get(0).get_n());
    try testing.expectEqualStrings("second", try structs.get(1).get_label());
    const enums = try r.get_enum_list();
    try testing.expectEqual(all.Color.green, enums.get(0));
    try testing.expectEqual(9, @backingInt(enums.get(2)));
    try testing.expectEqual(1000, (try r.get_void_list()).len());
    const nested = try r.get_nested_list();
    try testing.expectEqual(2, (try nested.get(0)).get(1));
    try testing.expectEqual(0, (try nested.get(1)).len());
    try testing.expectEqualStrings("any", try r.get_any_field().get_text(""));
    try testing.expectEqual(123, (try r.get_self()).get_int32_field());
}

test "every field type round trips, in one segment and across many" {
    for ([_]u32{ 1024, 1 }) |segment_words| {
        var mb = try capnp.MessageBuilder.init(gpa);
        defer mb.deinit();
        // One-word segments put nearly every object behind a far pointer.
        mb.arena.next_size = segment_words;
        mb.arena.grow = false;
        try fill_all_types(try mb.init_root(all.AllTypes));
        if (segment_words == 1) try testing.expect(mb.segment_count() > 20);
        const bytes = try frame(&mb);
        defer gpa.free(bytes);
        var msg = try read_chunked(bytes, 7, .{});
        defer msg.deinit();
        try check_all_types(try msg.get_root(all.AllTypes));

        // A deep copy keeps every value.
        var copy = try capnp.MessageBuilder.init(gpa);
        defer copy.deinit();
        try copy.set_root(all.AllTypes, try msg.get_root(all.AllTypes));
        const copy_bytes = try frame(&copy);
        defer gpa.free(copy_bytes);
        var copy_msg = try read_chunked(copy_bytes, 4096, .{});
        defer copy_msg.deinit();
        try check_all_types(try copy_msg.get_root(all.AllTypes));
    }
}

test "init_buffer writes the first segment into the caller's buffer" {
    var buf: [64]u64 align(8) = undefined;
    const bytes = std.mem.sliceAsBytes(&buf);
    var mb = try capnp.MessageBuilder.init_buffer(gpa, bytes);
    defer mb.deinit();
    const h = try mb.init_root(ani.Hlc);
    h.set_counter(5);
    try testing.expectEqual(5, h.get_counter());
    try testing.expectEqual(bytes.ptr, mb.segment(0).ptr);
}

test "a builder writes text and data in place, as C++ builders do" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const b = try mb.init_root(all.AllTypes);
    const text = try b.init_text_field(3);
    try testing.expectEqualSlices(u8, &.{ 0, 0, 0 }, text);
    @memcpy(text, "abc");
    @memcpy(try b.init_data_field(2), &[_]u8{ 1, 2 });
    (try b.get_data_field())[1] = 7;
    const list = try b.init_data_list(1);
    try list.set(0, "ab");
    (try list.get(0))[0] = 'x';
    try (b.get_any_field()).set_data("cd");
    (try capnp.get_as(capnp.Data, b.get_any_field()))[1] = 'y';
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.get_root(all.AllTypes);
    try testing.expectEqualStrings("abc", try r.get_text_field());
    try testing.expectEqualSlices(u8, &.{ 1, 7 }, try r.get_data_field());
    try testing.expectEqualStrings("xb", try (try r.get_data_list()).get(0));
    try testing.expectEqualStrings("cy", try capnp.read_as(capnp.Data, r.get_any_field()));

    // A default copied into the message is the message's to change.
    var mbd = try capnp.MessageBuilder.init(gpa);
    defer mbd.deinit();
    (try (try mbd.init_root(all.Defaults)).get_data_field())[0] = 0;
    const bytes_d = try frame(&mbd);
    defer gpa.free(bytes_d);
    var msg_d = try read_chunked(bytes_d, 4096, .{});
    defer msg_d.deinit();
    const rd = try msg_d.get_root(all.Defaults);
    try testing.expectEqualSlices(u8, &.{ 0, 0xad, 0xbe, 0xef }, try rd.get_data_field());
    const empty: all.Defaults.Reader = .{ ._r = .{} };
    try testing.expectEqualSlices(u8, &.{ 0xde, 0xad, 0xbe, 0xef }, try empty.get_data_field());
}

test "defaults: empty structs read schema defaults, and setting zero is not default" {
    const r: all.Defaults.Reader = .{ ._r = .{} };
    try testing.expect(r.get_bool_field());
    try testing.expectEqual(-123, r.get_int8_field());
    try testing.expectEqual(-12345, r.get_int16_field());
    try testing.expectEqual(-12345678, r.get_int32_field());
    try testing.expectEqual(-123456789012345, r.get_int64_field());
    try testing.expectEqual(234, r.get_uint8_field());
    try testing.expectEqual(45678, r.get_uint16_field());
    try testing.expectEqual(3456789012, r.get_uint32_field());
    try testing.expectEqual(12345678901234567890, r.get_uint64_field());
    try testing.expectEqual(1234.5, r.get_float32_field());
    try testing.expectEqual(-123e45, r.get_float64_field());
    try testing.expectEqualStrings("foo\nbar \"q\"", try r.get_text_field());
    try testing.expectEqualSlices(u8, &.{ 0xde, 0xad, 0xbe, 0xef }, try r.get_data_field());
    const inner = try r.get_struct_field();
    try testing.expectEqual(7, inner.get_n());
    try testing.expectEqualStrings("seven", try inner.get_label());
    try testing.expectEqual(all.Color.blue, r.get_enum_field());
    const ints = try r.get_int32_list();
    try testing.expectEqual(3, ints.len());
    try testing.expectEqual(3, ints.get(2));
    try testing.expectEqualStrings("bc", try (try r.get_text_list()).get(1));
    try testing.expectEqualStrings("two", try (try r.get_struct_list()).get(1).get_label());
    try testing.expect(std.math.isNan(r.get_nan_field()));
    try testing.expect(std.math.isNegativeInf(r.get_inf_field()));

    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const b = try mb.init_root(all.Defaults);
    try testing.expectEqual(-123, b.get_int8_field());
    b.set_int8_field(0);
    b.set_bool_field(false);
    b.set_enum_field(.red);
    // Builders copy pointer defaults on first access.
    const bl = try b.get_struct_list();
    try testing.expectEqual(2, bl.len());
    bl.get(0).set_n(100);
    const bs = try b.get_struct_field();
    try testing.expectEqual(7, bs.get_n());
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const rr = try msg.get_root(all.Defaults);
    try testing.expectEqual(0, rr.get_int8_field());
    try testing.expect(!rr.get_bool_field());
    try testing.expectEqual(all.Color.red, rr.get_enum_field());
    try testing.expectEqual(100, (try rr.get_struct_list()).get(0).get_n());
    try testing.expectEqual(-12345, rr.get_int16_field());
}

test "groups and named unions" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const g = try mb.init_root(all.Groups);
    try testing.expectEqual(9, g.get_point().get_y());
    g.get_point().set_x(3);
    try g.get_point().set_name("p");
    g.get_shape().init_circle().set_radius(2.5);
    try testing.expectEqual(all.Groups.Shape.Which.circle, g.get_shape().which());
    try g.set_b("bee");
    try testing.expectEqual(all.Groups.Which.b, g.which());

    // initPoint resets the group's fields to their defaults.
    const p = g.init_point();
    try testing.expectEqual(0, p.get_x());
    try testing.expectEqual(9, p.get_y());
    try testing.expect(!p.has_name());
    p.set_y(4);

    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.get_root(all.Groups);
    try testing.expectEqual(4, r.get_point().get_y());
    try testing.expectEqual(all.Groups.Shape.Which.circle, r.get_shape().which());
    try testing.expectEqual(2.5, r.get_shape().get_circle().get_radius());
    try testing.expectEqualStrings("bee", try r.get_b());
}

test "constants, nested types, keyword names, imports, and generic fields" {
    try testing.expectEqual(42, all.answer);
    try testing.expectEqualStrings("hi", all.greeting);
    try testing.expectEqual(3.14159, all.pi);
    try testing.expectEqual(all.Color.green, all.favorite);
    try testing.expectEqualStrings("origin", try all.origin().get_label());
    try testing.expectEqual(7, all.primes().get(3));
    try testing.expectEqualSlices(u8, &.{ 1, 2 }, all.blob);

    const o: all.Outer.Reader = .{ ._r = .{} };
    try testing.expectEqual(all.Outer.Nested.Mode.off, (try o.get_nested()).get_mode());
    try testing.expectEqualStrings("", try o.get_error());
    try testing.expectEqual(0, o.get_type());

    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const w = try mb.init_root(imp.Wrapper);
    (try w.init_inner()).set_n(3);
    w.set_color(.blue);
    (try w.init_colors(1)).set(0, .green);
    try testing.expectEqual(all.Color.blue, w.get_color());

    const ug = try mb.init_root(all.UsesGeneric);
    const gen = try ug.init_g();
    gen.set_count(2);
    const inner = try gen.get_value().init_struct(all.Inner.data_words, all.Inner.ptr_count);
    (all.Inner.Builder{ ._b = inner }).set_n(11);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try (try msg.get_root(all.UsesGeneric)).get_g();
    try testing.expectEqual(2, r.get_count());
    const ir: all.Inner.Reader = .{ ._r = try r.get_value().get_struct(null) };
    try testing.expectEqual(11, ir.get_n());
}

test "evolution: an old reader reads a new message" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.init_root(v2.Record);
    rec.set_id(1);
    try rec.set_name("new");
    rec.set_kind(.c);
    rec.set_added(5);
    const items = try rec.init_items(2);
    items.get(0).set_id(10);
    items.get(0).set_price(9.5);
    try items.get(1).set_name("second");
    _ = try items.get(1).init_tags(1);
    (try rec.init_z()).set_id(3);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);

    var msg = try read_chunked(bytes, 5, .{});
    defer msg.deinit();
    const old = try msg.get_root(v1.Record);
    try testing.expectEqual(1, old.get_id());
    try testing.expectEqualStrings("new", try old.get_name());
    // An enumerant the old schema does not know reads as its number.
    try testing.expectEqual(2, @backingInt(old.get_kind()));
    // So does a union member it does not know.
    try testing.expectEqual(2, @backingInt(old.which()));
    const old_items = try old.get_items();
    try testing.expectEqual(2, old_items.len());
    try testing.expectEqual(10, old_items.get(0).get_id());
    try testing.expectEqualStrings("second", try old_items.get(1).get_name());

    // An old server forwarding the message keeps the fields it cannot see.
    var fwd = try capnp.MessageBuilder.init(gpa);
    defer fwd.deinit();
    try fwd.set_root(v1.Record, old);
    const fwd_bytes = try frame(&fwd);
    defer gpa.free(fwd_bytes);
    var fwd_msg = try read_chunked(fwd_bytes, 4096, .{});
    defer fwd_msg.deinit();
    const again = try fwd_msg.get_root(v2.Record);
    try testing.expectEqual(5, again.get_added());
    try testing.expectEqual(9.5, (try again.get_items()).get(0).get_price());
    try testing.expectEqual(3, (try again.get_z()).get_id());
}

test "evolution: a new reader reads an old message, and a new builder upgrades it" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.init_root(v1.Record);
    rec.set_id(2);
    try rec.set_y("why");
    const items = try rec.init_items(2);
    items.get(0).set_id(20);
    try items.get(1).set_name("old item");
    const small = try rec.init_small(2);
    small.set(0, 7);
    small.set(1, 8);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);

    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.get_root(v2.Record);
    try testing.expectEqual(2, r.get_id());
    try testing.expectEqual(77, r.get_added());
    try testing.expectEqualStrings("default note", try r.get_note());
    try testing.expectEqual(v2.Record.Which.y, r.which());
    try testing.expectEqualStrings("why", try r.get_y());
    const ri = try r.get_items();
    try testing.expectEqual(1.5, ri.get(0).get_price());
    try testing.expectEqual(0, (try ri.get(1).get_tags()).len());
    try testing.expect(!r.has_extra());
    try testing.expectEqual(0, (try r.get_extra()).get_id());

    // Copy the old record into a new builder, then write the new fields.
    // One-word segments are always full, so moved pointers need double-far
    // landing pads.
    for ([_]u32{ 8, 1 }) |segment_words| try upgrade_copy(r, segment_words);
}

fn upgrade_copy(r: v2.Record.Reader, segment_words: u32) !void {
    var nb = try capnp.MessageBuilder.init(gpa);
    defer nb.deinit();
    nb.arena.next_size = segment_words;
    nb.arena.grow = false;
    try nb.set_root(v2.Record, r);
    const b = try nb.get_root(v2.Record);
    try testing.expectEqual(77, b.get_added());
    b.set_added(1);
    const bi = try b.get_items();
    bi.get(1).set_price(2.25);
    const tags = try bi.get(1).init_tags(1);
    try tags.set(0, "t");
    try b.set_note("n");
    const nbytes = try frame(&nb);
    defer gpa.free(nbytes);
    var nmsg = try read_chunked(nbytes, 4096, .{});
    defer nmsg.deinit();
    const nr = try nmsg.get_root(v2.Record);
    try testing.expectEqual(1, nr.get_added());
    try testing.expectEqualStrings("why", try nr.get_y());
    const nri = try nr.get_items();
    try testing.expectEqual(20, nri.get(0).get_id());
    try testing.expectEqualStrings("old item", try nri.get(1).get_name());
    try testing.expectEqual(2.25, nri.get(1).get_price());
    try testing.expectEqualStrings("t", try (try nri.get(1).get_tags()).get(0));
    try testing.expectEqualStrings("n", try nr.get_note());
    // And the old reader still reads it.
    const or_ = try nmsg.get_root(v1.Record);
    try testing.expectEqualStrings("old item", try (try or_.get_items()).get(1).get_name());
}

test "evolution: a list of primitives upgrades to a list of structs" {
    // List(UInt32) was written; a reader may read it as List(Item) whose
    // first field is wider. Here the element is too narrow for Item.id, so it
    // reads as zero, while the list length survives.
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.init_root(v1.Record);
    const small = try rec.init_small(3);
    small.set(2, 5);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, 4096, .{});
    defer msg.deinit();
    const p = (try msg.get_root(v1.Record))._r.get_pointer(3);
    const as_structs = try capnp.read_list(v1.Item, p, null);
    try testing.expectEqual(3, as_structs.len());
    try testing.expectEqual(0, as_structs.get(2).get_id());
    // Reading it as text fails instead of returning garbage.
    try testing.expectError(error.IncompatibleListType, capnp.read_list(capnp.Text, p, null));
}

test "framing: frame_size and parse_frame read a message in place" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 2;
    try fill_all_types(try mb.init_root(all.AllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    try testing.expectEqual(null, try capnp.frame_size(bytes[0..3], .{}));
    const size = (try capnp.frame_size(bytes, .{})).?;
    try testing.expectEqual(bytes.len, size);
    var segs: [capnp.max_segments][]const u8 = undefined;
    var parsed = try capnp.parse_frame(bytes, &segs, .{});
    try testing.expectEqual(bytes.len, parsed.len);
    try check_all_types(try parsed.reader.get_root(all.AllTypes));
    try testing.expectError(error.EndOfStream, capnp.parse_frame(bytes[0 .. bytes.len - 8], &segs, .{}));
}

test "framing: two messages back to back, then a clean end of stream" {
    var a = try capnp.MessageBuilder.init(gpa);
    defer a.deinit();
    (try a.init_root(ani.Hlc)).set_counter(1);
    var b = try capnp.MessageBuilder.init(gpa);
    defer b.deinit();
    (try b.init_root(ani.Hlc)).set_counter(2);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try capnp.write_message(&out.writer, &a);
    try capnp.write_message(&out.writer, &b);
    var buf: [8]u8 = undefined;
    var r: testing.Reader = .init(&buf, &.{ .{ .buffer = out.written()[0..5] }, .{ .buffer = out.written()[5..] } });
    for ([_]u32{ 1, 2 }) |want| {
        var m = try capnp.read_message(gpa, &r.interface, .{});
        defer m.deinit();
        try testing.expectEqual(want, (try m.get_root(ani.Hlc)).get_counter());
    }
    try testing.expectError(error.EndOfStream, capnp.read_message(gpa, &r.interface, .{}));
}

// ---------------------------------------------------------------------------
// Hostile input

fn struct_ptr(offset: i32, dw: u16, pc: u16) u64 {
    return @as(u64, @as(u32, @bitCast(offset << 2))) | (@as(u64, dw) << 32) | (@as(u64, pc) << 48);
}

fn list_ptr(offset: i32, es: u3, n: u29) u64 {
    return 1 | @as(u64, @as(u32, @bitCast(offset << 2))) | (@as(u64, es) << 32) | (@as(u64, n) << 35);
}

fn far_ptr(segment: u32, pad: u29, double: bool) u64 {
    return 2 | (@as(u64, @intFromBool(double)) << 2) | (@as(u64, pad) << 3) | (@as(u64, segment) << 32);
}

fn expect_root_error(expected: anyerror, words: []const u64, options: capnp.ReaderOptions) !void {
    const bytes = std.mem.sliceAsBytes(words);
    const segs = [_][]const u8{bytes};
    var mr = try capnp.MessageReader.init(&segs, options);
    try testing.expectError(expected, walk_all(&mr));
}

/// Reads every field of an AllTypes root, the way a server reading a
/// request would.
fn walk_all(mr: *capnp.MessageReader) !void {
    const r = try mr.get_root(all.AllTypes);
    try walk_all_types(r);
}

fn walk_all_types(r: all.AllTypes.Reader) anyerror!void {
    _ = r.get_int64_field();
    _ = try r.get_text_field();
    _ = try r.get_data_field();
    _ = try (try r.get_struct_field()).get_label();
    const texts = try r.get_text_list();
    for (0..texts.len()) |i| _ = try texts.get(@intCast(i));
    const structs = try r.get_struct_list();
    for (0..structs.len()) |i| _ = try structs.get(@intCast(i)).get_label();
    const nested = try r.get_nested_list();
    for (0..nested.len()) |i| {
        const l = try nested.get(@intCast(i));
        for (0..l.len()) |j| _ = l.get(@intCast(j));
    }
    const bools = try r.get_bool_list();
    for (0..bools.len()) |i| _ = bools.get(@intCast(i));
    _ = try r.get_void_list();
    if (r.has_self()) try walk_all_types(try r.get_self());
}

test "hostile: pointers outside the segment fail" {
    // Root struct claims 4 data words, the segment has 1.
    try expect_root_error(error.PointerOutOfBounds, &.{struct_ptr(0, 4, 0)}, .{});
    // Root struct points backwards past the segment start.
    try expect_root_error(error.PointerOutOfBounds, &.{ struct_ptr(-5, 1, 0), 0 }, .{});
    // Text longer than the segment. AllTypes has 19 pointers; textField is
    // pointer 0, at word 1.
    try expect_root_error(error.PointerOutOfBounds, &([_]u64{ struct_ptr(0, 0, 19), list_ptr(18, 2, 100) } ++ @as([18]u64, @splat(0))), .{});
    // Far pointer to a segment that does not exist.
    try expect_root_error(error.InvalidPointer, &.{ 2 | (7 << 32), 0 }, .{});
    // Far pointer whose landing pad is past the end of its segment.
    try expect_root_error(error.PointerOutOfBounds, &.{ 2 | (100 << 3), 0 }, .{});
    // Text that is not NUL-terminated.
    try expect_root_error(error.InvalidText, &([_]u64{ struct_ptr(0, 0, 19), list_ptr(18, 2, 2) } ++ @as([18]u64, @splat(0)) ++ [_]u64{0x4141}), .{});
}

test "hostile: a struct that contains itself hits the nesting limit" {
    // AllTypes.self is pointer 18, at word 19. Point it back at the root.
    var words: [20]u64 = @splat(0);
    words[0] = struct_ptr(0, 0, 19);
    words[19] = struct_ptr(-19, 0, 19);
    try expect_root_error(error.NestingLimitExceeded, &words, .{});
}

test "hostile: many pointers to one object hit the traversal limit" {
    // textList (pointer 11, word 12) holds 1000 pointers to one 1000-word
    // text at word 1020: 2020 words that read as a million.
    var words: [2020]u64 = @splat(0);
    words[0] = struct_ptr(0, 0, 19);
    words[12] = list_ptr(7, 6, 1000);
    for (0..1000) |i| words[20 + i] = list_ptr(@intCast(999 - i), 2, 8000);
    try expect_root_error(error.TraversalLimitExceeded, &words, .{ .traversal_limit_words = 1 << 19 });
}

test "limits: text in a struct at the nesting limit reads, as in C++" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.init_root(all.AllTypes);
    try (try root.init_struct_field()).set_label("deep");
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    // The root and its struct field take both levels; text has no children.
    var r: std.Io.Reader = .fixed(bytes);
    var m = try capnp.read_message(gpa, &r, .{ .nesting_limit = 2 });
    defer m.deinit();
    const inner = try (try m.get_root(all.AllTypes)).get_struct_field();
    try testing.expectEqualStrings("deep", try inner.get_label());
}

test "limits: a struct in a list takes a nesting level, as in C++" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const list = try (try mb.init_root(all.AllTypes)).init_struct_list(1);
    try list.get(0).set_label("element");
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    // The root, the list, and its element each take a level.
    var r: std.Io.Reader = .fixed(bytes);
    var m = try capnp.read_message(gpa, &r, .{ .nesting_limit = 2 });
    defer m.deinit();
    try testing.expectError(error.NestingLimitExceeded, (try m.get_root(all.AllTypes)).get_struct_list());
    r = .fixed(bytes);
    var m3 = try capnp.read_message(gpa, &r, .{ .nesting_limit = 3 });
    defer m3.deinit();
    const elements = try (try m3.get_root(all.AllTypes)).get_struct_list();
    try testing.expectEqualStrings("element", try elements.get(0).get_label());
}

/// A frame of `count` segments of one zero word each.
fn frame_of_segments(count: u32) ![]u8 {
    const table = std.mem.alignForward(usize, 4 + 4 * @as(usize, count), 8);
    const bytes = try gpa.alloc(u8, table + 8 * @as(usize, count));
    @memset(bytes, 0);
    std.mem.writeInt(u32, bytes[0..4], count - 1, .little);
    for (0..count) |i| std.mem.writeInt(u32, bytes[4 + 4 * i ..][0..4], 1, .little);
    return bytes;
}

test "hostile: framing allows 511 segments, as C++ does, and no more" {
    const ok = try frame_of_segments(511);
    defer gpa.free(ok);
    var r: std.Io.Reader = .fixed(ok);
    var m = try capnp.read_message(gpa, &r, .{});
    m.deinit();
    const too_many = try frame_of_segments(512);
    defer gpa.free(too_many);
    r = .fixed(too_many);
    try testing.expectError(error.TooManySegments, capnp.read_message(gpa, &r, .{}));
    try testing.expectError(error.TooManySegments, capnp.frame_size(too_many[0..8], .{}));
}

test "hostile: framing refuses absurd segment tables before allocating" {
    var huge = @as([16]u8, @splat(0));
    std.mem.writeInt(u32, huge[0..4], 0, .little);
    std.mem.writeInt(u32, huge[4..8], 0xffff_ffff, .little);
    var r: std.Io.Reader = .fixed(&huge);
    try testing.expectError(error.MessageTooLarge, capnp.read_message(testing.failing_allocator, &r, .{}));
    var many = @as([8]u8, @splat(0));
    std.mem.writeInt(u32, many[0..4], 100_000, .little);
    r = .fixed(&many);
    try testing.expectError(error.TooManySegments, capnp.read_message(testing.failing_allocator, &r, .{}));
    // A table that promises more bytes than arrive.
    var short = @as([16]u8, @splat(0));
    std.mem.writeInt(u32, short[4..8], 3, .little);
    r = .fixed(&short);
    try testing.expectError(error.TruncatedMessage, capnp.read_message(gpa, &r, .{}));
}

test "hostile: random corruption of a valid message never crashes" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 16;
    try fill_all_types(try mb.init_root(all.AllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    const copy = try gpa.alloc(u8, bytes.len);
    defer gpa.free(copy);

    var prng = std.Random.DefaultPrng.init(0x5eed);
    const rand = prng.random();
    var outcomes = @as([2]usize, @splat(0));
    for (0..20_000) |_| {
        @memcpy(copy, bytes);
        const flips = rand.intRangeAtMost(usize, 1, 8);
        for (0..flips) |_| {
            const at = rand.uintLessThan(usize, copy.len);
            copy[at] = switch (rand.uintLessThan(u8, 3)) {
                0 => rand.int(u8),
                1 => copy[at] ^ (@as(u8, 1) << rand.int(u3)),
                else => 0xff,
            };
        }
        var r: std.Io.Reader = .fixed(copy);
        var msg = capnp.read_message(gpa, &r, .{ .traversal_limit_words = 1 << 16 }) catch {
            outcomes[0] += 1;
            continue;
        };
        defer msg.deinit();
        const root = msg.get_root(all.AllTypes) catch {
            outcomes[0] += 1;
            continue;
        };
        if (walk_all_types(root)) |_| outcomes[1] += 1 else |_| outcomes[0] += 1;
    }
    // Both paths ran: some corruptions are caught, some are harmless.
    try testing.expect(outcomes[0] > 0 and outcomes[1] > 0);
}

// get_list must charge nesting. A pointer list whose only element
// points back at the list itself nests forever.
test "hostile: a list of pointers that contains itself hits the nesting limit" {
    var words = [_]u64{
        struct_ptr(0, 0, 1), // root: no data, one pointer at word 1
        list_ptr(0, 6, 1), // pointer 0: list of 1 pointer at word 2
        list_ptr(-1, 6, 1), // element 0: points back at word 2
    };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    var p = (try mr.root().get_struct(null)).get_pointer(0);
    const err = for (0..1000) |_| {
        const l = p.get_list(.pointer, null) catch |e| break e;
        p = l.get_pointer(0);
    } else error.NoLimit;
    try testing.expectEqual(error.NestingLimitExceeded, err);
    // total_size and canonicalize recurse through the same lists.
    mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expectError(error.NestingLimitExceeded, capnp.total_size(mr.root()));
}

// a double-far landing pad is two words; one word at the end of its
// segment is out of bounds.
test "hostile: a double-far landing pad cut by the segment end fails" {
    var seg0 = [_]u64{far_ptr(1, 0, true)};
    var seg1 = [_]u64{far_ptr(0, 0, false)};
    const segs = [_][]const u8{ std.mem.sliceAsBytes(&seg0), std.mem.sliceAsBytes(&seg1) };
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expectError(error.PointerOutOfBounds, mr.root().get_struct(null));
}

// the first word of a double-far landing pad must be a single far
// pointer, as the encoding spec says.
test "hostile: a double-far pad that is itself double-far is invalid" {
    var seg0 = [_]u64{far_ptr(1, 0, true)};
    var seg1 = [_]u64{ far_ptr(1, 2, true), struct_ptr(0, 0, 0), 0 };
    const segs = [_][]const u8{ std.mem.sliceAsBytes(&seg0), std.mem.sliceAsBytes(&seg1) };
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expectError(error.InvalidPointer, mr.root().get_struct(null));
}

// a capability index equal to the table's count names no capability.
test "hostile: a capability index past the cap table fails" {
    var buffer: [4]capnp.rpc.Client = @splat(.{});
    var table: capnp.CapTable = .{ .clients = &buffer, .count = 1 };
    var words = [_]u64{ struct_ptr(0, 0, 1), 3 | (@as(u64, 1) << 32) };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    mr.cap_table = &table;
    const s = try mr.root().get_struct(null);
    try testing.expectError(error.InvalidCapability, s.get_pointer(0).get_capability());
}

// the reserved bits of a capability pointer must be zero.
test "hostile: a capability pointer with reserved bits set fails" {
    var buffer: [1]capnp.rpc.Client = @splat(.{});
    var table: capnp.CapTable = .{ .clients = &buffer, .count = 1 };
    var words = [_]u64{ struct_ptr(0, 0, 1), 3 | (1 << 2) };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    mr.cap_table = &table;
    const s = try mr.root().get_struct(null);
    try testing.expectError(error.InvalidCapability, s.get_pointer(0).get_capability());
}

// parse_frame must not write past the caller's segment array.
test "hostile: parse_frame with too small a segment array fails" {
    var bytes: [32]u8 = @splat(0);
    std.mem.writeInt(u32, bytes[0..4], 1, .little); // two segments
    std.mem.writeInt(u32, bytes[4..8], 1, .little);
    std.mem.writeInt(u32, bytes[8..12], 1, .little);
    var segments: [1][]const u8 = undefined;
    try testing.expectError(error.TooManySegments, capnp.parse_frame(&bytes, &segments, .{}));
}

// unpack refuses a run that continues past the words asked for.
test "hostile: unpack refuses a zero run past the end" {
    const packed_bytes = [_]u8{ 0, 5 }; // one zero word, then five more
    var r: std.Io.Reader = .fixed(&packed_bytes);
    var out: [8]u8 = undefined;
    try testing.expectError(error.InvalidPackedInput, capnp.unpack(&r, &out));
}

// a zero run holds up to 255 further words, as in C++.
test "hostile: pack writes the longest zero run C++ writes" {
    const zeros: [300 * 8]u8 = @splat(0);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try capnp.pack(&out.writer, &zeros);
    try testing.expectEqualSlices(u8, &.{ 0, 255, 0, 43 }, out.written());
}

test "a message moved after get_root still reads" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    try fill_all_types(try mb.init_root(all.AllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var r: std.Io.Reader = .fixed(bytes);
    // Moved into a list that grows: each growth moves it again.
    var list: std.ArrayList(capnp.Message) = .empty;
    defer {
        for (list.items) |*m| m.deinit();
        list.deinit(gpa);
    }
    try list.append(gpa, try capnp.read_message(gpa, &r, .{}));
    const root = try list.items[0].get_root(all.AllTypes);
    for (0..64) |_| {
        r = .fixed(bytes);
        try list.append(gpa, try capnp.read_message(gpa, &r, .{}));
    }
    try check_all_types(root);
}

/// A root struct whose pointer holds `depth` nested lists: pointer lists
/// (`List(List(...(Text)))`), or struct lists whose struct points at the next.
fn nested_lists(mb: *capnp.MessageBuilder, structs: bool, depth: u32) !void {
    const root = try (try mb.root_pointer()).init_struct(0, 1);
    var p = root.get_pointer(0);
    for (0..depth) |_| {
        if (structs) {
            p = (try p.init_struct_list(1, 0, 1)).get_struct(0).get_pointer(0);
        } else {
            p = (try p.init_list(.pointer, 1)).get_pointer(0);
        }
    }
    try p.set_text("x");
}

// C++ totalSize and copying pass a list's nesting limit to its elements'
// pointers: they spend one level per list, as reading pointer lists does.
test "limits: canonicalize spends one nesting level per list, as in C++" {
    const cases = [_]struct { structs: bool, depth: u32, nesting: u32 }{
        .{ .structs = false, .depth = 40, .nesting = 64 },
        .{ .structs = false, .depth = 3, .nesting = 5 },
        .{ .structs = true, .depth = 3, .nesting = 5 },
    };
    for (cases) |c| {
        var mb = try capnp.MessageBuilder.init(gpa);
        defer mb.deinit();
        try nested_lists(&mb, c.structs, c.depth);
        const bytes = try frame(&mb);
        defer gpa.free(bytes);
        var r: std.Io.Reader = .fixed(bytes);
        var msg = try capnp.read_message(gpa, &r, .{ .nesting_limit = c.nesting });
        defer msg.deinit();
        try testing.expect(try msg.reader.is_canonical(gpa));
    }
}

// C++ totalSize gives back what it read, since the copy reads it again: a
// message within the traversal limit canonicalizes.
test "limits: canonicalize charges the traversal limit once, as in C++" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try (try mb.root_pointer()).init_struct(0, 1);
    const data: [600 * 8]u8 = @splat(0xab);
    try root.get_pointer(0).set_data(&data);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var r: std.Io.Reader = .fixed(bytes);
    var msg = try capnp.read_message(gpa, &r, .{ .traversal_limit_words = 1000 });
    defer msg.deinit();
    try testing.expect(try msg.reader.is_canonical(gpa));
}

// A list of empty structs costs a word per element to read, which C++
// charges only as the copy reads it (`copyPointer`); sizing gives it back.
test "limits: canonicalize charges an empty-struct list once" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    _ = try (try mb.root_pointer()).init_struct_list(600, 0, 0);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var r: std.Io.Reader = .fixed(bytes);
    var msg = try capnp.read_message(gpa, &r, .{ .traversal_limit_words = 1000 });
    defer msg.deinit();
    const canonical = try capnp.canonicalize(gpa, msg.reader.root());
    defer gpa.free(canonical);
    try testing.expectEqualSlices(u8, bytes[8..], canonical);
}

// C++ `isCanonical` asks only for segment 1, and `tryGetSegment` treats
// an empty segment as absent (message.c++, arena.c++).
test "an empty second segment leaves a message canonical, as in C++" {
    const bytes = [_]u8{
        1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, // two segments: 2 and 0 words
        0,  0, 0, 0, 1, 0, 0, 0, // root: a struct of one data word
        42, 0, 0, 0, 0, 0, 0, 0,
    };
    var r: std.Io.Reader = .fixed(&bytes);
    var msg = try capnp.read_message(gpa, &r, .{});
    defer msg.deinit();
    try testing.expect(try msg.reader.is_canonical(gpa));
}

fn expect_zero_after_root(mb: *capnp.MessageBuilder) !void {
    for (0..mb.segment_count()) |s| {
        const seg = mb.segment(s);
        const from: usize = if (s == 0) 8 else 0;
        for (seg[from..]) |b| try testing.expectEqual(0, b);
    }
}

// a run of verbatim words is at most 255 words, as C++ writes it
// (serialize-packed.c++), and a long run unpacks.
test "pack splits a verbatim run at 255 words, as C++ does" {
    var words: [300]u64 = undefined;
    for (&words) |*w| w.* = 0x0807060504030201;
    const bytes = std.mem.sliceAsBytes(&words);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try capnp.pack(&out.writer, bytes);
    const w = out.written();
    // 0xff, word 0, 255, words 1..255, then 0xff, word 256, 43, words 257..299.
    try testing.expectEqual(1 + 8 + 1 + 255 * 8 + 1 + 8 + 1 + 43 * 8, w.len);
    try testing.expectEqual(0xff, w[0]);
    try testing.expectEqual(255, w[9]);
    try testing.expectEqual(0xff, w[10 + 255 * 8]);
    try testing.expectEqual(43, w[10 + 255 * 8 + 9]);
    var r: std.Io.Reader = .fixed(w);
    var back: [300 * 8]u8 align(8) = undefined;
    try capnp.unpack(&r, &back);
    try testing.expectEqualSlices(u8, bytes, &back);
}

// a builder of more segments than framing allows fails to write.
test "writing a message of 512 or more segments fails" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 1;
    mb.arena.grow = false;
    var p = try mb.root_pointer();
    for (0..600) |_| {
        const sb = try p.init_struct(0, 1);
        p = sb.get_pointer(0);
    }
    try testing.expect(mb.segment_count() > capnp.max_segments);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try testing.expectError(error.MessageTooLarge, capnp.write_message(&out.writer, &mb));
    try testing.expectError(error.MessageTooLarge, capnp.write_packed_message(&out.writer, &mb));
}

// clearing a pointer through a double-far pad zeroes both pad
// words, as C++ zeroObject does.
test "clearing a double-far pointer zeroes its landing pad" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.arena.next_size = 6;
    mb.arena.grow = false;
    const any = (try mb.init_root(t.TestAnyPointer)).get_any_pointer_field();
    try (try capnp.init_as(t.TestOldVersion, any)).set_old2("foo");
    _ = try capnp.get_as(t.TestNewVersion, any);
    try testing.expectEqual(3, mb.segment_count());
    any.clear();
    try expect_zero_after_root(&mb);
}

// a zero-sized struct written over a struct zeroes the old one.
test "init_struct of a zero-sized struct zeroes what it replaces" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const root = try mb.root_pointer();
    const sb = try root.init_struct(1, 0);
    @memset(sb.data(), 0xaa);
    _ = try root.init_struct(0, 0);
    try expect_zero_after_root(&mb);
}

// elements of a pointer list are canonicalized too.
test "canonicalize truncates a struct inside a pointer list" {
    var words = [_]u64{
        struct_ptr(0, 0, 1), // root: one pointer
        list_ptr(0, 6, 1), // a list of one pointer
        struct_ptr(0, 1, 0), // a struct of one zero data word
        0,
    };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    const want = [_]u64{ struct_ptr(0, 0, 1), list_ptr(0, 6, 1), struct_ptr(-1, 0, 0) };
    try testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&want), out);
}

// a struct list's canonical data size is its largest element's.
test "canonicalize keeps data only an early list element has" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const l = try (try mb.root_pointer()).init_struct_list(2, 2, 0);
    std.mem.writeInt(u64, l.get_struct(0).data()[8..16], 0xaa, .little);
    std.mem.writeInt(u64, l.get_struct(1).data()[0..8], 0x1, .little);
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const out = try capnp.canonicalize(gpa, mr.root());
    defer gpa.free(out);
    const out_segs = [_][]const u8{out};
    var canon = try capnp.MessageReader.init(&out_segs, .{});
    const rl = try canon.root().get_list(.inline_composite, null);
    try testing.expectEqual(0xaa, std.mem.readInt(u64, rl.get_struct(0).data[8..16], .little));
}

// an inline-composite tag's element count is 29 bits, as C++ reads it: the
// bit above is ignored.
test "a composite tag's count ignores its top bit, as in C++" {
    // Count 1 with bit 29 of the count field set, and one data word.
    const tag = struct_ptr(0x2000_0001, 1, 0);
    var words = [_]u64{ struct_ptr(0, 0, 1), list_ptr(0, 7, 1), tag, 42 };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    const root = try mr.root().get_struct(null);
    const list = try root.get_pointer(0).get_list(.inline_composite, null);
    try testing.expectEqual(1, list.len);
    try testing.expectEqual(42, std.mem.readInt(u64, list.get_struct(0).data[0..8], .little));
}

// a message holding a capability has no canonical form, as in C++.
test "canonicalize refuses a capability" {
    var words = [_]u64{ struct_ptr(0, 0, 1), 3 };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var clients = [_]capnp.rpc.Client{.{}};
    const table: capnp.CapTable = .{ .clients = &clients, .count = 1 };
    var mr = try capnp.MessageReader.init(&segs, .{});
    mr.cap_table = &table;
    try testing.expectError(error.UnsupportedCapability, capnp.canonicalize(gpa, mr.root()));
    try testing.expect(!try mr.is_canonical(gpa));
}

// a capability pointer counts as its word alone: C++ `totalSize` counts
// capabilities apart from words.
test "total_size counts a capability as its pointer alone" {
    var words = [_]u64{ struct_ptr(0, 0, 1), 3 };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    try testing.expectEqual(1, try capnp.total_size(mr.root()));
}

// a list of primitives read as a list of structs takes a level for
// its elements, as C++ getStructElement does.
test "a primitive list read as structs at the nesting limit fails" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.init_root(v1.Record);
    (try rec.init_small(3)).set(2, 5);
    const segs = [_][]const u8{mb.segment(0)};
    var mr = try capnp.MessageReader.init(&segs, .{ .nesting_limit = 2 });
    const p = (try mr.get_root(v1.Record))._r.get_pointer(3);
    try testing.expectError(error.NestingLimitExceeded, capnp.read_list(v1.Item, p, null));
}

// float defaults are written as bits, so -0.0 survives.
test "generator: a -0.0 default reads as -0.0 and +0.0 is encoded as C++ does" {
    const empty: gaps.NegZero.Reader = .{ ._r = .{} };
    try testing.expectEqual(@as(u32, 0x8000_0000), @as(u32, @bitCast(empty.get_f32())));
    try testing.expectEqual(@as(u64, 0x8000_0000_0000_0000), @as(u64, @bitCast(empty.get_f64())));
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    const b = try mb.init_root(gaps.NegZero);
    b.set_f32(0.0);
    b.set_f64(0.0);
    var out: std.Io.Writer.Allocating = .init(testing.allocator);
    defer out.deinit();
    try capnp.write_message(&out.writer, &mb);
    // `echo '(f32 = 0, f64 = 0)' | capnp encode gaps.capnp NegZero`
    const cxx = [_]u8{
        0, 0, 0, 0,    3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0,
        0, 0, 0, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x80,
    };
    try testing.expectEqualSlices(u8, &cxx, out.written());
}

// an acronym inside a name becomes its own word.
test "generator: acronyms in names become their own snake_case word" {
    try testing.expect(@hasDecl(gaps.Names.Reader, "get_foo_http_bar"));
    try testing.expect(@hasDecl(gaps.Names.Reader, "get_parse_url"));
}

// setting an interface member of a union selects it.
test "generator: set_ of an interface union member sets the discriminant" {
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    const b = try mb.init_root(gaps.CapUnion);
    b.set_n(5);
    try b.set_cap(.{});
    try testing.expectEqual(gaps.CapUnion.Which.cap, b.which());
}

// Bool constants keep their value.
test "generator: a Bool constant keeps its value" {
    try testing.expect(gaps.bool_const);
    const clash: gaps.Clash.Reader = .{ ._r = .{} };
    try testing.expectEqual(3, (try clash.get_inner()).get_v());
    try testing.expectEqual(5, gaps.Clash.default_inner);
    try testing.expectEqual(4, gaps.Clash.box().get_v());
    try testing.expectEqual(6, gaps.Clash.const_box);
}

// init_<group> resets nested groups, enums, and bools.
test "generator: init of a group resets its nested group's enum and bool" {
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    const b = try mb.init_root(gaps.Nested);
    const inner = b.get_outer().get_inner();
    inner.set_color(.green);
    inner.set_flag(true);
    const fresh = b.init_outer().get_inner();
    try testing.expectEqual(gaps.Color.red, fresh.get_color());
    try testing.expect(!fresh.get_flag());
}

// init_ of a Data member and set_ of a List member select them.
test "generator: init_ of Data and set_ of List union members set the discriminant" {
    var mb = try capnp.MessageBuilder.init(testing.allocator);
    defer mb.deinit();
    const b = try mb.init_root(gaps.Nested);
    const u = b.get_u();
    u.set_n(1);
    _ = try u.init_d(3);
    try testing.expectEqual(gaps.Nested.U.Which.d, u.which());
    // A List(UInt8) of 1, 2: a list pointer, then its word.
    var words = [_]u64{ 1 | (2 << 32) | (2 << 35), 0x0201 };
    const segs = [_][]const u8{std.mem.sliceAsBytes(&words)};
    var mr = try capnp.MessageReader.init(&segs, .{});
    u.set_n(1);
    try u.set_l(try capnp.read_list(u8, mr.root(), null));
    try testing.expectEqual(gaps.Nested.U.Which.l, u.which());
}

// A default list reader copies as an empty list of its own element size,
// as C++'s `List<T>::Reader()` does and as an unset field reads: a VOID
// list would not read back as the field's type.
test "a default list reader copies as an empty list of its type" {
    var src_mb = try capnp.MessageBuilder.init(gpa);
    defer src_mb.deinit();
    _ = try src_mb.init_root(t.TestAllTypes);
    const bytes = try frame(&src_mb);
    defer gpa.free(bytes);
    var src_msg = try read_chunked(bytes, bytes.len, .{});
    defer src_msg.deinit();
    const src = try src_msg.get_root(t.TestAllTypes);
    var from_null = try capnp.MessageBuilder.init(gpa);
    defer from_null.deinit();
    const a = try from_null.init_root(t.TestAllTypes);
    try a.set_bool_list(try src.get_bool_list());
    try a.set_int32_list(try src.get_int32_list());
    try a.set_text_list(try src.get_text_list());
    try a.set_struct_list(try src.get_struct_list());
    var from_default = try capnp.MessageBuilder.init(gpa);
    defer from_default.deinit();
    const b = try from_default.init_root(t.TestAllTypes);
    try b.set_bool_list(.{});
    try b.set_int32_list(.{});
    try b.set_text_list(.{});
    try b.set_struct_list(.{});
    try testing.expectEqualSlices(u8, from_null.segment(0), from_default.segment(0));
}

// A stream that ends at a message boundary ends cleanly; one that ends
// partway through a message, in its table or its segments and in either
// encoding, is truncated, as C++ reports "Premature EOF".
test "framing: a stream cut inside a message is truncated" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    (try mb.init_root(ani.Hlc)).set_counter(7);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var r: std.Io.Reader = .fixed(bytes[0..0]);
    try testing.expectError(error.EndOfStream, capnp.read_message(gpa, &r, .{}));
    for (1..bytes.len) |cut| {
        r = .fixed(bytes[0..cut]);
        try testing.expectError(error.TruncatedMessage, capnp.read_message(gpa, &r, .{}));
    }
    var packed_out: std.Io.Writer.Allocating = .init(gpa);
    defer packed_out.deinit();
    try capnp.write_packed_message(&packed_out.writer, &mb);
    const packed_bytes = packed_out.written();
    r = .fixed(packed_bytes[0..0]);
    try testing.expectError(error.EndOfStream, capnp.read_packed_message(gpa, &r, .{}));
    for (1..packed_bytes.len) |cut| {
        r = .fixed(packed_bytes[0..cut]);
        try testing.expectError(error.TruncatedMessage, capnp.read_packed_message(gpa, &r, .{}));
    }
}

/// Bytes from memory through a reader with no buffer, as a socket's
/// `reader(io, &.{})` gives.
const Unbuffered = struct {
    bytes: []const u8,
    interface: std.Io.Reader = .{
        .vtable = &.{ .stream = stream },
        .buffer = &.{},
        .seek = 0,
        .end = 0,
    },

    fn stream(
        r: *std.Io.Reader,
        w: *std.Io.Writer,
        limit: std.Io.Limit,
    ) std.Io.Reader.StreamError!usize {
        const self: *Unbuffered = @fieldParentPtr("interface", r);
        if (self.bytes.len == 0) return error.EndOfStream;
        const n = try w.write(self.bytes[0..limit.minInt(self.bytes.len)]);
        self.bytes = self.bytes[n..];
        return n;
    }
};

// Gemini M6: reading a message peeked at its first byte, and unpacking took
// bytes one at a time, both through the reader's buffer: a reader without
// one, which `read_message` takes, tripped an assertion.
test "framing: a reader without a buffer reads messages in either encoding" {
    var mb = try capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    (try mb.init_root(ani.Hlc)).set_counter(7);
    var plain: std.Io.Writer.Allocating = .init(gpa);
    defer plain.deinit();
    var packed_out: std.Io.Writer.Allocating = .init(gpa);
    defer packed_out.deinit();
    for (0..2) |_| {
        try capnp.write_message(&plain.writer, &mb);
        try capnp.write_packed_message(&packed_out.writer, &mb);
    }
    const Read = *const @TypeOf(capnp.read_message);
    const read = [_]Read{ &capnp.read_message, &capnp.read_packed_message };
    for (read, [_][]const u8{ plain.written(), packed_out.written() }) |read_one, bytes| {
        var r: Unbuffered = .{ .bytes = bytes };
        for (0..2) |_| {
            var msg = try read_one(gpa, &r.interface, .{});
            defer msg.deinit();
            try testing.expectEqual(7, (try msg.get_root(ani.Hlc)).get_counter());
        }
        try testing.expectError(error.EndOfStream, read_one(gpa, &r.interface, .{}));
        r = .{ .bytes = bytes[0 .. bytes.len / 2 - 1] };
        try testing.expectError(error.TruncatedMessage, read_one(gpa, &r.interface, .{}));
    }
}

// A message builder keeps its state on the heap: one moved, or copied
// into a list that grows, while builders made from it are in use still
// builds the message they point into.
test "a message builder moved while building still builds" {
    var builders: std.ArrayList(capnp.MessageBuilder) = .empty;
    defer {
        for (builders.items) |*b| b.deinit();
        builders.deinit(gpa);
    }
    var mb = try capnp.MessageBuilder.init(gpa);
    const root = try mb.init_root(ani.Hlc);
    try builders.append(gpa, mb);
    // Growing the list moves the builder it holds.
    for (0..64) |_| try builders.append(gpa, try capnp.MessageBuilder.init(gpa));
    @memset(std.mem.asBytes(&mb), 0xaa);
    root.set_counter(42);
    const bytes = try frame(&builders.items[0]);
    defer gpa.free(bytes);
    var msg = try read_chunked(bytes, bytes.len, .{});
    defer msg.deinit();
    try testing.expectEqual(42, (try msg.get_root(ani.Hlc)).get_counter());
}

const rpc = capnp.rpc;

/// Serves both `close` methods `Door` inherits, as a C++ server overrides
/// each overload, and leaves `open` out.
const DoorImpl = struct {
    pub const partial = true;

    pub fn close(_: *DoorImpl, call: anytype) rpc.Error!void {
        const results = try call.results();
        if (@TypeOf(call).Method == gaps.Closer.Methods.close) {
            results.set_n(1);
        } else {
            try results.set_s("shut");
        }
    }
};

/// Serves `Shutter`'s `close` only: `Closer`'s fails as unimplemented.
const ShutterDoorImpl = struct {
    pub const partial = true;

    pub fn close(_: *ShutterDoorImpl, call: rpc.Call(gaps.Shutter.Methods.close)) rpc.Error!void {
        try (try call.results()).set_s("only");
    }
};

const DerivedImpl = struct {
    pub fn get(_: *DerivedImpl, call: anytype) rpc.Error!void {
        const results = try call.results();
        if (@TypeOf(call).Method == gaps.Base.Methods.get) {
            results.set_n(7);
        } else {
            try results.set_s("seven");
        }
    }
};

// An interface that inherits two methods of one name, and one that declares
// its superclass's method again, as C++ capnpc and `rpc.c++` take them.
test "inherited methods of one name are served apart, and the client names them as C++" {
    // Neither `close` hides the other, as C++ finds a call to either
    // ambiguous; a method hides its superclass's.
    comptime std.debug.assert(!@hasDecl(gaps.Door.Client, "close"));
    comptime std.debug.assert(@hasDecl(gaps.Door.Client, "open"));
    comptime std.debug.assert(@hasDecl(gaps.Both.Client, "shared"));
    const get_fn = @typeInfo(@TypeOf(gaps.MoreDerived.Client.get)).@"fn";
    const Get = @typeInfo(get_fn.return_type.?).error_union.payload;
    comptime std.debug.assert(Get == rpc.Request(gaps.Derived.Methods.get));
    // A generic worker finds the method a handle, promise or response is for.
    const Close = gaps.Closer.Methods.close;
    comptime std.debug.assert(rpc.Deferred(Close).Method == Close);
    comptime std.debug.assert(rpc.Promise(Close).Method == Close);
    comptime std.debug.assert(rpc.Response(Close).Method == Close);

    const io = testing.io;
    var vat: rpc.Vat = undefined;
    try vat.init(gpa, io, .{});
    defer vat.deinit();
    var actor = try io.concurrent(rpc.IoDriver.run, .{&vat});
    defer {
        rpc.IoDriver.shutdown(&vat, io);
        actor.await(io) catch {};
    }

    var door_impl: DoorImpl = .{};
    const door = try vat.local_client(io, rpc.Server.of(gaps.Door, &door_impl));
    defer door.release(io);
    var shutter_impl: ShutterDoorImpl = .{};
    const shutter = try vat.local_client(io, rpc.Server.of(gaps.Door, &shutter_impl));
    defer shutter.release(io);
    var derived_impl: DerivedImpl = .{};
    const derived = try vat.local_client(io, rpc.Server.of(gaps.MoreDerived, &derived_impl));
    defer derived.release(io);

    {
        var request = try gaps.Closer.Client.close(.{ .raw = door }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectEqual(1, (try (try promise.wait(io)).results()).get_n());
    }
    {
        var request = try gaps.Shutter.Client.close(.{ .raw = door }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectEqualStrings("shut", try (try (try promise.wait(io)).results()).get_s());
    }
    {
        var request = try gaps.Shutter.Client.close(.{ .raw = shutter }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectEqualStrings("only", try (try (try promise.wait(io)).results()).get_s());
    }
    {
        var request = try gaps.Closer.Client.close(.{ .raw = shutter }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectError(error.Unimplemented, promise.wait(io));
    }
    {
        var request = try gaps.MoreDerived.Client.get(.{ .raw = derived }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectEqualStrings("seven", try (try (try promise.wait(io)).results()).get_s());
    }
    {
        var request = try gaps.Base.Client.get(.{ .raw = derived }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectEqual(7, (try (try promise.wait(io)).results()).get_n());
    }
}

/// Serves both `release` methods `Tenancy` inherits with one generic method,
/// which is a method, not the release hook.
const TenancyImpl = struct {
    loans: u8 = 0,

    pub fn release(self: *TenancyImpl, call: anytype) rpc.Error!void {
        const results = try call.results();
        if (@TypeOf(call).Method == gaps.Lease.Methods.release) {
            results.set_n(1);
        } else {
            self.loans += 1;
        }
    }
};

test "a generic release serves each inherited release method" {
    const io = testing.io;
    var vat: rpc.Vat = undefined;
    try vat.init(gpa, io, .{});
    defer vat.deinit();
    var actor = try io.concurrent(rpc.IoDriver.run, .{&vat});
    defer {
        rpc.IoDriver.shutdown(&vat, io);
        actor.await(io) catch {};
    }

    var impl: TenancyImpl = .{};
    const tenancy = try vat.local_client(io, rpc.Server.of(gaps.Tenancy, &impl));
    {
        var request = try gaps.Lease.Client.release(.{ .raw = tenancy }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        try testing.expectEqual(1, (try (try promise.wait(io)).results()).get_n());
    }
    {
        var request = try gaps.Loan.Client.release(.{ .raw = tenancy }, io);
        defer request.deinit(io);
        var promise = try request.send(io);
        defer promise.deinit(io);
        _ = try promise.wait(io);
    }
    tenancy.release(io);
    try testing.expectEqual(1, impl.loans);
}
