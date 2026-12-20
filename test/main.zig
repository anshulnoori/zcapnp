//! Tests through generated code. Run with test/run.sh, which regenerates
//! test/gen first.

const std = @import("std");
const testing = std.testing;
const capnp = @import("capnp");
const ani = @import("gen/ani.capnp.zig");
const all = @import("gen/all.capnp.zig");
const imp = @import("gen/uses_import.capnp.zig");
const v1 = @import("gen/evolve_v1.capnp.zig");
const v2 = @import("gen/evolve_v2.capnp.zig");

const gpa = testing.allocator;

/// Frames a built message into bytes.
fn frame(mb: *capnp.MessageBuilder) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    errdefer out.deinit();
    try capnp.writeMessage(&out.writer, mb);
    return out.toOwnedSlice();
}

/// Reads a framed message from a stream that hands over `chunk` bytes per read.
fn readChunked(bytes: []const u8, chunk: usize, options: capnp.ReaderOptions) !capnp.Message {
    var buf: [16]u8 = undefined;
    var r: testing.Reader = .init(&buf, &.{.{ .buffer = bytes }});
    r.artificial_limit = .limited(chunk);
    return capnp.readMessage(gpa, &r.interface, options);
}

test "ani-tui: request and response round trip over a byte-at-a-time stream" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const resp = try mb.initRoot(ani.Response);
    resp.setId(99);
    const changes = try resp.initChanges(3);
    try testing.expectEqual(ani.Response.Which.changes, resp.which());

    const c0 = changes.get(0);
    const stamp = try c0.initStamp();
    stamp.setWall(-1_700_000_000_000);
    stamp.setCounter(3);
    stamp.setDevice(0xdead_beef_cafe_f00d);
    c0.setOrigin(1);
    c0.setSeq(2);
    c0.setMediaId(21);
    c0.setStatus(.repeating);

    const c1 = changes.get(1);
    c1.setMediaId(-5);
    const res = c1.initResume();
    res.setEpisode(7);
    res.setPosition(812.25);
    res.setLength(1420.5);

    const c2 = changes.get(2);
    c2.setProgress(12);
    c2.setRemove();

    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    for ([_]usize{ 1, 3, 4096 }) |chunk| {
        var msg = try readChunked(bytes, chunk, .{});
        defer msg.deinit();
        const r = try msg.getRoot(ani.Response);
        try testing.expectEqual(99, r.getId());
        try testing.expectEqual(ani.Response.Which.changes, r.which());
        const list = try r.getChanges();
        try testing.expectEqual(3, list.len());

        const r0 = list.get(0);
        const s = try r0.getStamp();
        try testing.expectEqual(-1_700_000_000_000, s.getWall());
        try testing.expectEqual(3, s.getCounter());
        try testing.expectEqual(0xdead_beef_cafe_f00d, s.getDevice());
        try testing.expectEqual(ani.Change.Which.status, r0.which());
        try testing.expectEqual(ani.ListStatus.repeating, r0.getStatus());

        const r1 = list.get(1);
        try testing.expectEqual(-5, r1.getMediaId());
        try testing.expectEqual(ani.Change.Which.@"resume", r1.which());
        try testing.expectEqual(7, r1.getResume().getEpisode());
        try testing.expectEqual(812.25, r1.getResume().getPosition());
        try testing.expectEqual(1420.5, r1.getResume().getLength());
        // A missing struct reads as its defaults.
        try testing.expect(!r1.hasStamp());
        try testing.expectEqual(0, (try r1.getStamp()).getWall());

        try testing.expectEqual(ani.Change.Which.remove, list.get(2).which());
    }
}

test "ani-tui: request union members, and copying a change from a reader" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const req = try mb.initRoot(ani.Request);
    req.setId(1);
    try req.setHello("ani-tui 0.4");
    try testing.expectEqual(ani.Request.Which.hello, req.which());
    try testing.expectEqualStrings("ani-tui 0.4", try req.getHello());
    req.setChangesAfter(1234);
    try testing.expectEqual(ani.Request.Which.changesAfter, req.which());

    // Build a change elsewhere, then copy it in as a sync server forwards one.
    var src = capnp.MessageBuilder.init(gpa);
    defer src.deinit();
    const ch = try src.initRoot(ani.Change);
    ch.setSeq(77);
    (try ch.initStamp()).setCounter(4);
    ch.setProgress(9);
    const src_bytes = try frame(&src);
    defer gpa.free(src_bytes);
    var src_msg = try readChunked(src_bytes, 4096, .{});
    defer src_msg.deinit();

    try req.setChange(try src_msg.getRoot(ani.Change));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try readChunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.getRoot(ani.Request);
    try testing.expectEqual(ani.Request.Which.change, r.which());
    const c = try r.getChange();
    try testing.expectEqual(77, c.getSeq());
    try testing.expectEqual(4, (try c.getStamp()).getCounter());
    try testing.expectEqual(ani.Change.Which.progress, c.which());
    try testing.expectEqual(9, c.getProgress());
}

fn fillAllTypes(b: all.AllTypes.Builder) !void {
    b.setBoolField(true);
    b.setInt8Field(-8);
    b.setInt16Field(-16000);
    b.setInt32Field(-32_000_000);
    b.setInt64Field(std.math.minInt(i64));
    b.setUint8Field(250);
    b.setUint16Field(65000);
    b.setUint32Field(4_000_000_000);
    b.setUint64Field(std.math.maxInt(u64));
    b.setFloat32Field(-1.25);
    b.setFloat64Field(6.02214076e23);
    try b.setTextField("héllo");
    try b.setDataField(&.{ 0, 1, 2, 255 });
    const inner = try b.initStructField();
    inner.setN(5);
    try inner.setLabel("five");
    b.setEnumField(.blue);

    const bools = try b.initBoolList(10);
    for (0..10) |i| bools.set(@intCast(i), i % 3 == 0);
    const i8s = try b.initInt8List(2);
    i8s.set(0, -1);
    i8s.set(1, 127);
    const i16s = try b.initInt16List(1);
    i16s.set(0, -300);
    const i32s = try b.initInt32List(3);
    for (0..3) |i| i32s.set(@intCast(i), @as(i32, @intCast(i)) * -100);
    const i64s = try b.initInt64List(1);
    i64s.set(0, 1 << 40);
    const u64s = try b.initUint64List(1);
    u64s.set(0, 1 << 63);
    const f32s = try b.initFloat32List(1);
    f32s.set(0, 0.5);
    const f64s = try b.initFloat64List(2);
    f64s.set(0, -0.0);
    f64s.set(1, std.math.inf(f64));
    const texts = try b.initTextList(3);
    try texts.set(0, "");
    try texts.set(1, "one");
    try texts.set(2, "two two");
    const datas = try b.initDataList(1);
    try datas.set(0, "\x00\x01");
    const structs = try b.initStructList(2);
    structs.get(0).setN(10);
    try structs.get(1).setLabel("second");
    const enums = try b.initEnumList(3);
    enums.set(0, .green);
    enums.set(1, .red);
    enums.set(2, @fromBackingInt(9)); // a value from a newer schema
    _ = try b.initVoidList(1000);
    const nested = try b.initNestedList(2);
    const n0 = try nested.init(0, 2);
    n0.set(0, 1);
    n0.set(1, 2);
    _ = try nested.init(1, 0);
    try (b.getAnyField()).setText("any");
    const self = try b.initSelf();
    self.setInt32Field(123);
}

fn checkAllTypes(r: all.AllTypes.Reader) !void {
    try testing.expect(r.getBoolField());
    try testing.expectEqual(-8, r.getInt8Field());
    try testing.expectEqual(-16000, r.getInt16Field());
    try testing.expectEqual(-32_000_000, r.getInt32Field());
    try testing.expectEqual(std.math.minInt(i64), r.getInt64Field());
    try testing.expectEqual(250, r.getUint8Field());
    try testing.expectEqual(65000, r.getUint16Field());
    try testing.expectEqual(4_000_000_000, r.getUint32Field());
    try testing.expectEqual(std.math.maxInt(u64), r.getUint64Field());
    try testing.expectEqual(-1.25, r.getFloat32Field());
    try testing.expectEqual(6.02214076e23, r.getFloat64Field());
    try testing.expectEqualStrings("héllo", try r.getTextField());
    try testing.expectEqualSlices(u8, &.{ 0, 1, 2, 255 }, try r.getDataField());
    const inner = try r.getStructField();
    try testing.expectEqual(5, inner.getN());
    try testing.expectEqualStrings("five", try inner.getLabel());
    try testing.expectEqual(all.Color.blue, r.getEnumField());

    const bools = try r.getBoolList();
    try testing.expectEqual(10, bools.len());
    for (0..10) |i| try testing.expectEqual(i % 3 == 0, bools.get(@intCast(i)));
    try testing.expectEqual(127, (try r.getInt8List()).get(1));
    try testing.expectEqual(-300, (try r.getInt16List()).get(0));
    try testing.expectEqual(-200, (try r.getInt32List()).get(2));
    try testing.expectEqual(1 << 40, (try r.getInt64List()).get(0));
    try testing.expectEqual(1 << 63, (try r.getUint64List()).get(0));
    try testing.expectEqual(0.5, (try r.getFloat32List()).get(0));
    try testing.expect(std.math.isNegativeZero((try r.getFloat64List()).get(0)));
    try testing.expect(std.math.isPositiveInf((try r.getFloat64List()).get(1)));
    const texts = try r.getTextList();
    try testing.expectEqualStrings("", try texts.get(0));
    try testing.expectEqualStrings("two two", try texts.get(2));
    try testing.expectEqualSlices(u8, "\x00\x01", try (try r.getDataList()).get(0));
    const structs = try r.getStructList();
    try testing.expectEqual(10, structs.get(0).getN());
    try testing.expectEqualStrings("second", try structs.get(1).getLabel());
    const enums = try r.getEnumList();
    try testing.expectEqual(all.Color.green, enums.get(0));
    try testing.expectEqual(9, @backingInt(enums.get(2)));
    try testing.expectEqual(1000, (try r.getVoidList()).len());
    const nested = try r.getNestedList();
    try testing.expectEqual(2, (try nested.get(0)).get(1));
    try testing.expectEqual(0, (try nested.get(1)).len());
    try testing.expectEqualStrings("any", try r.getAnyField().getText(""));
    try testing.expectEqual(123, (try r.getSelf()).getInt32Field());
}

test "every field type round trips, in one segment and across many" {
    for ([_]u32{ 1024, 1 }) |segment_words| {
        var mb = capnp.MessageBuilder.init(gpa);
        defer mb.deinit();
        // One-word segments put nearly every object behind a far pointer.
        mb.next_size = segment_words;
        mb.grow = false;
        try fillAllTypes(try mb.initRoot(all.AllTypes));
        if (segment_words == 1) try testing.expect(mb.segmentCount() > 20);
        const bytes = try frame(&mb);
        defer gpa.free(bytes);
        var msg = try readChunked(bytes, 7, .{});
        defer msg.deinit();
        try checkAllTypes(try msg.getRoot(all.AllTypes));

        // A deep copy keeps every value.
        var copy = capnp.MessageBuilder.init(gpa);
        defer copy.deinit();
        try copy.setRoot(all.AllTypes, try msg.getRoot(all.AllTypes));
        const copy_bytes = try frame(&copy);
        defer gpa.free(copy_bytes);
        var copy_msg = try readChunked(copy_bytes, 4096, .{});
        defer copy_msg.deinit();
        try checkAllTypes(try copy_msg.getRoot(all.AllTypes));
    }
}

test "initBuffer writes the first segment into the caller's buffer" {
    var buf: [64]u64 align(8) = undefined;
    const bytes = std.mem.sliceAsBytes(&buf);
    var mb = capnp.MessageBuilder.initBuffer(gpa, bytes);
    defer mb.deinit();
    const h = try mb.initRoot(ani.Hlc);
    h.setCounter(5);
    try testing.expectEqual(5, h.getCounter());
    try testing.expectEqual(bytes.ptr, mb.segment(0).ptr);
}

test "defaults: empty structs read schema defaults, and setting zero is not default" {
    const r: all.Defaults.Reader = .{ ._r = .{} };
    try testing.expect(r.getBoolField());
    try testing.expectEqual(-123, r.getInt8Field());
    try testing.expectEqual(-12345, r.getInt16Field());
    try testing.expectEqual(-12345678, r.getInt32Field());
    try testing.expectEqual(-123456789012345, r.getInt64Field());
    try testing.expectEqual(234, r.getUint8Field());
    try testing.expectEqual(45678, r.getUint16Field());
    try testing.expectEqual(3456789012, r.getUint32Field());
    try testing.expectEqual(12345678901234567890, r.getUint64Field());
    try testing.expectEqual(1234.5, r.getFloat32Field());
    try testing.expectEqual(-123e45, r.getFloat64Field());
    try testing.expectEqualStrings("foo\nbar \"q\"", try r.getTextField());
    try testing.expectEqualSlices(u8, &.{ 0xde, 0xad, 0xbe, 0xef }, try r.getDataField());
    const inner = try r.getStructField();
    try testing.expectEqual(7, inner.getN());
    try testing.expectEqualStrings("seven", try inner.getLabel());
    try testing.expectEqual(all.Color.blue, r.getEnumField());
    const ints = try r.getInt32List();
    try testing.expectEqual(3, ints.len());
    try testing.expectEqual(3, ints.get(2));
    try testing.expectEqualStrings("bc", try (try r.getTextList()).get(1));
    try testing.expectEqualStrings("two", try (try r.getStructList()).get(1).getLabel());
    try testing.expect(std.math.isNan(r.getNanField()));
    try testing.expect(std.math.isNegativeInf(r.getInfField()));

    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const b = try mb.initRoot(all.Defaults);
    try testing.expectEqual(-123, b.getInt8Field());
    b.setInt8Field(0);
    b.setBoolField(false);
    b.setEnumField(.red);
    // Builders copy pointer defaults on first access.
    const bl = try b.getStructList();
    try testing.expectEqual(2, bl.len());
    bl.get(0).setN(100);
    const bs = try b.getStructField();
    try testing.expectEqual(7, bs.getN());
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try readChunked(bytes, 4096, .{});
    defer msg.deinit();
    const rr = try msg.getRoot(all.Defaults);
    try testing.expectEqual(0, rr.getInt8Field());
    try testing.expect(!rr.getBoolField());
    try testing.expectEqual(all.Color.red, rr.getEnumField());
    try testing.expectEqual(100, (try rr.getStructList()).get(0).getN());
    try testing.expectEqual(-12345, rr.getInt16Field());
}

test "groups and named unions" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const g = try mb.initRoot(all.Groups);
    try testing.expectEqual(9, g.getPoint().getY());
    g.getPoint().setX(3);
    try g.getPoint().setName("p");
    g.getShape().initCircle().setRadius(2.5);
    try testing.expectEqual(all.Groups.Shape.Which.circle, g.getShape().which());
    try g.setB("bee");
    try testing.expectEqual(all.Groups.Which.b, g.which());

    // initPoint resets the group's fields to their defaults.
    const p = g.initPoint();
    try testing.expectEqual(0, p.getX());
    try testing.expectEqual(9, p.getY());
    try testing.expect(!p.hasName());
    p.setY(4);

    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try readChunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.getRoot(all.Groups);
    try testing.expectEqual(4, r.getPoint().getY());
    try testing.expectEqual(all.Groups.Shape.Which.circle, r.getShape().which());
    try testing.expectEqual(2.5, r.getShape().getCircle().getRadius());
    try testing.expectEqualStrings("bee", try r.getB());
}

test "constants, nested types, keyword names, imports, and generic fields" {
    try testing.expectEqual(42, all.answer);
    try testing.expectEqualStrings("hi", all.greeting);
    try testing.expectEqual(3.14159, all.pi);
    try testing.expectEqual(all.Color.green, all.favorite);
    try testing.expectEqualStrings("origin", try all.origin().getLabel());
    try testing.expectEqual(7, all.primes().get(3));
    try testing.expectEqualSlices(u8, &.{ 1, 2 }, all.blob);

    const o: all.Outer.Reader = .{ ._r = .{} };
    try testing.expectEqual(all.Outer.Nested.Mode.off, (try o.getNested()).getMode());
    try testing.expectEqualStrings("", try o.getError());
    try testing.expectEqual(0, o.getType());

    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const w = try mb.initRoot(imp.Wrapper);
    (try w.initInner()).setN(3);
    w.setColor(.blue);
    (try w.initColors(1)).set(0, .green);
    try testing.expectEqual(all.Color.blue, w.getColor());

    const ug = try mb.initRoot(all.UsesGeneric);
    const gen = try ug.initG();
    gen.setCount(2);
    const inner = try gen.getValue().initStruct(all.Inner.data_words, all.Inner.ptr_count);
    (all.Inner.Builder{ ._b = inner }).setN(11);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try readChunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try (try msg.getRoot(all.UsesGeneric)).getG();
    try testing.expectEqual(2, r.getCount());
    const ir: all.Inner.Reader = .{ ._r = try r.getValue().getStruct(null) };
    try testing.expectEqual(11, ir.getN());
}

test "evolution: an old reader reads a new message" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.initRoot(v2.Record);
    rec.setId(1);
    try rec.setName("new");
    rec.setKind(.c);
    rec.setAdded(5);
    const items = try rec.initItems(2);
    items.get(0).setId(10);
    items.get(0).setPrice(9.5);
    try items.get(1).setName("second");
    _ = try items.get(1).initTags(1);
    (try rec.initZ()).setId(3);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);

    var msg = try readChunked(bytes, 5, .{});
    defer msg.deinit();
    const old = try msg.getRoot(v1.Record);
    try testing.expectEqual(1, old.getId());
    try testing.expectEqualStrings("new", try old.getName());
    // An enumerant the old schema does not know reads as its number.
    try testing.expectEqual(2, @backingInt(old.getKind()));
    // So does a union member it does not know.
    try testing.expectEqual(2, @backingInt(old.which()));
    const old_items = try old.getItems();
    try testing.expectEqual(2, old_items.len());
    try testing.expectEqual(10, old_items.get(0).getId());
    try testing.expectEqualStrings("second", try old_items.get(1).getName());

    // An old server forwarding the message keeps the fields it cannot see.
    var fwd = capnp.MessageBuilder.init(gpa);
    defer fwd.deinit();
    try fwd.setRoot(v1.Record, old);
    const fwd_bytes = try frame(&fwd);
    defer gpa.free(fwd_bytes);
    var fwd_msg = try readChunked(fwd_bytes, 4096, .{});
    defer fwd_msg.deinit();
    const again = try fwd_msg.getRoot(v2.Record);
    try testing.expectEqual(5, again.getAdded());
    try testing.expectEqual(9.5, (try again.getItems()).get(0).getPrice());
    try testing.expectEqual(3, (try again.getZ()).getId());
}

test "evolution: a new reader reads an old message, and a new builder upgrades it" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.initRoot(v1.Record);
    rec.setId(2);
    try rec.setY("why");
    const items = try rec.initItems(2);
    items.get(0).setId(20);
    try items.get(1).setName("old item");
    const small = try rec.initSmall(2);
    small.set(0, 7);
    small.set(1, 8);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);

    var msg = try readChunked(bytes, 4096, .{});
    defer msg.deinit();
    const r = try msg.getRoot(v2.Record);
    try testing.expectEqual(2, r.getId());
    try testing.expectEqual(77, r.getAdded());
    try testing.expectEqualStrings("default note", try r.getNote());
    try testing.expectEqual(v2.Record.Which.y, r.which());
    try testing.expectEqualStrings("why", try r.getY());
    const ri = try r.getItems();
    try testing.expectEqual(1.5, ri.get(0).getPrice());
    try testing.expectEqual(0, (try ri.get(1).getTags()).len());
    try testing.expect(!r.hasExtra());
    try testing.expectEqual(0, (try r.getExtra()).getId());

    // Copy the old record into a new builder, then write the new fields.
    // One-word segments are always full, so moved pointers need double-far
    // landing pads.
    for ([_]u32{ 8, 1 }) |segment_words| try upgradeCopy(r, segment_words);
}

fn upgradeCopy(r: v2.Record.Reader, segment_words: u32) !void {
    var nb = capnp.MessageBuilder.init(gpa);
    defer nb.deinit();
    nb.next_size = segment_words;
    nb.grow = false;
    try nb.setRoot(v2.Record, r);
    const b = try nb.getRoot(v2.Record);
    try testing.expectEqual(77, b.getAdded());
    b.setAdded(1);
    const bi = try b.getItems();
    bi.get(1).setPrice(2.25);
    const tags = try bi.get(1).initTags(1);
    try tags.set(0, "t");
    try b.setNote("n");
    const nbytes = try frame(&nb);
    defer gpa.free(nbytes);
    var nmsg = try readChunked(nbytes, 4096, .{});
    defer nmsg.deinit();
    const nr = try nmsg.getRoot(v2.Record);
    try testing.expectEqual(1, nr.getAdded());
    try testing.expectEqualStrings("why", try nr.getY());
    const nri = try nr.getItems();
    try testing.expectEqual(20, nri.get(0).getId());
    try testing.expectEqualStrings("old item", try nri.get(1).getName());
    try testing.expectEqual(2.25, nri.get(1).getPrice());
    try testing.expectEqualStrings("t", try (try nri.get(1).getTags()).get(0));
    try testing.expectEqualStrings("n", try nr.getNote());
    // And the old reader still reads it.
    const or_ = try nmsg.getRoot(v1.Record);
    try testing.expectEqualStrings("old item", try (try or_.getItems()).get(1).getName());
}

test "evolution: a list of primitives upgrades to a list of structs" {
    // List(UInt32) was written; a reader may read it as List(Item) whose
    // first field is wider. Here the element is too narrow for Item.id, so it
    // reads as zero, while the list length survives.
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    const rec = try mb.initRoot(v1.Record);
    const small = try rec.initSmall(3);
    small.set(2, 5);
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    var msg = try readChunked(bytes, 4096, .{});
    defer msg.deinit();
    const p = (try msg.getRoot(v1.Record))._r.getPointer(3);
    const as_structs = try capnp.readList(v1.Item, p, null);
    try testing.expectEqual(3, as_structs.len());
    try testing.expectEqual(0, as_structs.get(2).getId());
    // Reading it as text fails instead of returning garbage.
    try testing.expectError(error.IncompatibleListType, capnp.readList(capnp.Text, p, null));
}

test "framing: frameSize and parseFrame read a message in place" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.next_size = 2;
    try fillAllTypes(try mb.initRoot(all.AllTypes));
    const bytes = try frame(&mb);
    defer gpa.free(bytes);
    try testing.expectEqual(null, try capnp.frameSize(bytes[0..3], .{}));
    const size = (try capnp.frameSize(bytes, .{})).?;
    try testing.expectEqual(bytes.len, size);
    var segs: [capnp.max_segments][]const u8 = undefined;
    var parsed = try capnp.parseFrame(bytes, &segs, .{});
    try testing.expectEqual(bytes.len, parsed.len);
    try checkAllTypes(try parsed.reader.getRoot(all.AllTypes));
    try testing.expectError(error.EndOfStream, capnp.parseFrame(bytes[0 .. bytes.len - 8], &segs, .{}));
}

test "framing: two messages back to back, then a clean end of stream" {
    var a = capnp.MessageBuilder.init(gpa);
    defer a.deinit();
    (try a.initRoot(ani.Hlc)).setCounter(1);
    var b = capnp.MessageBuilder.init(gpa);
    defer b.deinit();
    (try b.initRoot(ani.Hlc)).setCounter(2);
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try capnp.writeMessage(&out.writer, &a);
    try capnp.writeMessage(&out.writer, &b);
    var buf: [8]u8 = undefined;
    var r: testing.Reader = .init(&buf, &.{ .{ .buffer = out.written()[0..5] }, .{ .buffer = out.written()[5..] } });
    for ([_]u32{ 1, 2 }) |want| {
        var m = try capnp.readMessage(gpa, &r.interface, .{});
        defer m.deinit();
        try testing.expectEqual(want, (try m.getRoot(ani.Hlc)).getCounter());
    }
    try testing.expectError(error.EndOfStream, capnp.readMessage(gpa, &r.interface, .{}));
}

// ---------------------------------------------------------------------------
// Hostile input

fn word(v: u64) [8]u8 {
    var w: [8]u8 = undefined;
    std.mem.writeInt(u64, &w, v, .little);
    return w;
}

fn structPtr(offset: i32, dw: u16, pc: u16) u64 {
    return @as(u64, @as(u32, @bitCast(offset << 2))) | (@as(u64, dw) << 32) | (@as(u64, pc) << 48);
}

fn listPtr(offset: i32, es: u3, n: u29) u64 {
    return 1 | @as(u64, @as(u32, @bitCast(offset << 2))) | (@as(u64, es) << 32) | (@as(u64, n) << 35);
}

fn expectRootError(expected: anyerror, words: []const u64, options: capnp.ReaderOptions) !void {
    const bytes = std.mem.sliceAsBytes(words);
    const segs = [_][]const u8{bytes};
    var mr = try capnp.MessageReader.init(&segs, options);
    try testing.expectError(expected, walkAll(&mr));
}

/// Reads every field of an AllTypes root, the way a server reading a
/// request would.
fn walkAll(mr: *capnp.MessageReader) !void {
    const r = try mr.getRoot(all.AllTypes);
    try walkAllTypes(r);
}

fn walkAllTypes(r: all.AllTypes.Reader) anyerror!void {
    _ = r.getInt64Field();
    _ = try r.getTextField();
    _ = try r.getDataField();
    _ = try (try r.getStructField()).getLabel();
    const texts = try r.getTextList();
    for (0..texts.len()) |i| _ = try texts.get(@intCast(i));
    const structs = try r.getStructList();
    for (0..structs.len()) |i| _ = try structs.get(@intCast(i)).getLabel();
    const nested = try r.getNestedList();
    for (0..nested.len()) |i| {
        const l = try nested.get(@intCast(i));
        for (0..l.len()) |j| _ = l.get(@intCast(j));
    }
    const bools = try r.getBoolList();
    for (0..bools.len()) |i| _ = bools.get(@intCast(i));
    _ = try r.getVoidList();
    if (r.hasSelf()) try walkAllTypes(try r.getSelf());
}

test "hostile: pointers outside the segment fail" {
    // Root struct claims 4 data words, the segment has 1.
    try expectRootError(error.PointerOutOfBounds, &.{structPtr(0, 4, 0)}, .{});
    // Root struct points backwards past the segment start.
    try expectRootError(error.PointerOutOfBounds, &.{ structPtr(-5, 1, 0), 0 }, .{});
    // Text longer than the segment. AllTypes has 19 pointers; textField is
    // pointer 0, at word 1.
    try expectRootError(error.PointerOutOfBounds, &([_]u64{ structPtr(0, 0, 19), listPtr(18, 2, 100) } ++ @as([18]u64, @splat(0))), .{});
    // Far pointer to a segment that does not exist.
    try expectRootError(error.InvalidPointer, &.{ 2 | (7 << 32), 0 }, .{});
    // Far pointer whose landing pad is past the end of its segment.
    try expectRootError(error.PointerOutOfBounds, &.{ 2 | (100 << 3), 0 }, .{});
    // Text that is not NUL-terminated.
    try expectRootError(error.InvalidText, &([_]u64{ structPtr(0, 0, 19), listPtr(18, 2, 2) } ++ @as([18]u64, @splat(0)) ++ [_]u64{0x4141}), .{});
}

test "hostile: a struct that contains itself hits the nesting limit" {
    // AllTypes.self is pointer 18, at word 19. Point it back at the root.
    var words: [20]u64 = @splat(0);
    words[0] = structPtr(0, 0, 19);
    words[19] = structPtr(-19, 0, 19);
    try expectRootError(error.NestingLimitExceeded, &words, .{});
}

test "hostile: many pointers to one object hit the traversal limit" {
    // textList (pointer 11, word 12) holds 1000 pointers to one 1000-word
    // text at word 1020: 2020 words that read as a million.
    var words: [2020]u64 = @splat(0);
    words[0] = structPtr(0, 0, 19);
    words[12] = listPtr(7, 6, 1000);
    for (0..1000) |i| words[20 + i] = listPtr(@intCast(999 - i), 2, 8000);
    try expectRootError(error.TraversalLimitExceeded, &words, .{ .traversal_limit_words = 1 << 19 });
}

test "hostile: framing refuses absurd segment tables before allocating" {
    var huge = @as([16]u8, @splat(0));
    std.mem.writeInt(u32, huge[0..4], 0, .little);
    std.mem.writeInt(u32, huge[4..8], 0xffff_ffff, .little);
    var r: std.Io.Reader = .fixed(&huge);
    try testing.expectError(error.MessageTooLarge, capnp.readMessage(testing.failing_allocator, &r, .{}));
    var many = @as([8]u8, @splat(0));
    std.mem.writeInt(u32, many[0..4], 100_000, .little);
    r = .fixed(&many);
    try testing.expectError(error.TooManySegments, capnp.readMessage(testing.failing_allocator, &r, .{}));
    // A table that promises more bytes than arrive.
    var short = @as([16]u8, @splat(0));
    std.mem.writeInt(u32, short[4..8], 3, .little);
    r = .fixed(&short);
    try testing.expectError(error.EndOfStream, capnp.readMessage(gpa, &r, .{}));
}

test "hostile: random corruption of a valid message never crashes" {
    var mb = capnp.MessageBuilder.init(gpa);
    defer mb.deinit();
    mb.next_size = 16;
    try fillAllTypes(try mb.initRoot(all.AllTypes));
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
        var msg = capnp.readMessage(gpa, &r, .{ .traversal_limit_words = 1 << 16 }) catch {
            outcomes[0] += 1;
            continue;
        };
        defer msg.deinit();
        const root = msg.getRoot(all.AllTypes) catch {
            outcomes[0] += 1;
            continue;
        };
        if (walkAllTypes(root)) |_| outcomes[1] += 1 else |_| outcomes[0] += 1;
    }
    // Both paths ran: some corruptions are caught, some are harmless.
    try testing.expect(outcomes[0] > 0 and outcomes[1] > 0);
}
