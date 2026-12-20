//! Wire-level readers and builders: pointers, structs, and lists.
//!
//! Readers never trust their input. Every pointer is bounds-checked against
//! its segment, every followed pointer is charged against the message's
//! traversal limit, and every struct or list pointer followed uses one level
//! of the nesting limit. Builders write into segments they allocated
//! themselves, so they trust their own pointers and assert instead.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;

pub const Error = error{
    OutOfMemory,
    /// A pointer or object lies outside its segment.
    PointerOutOfBounds,
    /// A far pointer names a missing segment, a landing pad is malformed,
    /// or a list tag is not a struct tag.
    InvalidPointer,
    /// The message reads more words than `ReaderOptions.traversal_limit_words`.
    TraversalLimitExceeded,
    /// Pointers nest deeper than `ReaderOptions.nesting_limit`.
    NestingLimitExceeded,
    /// A struct pointer was expected and a list pointer was found, or the reverse.
    UnexpectedPointerType,
    /// A list's elements cannot be read as the schema's element type.
    IncompatibleListType,
    /// Text is empty or not NUL-terminated.
    InvalidText,
    /// A segment's length is not a whole number of words.
    InvalidSegment,
    /// Capability pointers need RPC, which this library does not implement yet.
    UnsupportedCapability,
    /// An object or list is larger than a segment can hold.
    MessageTooLarge,
};

pub const ElementSize = enum(u3) {
    void = 0,
    bit = 1,
    byte = 2,
    two_bytes = 3,
    four_bytes = 4,
    eight_bytes = 5,
    pointer = 6,
    inline_composite = 7,
};

pub fn dataBitsPerElement(es: ElementSize) u32 {
    return switch (es) {
        .void, .pointer, .inline_composite => 0,
        .bit => 1,
        .byte => 8,
        .two_bytes => 16,
        .four_bytes => 32,
        .eight_bytes => 64,
    };
}

pub fn pointersPerElement(es: ElementSize) u16 {
    return if (es == .pointer) 1 else 0;
}

// ---------------------------------------------------------------------------
// Wire encoding

/// Largest segment, in words. Near pointers carry a signed 30-bit offset and
/// far pointers a 29-bit one, so no segment may be larger.
pub const max_segment_words: u32 = std.math.maxInt(u29);
/// Largest element count of a list.
pub const max_list_elements: u32 = std.math.maxInt(u29);

const word_bytes = 8;
const word_bits = 64;

/// What a pointer points at, from its low two bits.
const PointerKind = enum(u2) { @"struct" = 0, list = 1, far = 2, other = 3 };

const StructPointer = packed struct(u64) {
    kind: PointerKind = .@"struct",
    /// Words from the end of the pointer to the struct.
    offset_words: i30,
    data_words: u16,
    ptr_count: u16,
};

const ListPointer = packed struct(u64) {
    kind: PointerKind = .list,
    /// Words from the end of the pointer to the first element.
    offset_words: i30,
    element_size: ElementSize,
    /// The element count, or for `.inline_composite` the words after the tag.
    count: u29,
};

const FarPointer = packed struct(u64) {
    kind: PointerKind = .far,
    /// Whether the landing pad is two words: a far pointer to the content,
    /// then the content's tag.
    double: bool,
    pad_offset_words: u29,
    segment_id: u32,
};

/// The word before the elements of an `.inline_composite` list.
const CompositeTag = packed struct(u64) {
    kind: PointerKind = .@"struct",
    element_count: u30,
    data_words: u16,
    ptr_count: u16,
};

comptime {
    // Struct and list pointers share the offset field, so code that only
    // moves an object may treat either as a `StructPointer`.
    const offset_bit = @bitOffsetOf(StructPointer, "offset_words");
    assert(offset_bit == @bitOffsetOf(ListPointer, "offset_words"));
    assert(@bitOffsetOf(StructPointer, "data_words") == @bitOffsetOf(CompositeTag, "data_words"));
    assert(max_segment_words <= std.math.maxInt(i30));
    assert(max_list_elements <= std.math.maxInt(@FieldType(CompositeTag, "element_count")));
    for (std.enums.values(ElementSize)) |es| {
        assert(dataBitsPerElement(es) <= word_bits);
        assert(dataBitsPerElement(es) == 0 or pointersPerElement(es) == 0);
    }
}

/// The encoding of a pointer to a struct with no data and no pointers. Its
/// offset is -1 so that it is never all zeros, which would mean null.
const zero_sized_struct: u64 = @bitCast(StructPointer{
    .offset_words = -1,
    .data_words = 0,
    .ptr_count = 0,
});

inline fn kindOf(w: u64) PointerKind {
    return @as(StructPointer, @bitCast(w)).kind;
}

inline fn offsetOf(w: u64) i30 {
    return @as(StructPointer, @bitCast(w)).offset_words;
}

/// `tag`, a struct or list pointer, with its offset replaced.
inline fn withOffset(tag: u64, offset_words: i30) u64 {
    assert(kindOf(tag) == .@"struct" or kindOf(tag) == .list);
    var p: StructPointer = @bitCast(tag);
    p.offset_words = offset_words;
    return @bitCast(p);
}

inline fn farPointer(segment_id: u32, pad_offset_words: u32, double: bool) u64 {
    return @bitCast(FarPointer{
        .double = double,
        .pad_offset_words = @intCast(pad_offset_words),
        .segment_id = segment_id,
    });
}

inline fn wordAt(seg: []const u8, index_words: u64) u64 {
    return std.mem.readInt(u64, seg[@intCast(index_words * word_bytes)..][0..word_bytes], .little);
}

inline fn setWord(seg: []u8, index_words: u64, v: u64) void {
    std.mem.writeInt(u64, seg[@intCast(index_words * word_bytes)..][0..word_bytes], v, .little);
}

/// The bytes of `size_words` words starting at word `start_words`.
inline fn wordSlice(seg: anytype, start_words: u64, size_words: u64) @TypeOf(seg) {
    return seg[@intCast(start_words * word_bytes)..][0..@intCast(size_words * word_bytes)];
}

inline fn segWords(seg: []const u8) u64 {
    return @divExact(seg.len, word_bytes);
}

inline fn wordsForBits(bits: u64) u64 {
    return std.math.divCeil(u64, bits, word_bits) catch unreachable;
}

/// How a list's elements are laid out, decoded from its pointer and, for
/// lists of structs, its tag.
const ListShape = struct {
    elem: ElementSize,
    len: u32,
    step_bits: u32,
    data_bits: u32,
    ptr_count: u16,

    fn primitive(es: ElementSize, len: u32) ListShape {
        assert(es != .inline_composite);
        const data_bits = dataBitsPerElement(es);
        const ptr_count = pointersPerElement(es);
        return .{
            .elem = es,
            .len = len,
            .step_bits = data_bits + @as(u32, ptr_count) * word_bits,
            .data_bits = data_bits,
            .ptr_count = ptr_count,
        };
    }

    fn composite(tag: CompositeTag) ListShape {
        assert(tag.kind == .@"struct");
        return .{
            .elem = .inline_composite,
            .len = tag.element_count,
            .step_bits = (@as(u32, tag.data_words) + tag.ptr_count) * word_bits,
            .data_bits = @as(u32, tag.data_words) * word_bits,
            .ptr_count = tag.ptr_count,
        };
    }

    /// Words the elements take, not counting a tag.
    fn elementWords(self: ListShape) u64 {
        return wordsForBits(@as(u64, self.len) * self.step_bits);
    }

    /// Whether elements of this shape can be read as elements of size `es`.
    fn readableAs(self: ListShape, es: ElementSize) bool {
        if (es == self.elem or es == .inline_composite) return self.elem != .bit or es == .bit;
        if (es == .bit or self.elem == .bit) return false;
        return self.data_bits >= dataBitsPerElement(es) and
            self.ptr_count >= pointersPerElement(es);
    }
};

// ---------------------------------------------------------------------------
// Reading

pub const ReaderOptions = struct {
    /// Words the reader may visit before it fails. Each read of an object
    /// counts again, which stops messages that point many times at one large
    /// object. The default, 64 MiB, matches the C++ implementation.
    traversal_limit_words: u64 = 8 * 1024 * 1024,
    /// How deeply struct and list pointers may nest. This also bounds the
    /// recursion of every function that walks a message being read.
    nesting_limit: u32 = 64,
};

/// A message to read, over segments the caller owns. Readers created from it
/// keep a pointer to it, so it must not move while they are in use.
pub const MessageReader = struct {
    segments: []const []const u8,
    traversal_remaining_words: u64,
    nesting_limit: u32,

    pub fn init(segments: []const []const u8, options: ReaderOptions) Error!MessageReader {
        for (segments) |s| if (s.len % word_bytes != 0) return error.InvalidSegment;
        return .{
            .segments = segments,
            .traversal_remaining_words = options.traversal_limit_words,
            .nesting_limit = options.nesting_limit,
        };
    }

    /// The root pointer. A message with no root word reads as an empty root.
    pub fn root(self: *MessageReader) PointerReader {
        if (self.segments.len == 0 or self.segments[0].len < word_bytes) return .{};
        return .{
            .msg = self,
            .seg = self.segments[0],
            .word = 0,
            .nesting = self.nesting_limit,
        };
    }

    /// Whether the message is in canonical form: one segment holding exactly
    /// what `canonicalize` makes of its root. Malformed messages are not.
    pub fn isCanonical(self: *MessageReader, allocator: Allocator) Allocator.Error!bool {
        if (self.segments.len != 1) return false;
        const c = canonicalize(allocator, self.root()) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return false,
        };
        defer allocator.free(c);
        return std.mem.eql(u8, c, self.segments[0]);
    }

    /// Reads the root as struct type `T`, a generated struct.
    pub fn getRoot(self: *MessageReader, comptime T: type) Error!T.Reader {
        return .{ ._r = try self.root().getStruct(null) };
    }

    fn segment(self: *MessageReader, id: u32) Error![]const u8 {
        if (id >= self.segments.len) return error.InvalidPointer;
        return self.segments[id];
    }

    fn charge(self: *MessageReader, words: u64) Error!void {
        if (words > self.traversal_remaining_words) return error.TraversalLimitExceeded;
        self.traversal_remaining_words -= words;
    }
};

const Target = struct {
    seg: []const u8,
    /// The pointer word that describes the object, with its offset ignored.
    tag: u64,
    /// Word index of the object's content in `seg`.
    start_words: u64,
};

/// The word a near pointer at word `at` points to, checked against `seg`.
fn targetIndex(seg: []const u8, at: u64, w: u64) Error!u64 {
    const t: i64 = @as(i64, @intCast(at)) + 1 + offsetOf(w);
    if (t < 0 or t > segWords(seg)) return error.PointerOutOfBounds;
    return @intCast(t);
}

/// A pointer in a message being read. The zero value is a null pointer, which
/// is also what a struct returns for pointer fields it does not have.
pub const PointerReader = struct {
    msg: ?*MessageReader = null,
    seg: []const u8 = &.{},
    word: u32 = 0,
    nesting: u32 = std.math.maxInt(u32),

    pub fn isNull(self: PointerReader) bool {
        return self.seg.len == 0 or wordAt(self.seg, self.word) == 0;
    }

    /// `self`, or when it is null, the pointer encoded in `default`.
    fn orDefault(self: PointerReader, default: ?[]const u8) PointerReader {
        if (!self.isNull()) return self;
        return .{ .seg = default orelse &.{} };
    }

    fn resolve(self: PointerReader) Error!?Target {
        if (self.seg.len == 0) return null;
        assert(self.word < segWords(self.seg));
        const w = wordAt(self.seg, self.word);
        if (w == 0) return null;
        switch (kindOf(w)) {
            .@"struct", .list => return .{
                .seg = self.seg,
                .tag = w,
                .start_words = try targetIndex(self.seg, self.word, w),
            },
            .far => {},
            .other => return error.UnsupportedCapability,
        }
        const far: FarPointer = @bitCast(w);
        const msg = self.msg orelse return error.InvalidPointer;
        const pad_seg = try msg.segment(far.segment_id);
        const pad_words: u64 = if (far.double) 2 else 1;
        if (far.pad_offset_words + pad_words > segWords(pad_seg)) return error.PointerOutOfBounds;
        const pad = wordAt(pad_seg, far.pad_offset_words);
        if (!far.double) {
            if (kindOf(pad) != .@"struct" and kindOf(pad) != .list) return error.InvalidPointer;
            return .{
                .seg = pad_seg,
                .tag = pad,
                .start_words = try targetIndex(pad_seg, far.pad_offset_words, pad),
            };
        }
        const content: FarPointer = @bitCast(pad);
        if (content.kind != .far or content.double) return error.InvalidPointer;
        const tag = wordAt(pad_seg, far.pad_offset_words + 1);
        if (kindOf(tag) != .@"struct" and kindOf(tag) != .list) return error.InvalidPointer;
        const content_seg = try msg.segment(content.segment_id);
        if (content.pad_offset_words > segWords(content_seg)) return error.PointerOutOfBounds;
        return .{ .seg = content_seg, .tag = tag, .start_words = content.pad_offset_words };
    }

    fn charge(self: PointerReader, words: u64) Error!void {
        if (self.msg) |m| try m.charge(words);
    }

    /// Reads a struct. A null pointer reads as `default`, an encoded
    /// single-segment message, or as an empty struct when there is none.
    pub fn getStruct(self: PointerReader, default: ?[]const u8) Error!StructReader {
        const p = self.orDefault(default);
        const t = (try p.resolve()) orelse return .{};
        if (p.nesting == 0) return error.NestingLimitExceeded;
        if (kindOf(t.tag) != .@"struct") return error.UnexpectedPointerType;
        const sp: StructPointer = @bitCast(t.tag);
        const size_words = @as(u64, sp.data_words) + sp.ptr_count;
        if (t.start_words + size_words > segWords(t.seg)) return error.PointerOutOfBounds;
        try p.charge(size_words);
        return .{
            .msg = p.msg,
            .seg = t.seg,
            .data = wordSlice(t.seg, t.start_words, sp.data_words),
            .ptr_word = @intCast(t.start_words + sp.data_words),
            .ptr_count = sp.ptr_count,
            .nesting = p.nesting - 1,
        };
    }

    /// Reads a list. With `expected` set, fails unless the elements can be
    /// read as that size; `.inline_composite` means a list of structs. A null
    /// pointer reads as `default` or as an empty list.
    pub fn getList(
        self: PointerReader,
        expected: ?ElementSize,
        default: ?[]const u8,
    ) Error!ListReader {
        const p = self.orDefault(default);
        const t = (try p.resolve()) orelse return .{};
        if (p.nesting == 0) return error.NestingLimitExceeded;
        if (kindOf(t.tag) != .list) return error.UnexpectedPointerType;
        const lp: ListPointer = @bitCast(t.tag);
        var start_words = t.start_words;
        var shape: ListShape = undefined;
        if (lp.element_size == .inline_composite) {
            const size_words: u64 = lp.count;
            if (t.start_words + 1 + size_words > segWords(t.seg)) return error.PointerOutOfBounds;
            const tag = wordAt(t.seg, t.start_words);
            if (kindOf(tag) != .@"struct") return error.InvalidPointer;
            shape = .composite(@bitCast(tag));
            if (shape.elementWords() > size_words) return error.PointerOutOfBounds;
            try p.charge(size_words + 1);
            start_words += 1;
        } else {
            shape = .primitive(lp.element_size, lp.count);
            if (t.start_words + shape.elementWords() > segWords(t.seg)) {
                return error.PointerOutOfBounds;
            }
            try p.charge(shape.elementWords());
        }
        // Elements with no content cost a word each, so a small message
        // cannot claim a huge list of empty elements.
        if (shape.step_bits == 0) try p.charge(shape.len);
        if (expected) |es| if (!shape.readableAs(es)) return error.IncompatibleListType;
        return .{
            .msg = p.msg,
            .seg = t.seg,
            .start = @intCast(start_words),
            .len = shape.len,
            .step_bits = shape.step_bits,
            .data_bits = shape.data_bits,
            .ptr_count = shape.ptr_count,
            .elem = shape.elem,
            .nesting = p.nesting - 1,
        };
    }

    fn getBytes(self: PointerReader) Error!?[]const u8 {
        const t = (try self.resolve()) orelse return null;
        if (self.nesting == 0) return error.NestingLimitExceeded;
        if (kindOf(t.tag) != .list) return error.UnexpectedPointerType;
        const lp: ListPointer = @bitCast(t.tag);
        if (lp.element_size != .byte) return error.IncompatibleListType;
        const size_words = wordsForBits(@as(u64, lp.count) * 8);
        if (t.start_words + size_words > segWords(t.seg)) return error.PointerOutOfBounds;
        try self.charge(size_words);
        return t.seg[@intCast(t.start_words * word_bytes)..][0..lp.count];
    }

    /// Reads text, without its NUL terminator.
    pub fn getText(self: PointerReader, default: []const u8) Error![]const u8 {
        const b = (try self.getBytes()) orelse return default;
        if (b.len == 0 or b[b.len - 1] != 0) return error.InvalidText;
        return b[0 .. b.len - 1];
    }

    pub fn getData(self: PointerReader, default: []const u8) Error![]const u8 {
        return (try self.getBytes()) orelse default;
    }
};

/// A struct in a message being read. The zero value is an empty struct, whose
/// fields all read as their defaults.
pub const StructReader = struct {
    msg: ?*MessageReader = null,
    seg: []const u8 = &.{},
    data: []const u8 = &.{},
    ptr_word: u32 = 0,
    ptr_count: u16 = 0,
    nesting: u32 = std.math.maxInt(u32),

    /// Reads an integer or float at `byte_offset` in the data section. Fields
    /// past the end of the data section, written by an older schema, read as
    /// `default`.
    pub fn readData(
        self: StructReader,
        comptime T: type,
        comptime byte_offset: u32,
        default: T,
    ) T {
        comptime assert(byte_offset % @sizeOf(T) == 0);
        return readScalar(T, self.data, byte_offset, default);
    }

    pub fn readBool(self: StructReader, comptime bit_offset: u32, default: bool) bool {
        return readBit(self.data, bit_offset) != default;
    }

    pub fn getPointer(self: StructReader, i: u16) PointerReader {
        if (i >= self.ptr_count) return .{};
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .word = self.ptr_word + i,
            .nesting = self.nesting,
        };
    }

    pub fn getStruct(self: StructReader, i: u16, default: ?[]const u8) Error!StructReader {
        return self.getPointer(i).getStruct(default);
    }

    pub fn getText(self: StructReader, i: u16, default: []const u8) Error![]const u8 {
        return self.getPointer(i).getText(default);
    }

    pub fn getData(self: StructReader, i: u16, default: []const u8) Error![]const u8 {
        return self.getPointer(i).getData(default);
    }

    pub fn hasPointer(self: StructReader, i: u16) bool {
        return !self.getPointer(i).isNull();
    }
};

/// Reads a scalar stored XOR its default. Bytes past the end of `data` read
/// as zero, so a field an older schema did not have reads as its default.
fn readScalar(comptime T: type, data: []const u8, byte_offset: u64, default: T) T {
    comptime assert(@sizeOf(T) == @bitSizeOf(T) / 8);
    const U = @Int(.unsigned, @bitSizeOf(T));
    const raw: U = if (byte_offset + @sizeOf(T) <= data.len)
        std.mem.readInt(U, data[@intCast(byte_offset)..][0..@sizeOf(T)], .little)
    else
        0;
    return @bitCast(raw ^ @as(U, @bitCast(default)));
}

fn writeScalar(comptime T: type, data: []u8, byte_offset: u64, value: T, default: T) void {
    const U = @Int(.unsigned, @bitSizeOf(T));
    assert(byte_offset + @sizeOf(T) <= data.len);
    const raw = @as(U, @bitCast(value)) ^ @as(U, @bitCast(default));
    std.mem.writeInt(U, data[@intCast(byte_offset)..][0..@sizeOf(T)], raw, .little);
}

fn readBit(data: []const u8, bit_offset: u64) bool {
    const byte = bit_offset / 8;
    if (byte >= data.len) return false;
    return (data[@intCast(byte)] >> @intCast(bit_offset % 8)) & 1 == 1;
}

fn writeBit(data: []u8, bit_offset: u64, value: bool) void {
    const byte = &data[@intCast(bit_offset / 8)];
    const mask = @as(u8, 1) << @intCast(bit_offset % 8);
    if (value) byte.* |= mask else byte.* &= ~mask;
}

/// A list in a message being read. The zero value is an empty list.
pub const ListReader = struct {
    msg: ?*MessageReader = null,
    seg: []const u8 = &.{},
    /// Word index of the first element.
    start: u32 = 0,
    len: u32 = 0,
    step_bits: u32 = 0,
    data_bits: u32 = 0,
    ptr_count: u16 = 0,
    /// The element size on the wire.
    elem: ElementSize = .void,
    nesting: u32 = std.math.maxInt(u32),

    fn elemBit(self: ListReader, i: u32) u64 {
        assert(i < self.len);
        return @as(u64, self.start) * word_bits + @as(u64, i) * self.step_bits;
    }

    /// Reads element `i` as a struct. Lists of primitives and pointers read
    /// as structs whose only field is the element.
    pub fn getStruct(self: ListReader, i: u32) StructReader {
        const byte = self.elemBit(i) / 8;
        const data_bytes = self.data_bits / 8;
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data = self.seg[@intCast(byte)..][0..data_bytes],
            .ptr_word = @intCast((byte + data_bytes) / word_bytes),
            .ptr_count = self.ptr_count,
            .nesting = self.nesting,
        };
    }

    pub fn readData(self: ListReader, comptime T: type, i: u32) T {
        if (self.data_bits < @bitSizeOf(T)) return 0;
        return readScalar(T, self.seg, self.elemBit(i) / 8, 0);
    }

    pub fn readBool(self: ListReader, i: u32) bool {
        const bit = self.elemBit(i);
        return self.data_bits != 0 and readBit(self.seg, bit);
    }

    pub fn getPointer(self: ListReader, i: u32) PointerReader {
        if (self.ptr_count == 0) return .{};
        const byte = self.elemBit(i) / 8 + self.data_bits / 8;
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .word = @intCast(byte / word_bytes),
            .nesting = self.nesting,
        };
    }
};

// ---------------------------------------------------------------------------
// Building

const Loc = struct { seg: u32, word: u32 };

/// A message being built. All segments come from `allocator`, except the
/// first when `initBuffer` supplies it. Builders created from it keep a
/// pointer to it, so it must not move while they are in use.
pub const MessageBuilder = struct {
    allocator: Allocator,
    segments: std.ArrayList(Segment) = .empty,
    /// Size in words of the next segment allocated.
    next_size: u32 = 1024,
    /// Whether each new segment is twice the size of the last.
    grow: bool = true,
    first_buffer: ?[]align(word_bytes) u8 = null,

    const Segment = struct { bytes: []align(word_bytes) u8, used_words: u32, owned: bool };

    /// Growth stops at 512 MiB segments, as in the C++ implementation.
    const max_grown_words: u32 = 1 << 26;

    pub fn init(allocator: Allocator) MessageBuilder {
        return .{ .allocator = allocator };
    }

    /// Uses `buffer` as the first segment, so small messages allocate only
    /// the segment list. `buffer` must be at least one word.
    pub fn initBuffer(allocator: Allocator, buffer: []align(word_bytes) u8) MessageBuilder {
        assert(buffer.len >= word_bytes);
        return .{ .allocator = allocator, .first_buffer = buffer };
    }

    pub fn deinit(self: *MessageBuilder) void {
        for (self.segments.items) |s| if (s.owned) self.allocator.free(s.bytes);
        self.segments.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn segmentCount(self: *const MessageBuilder) usize {
        return self.segments.items.len;
    }

    /// The written part of segment `i`.
    pub fn segment(self: *const MessageBuilder, i: usize) []const u8 {
        const s = self.segments.items[i];
        return wordSlice(s.bytes, 0, s.used_words);
    }

    fn bytes(self: *MessageBuilder, seg: u32) []u8 {
        return self.segments.items[seg].bytes;
    }

    fn newSegment(self: *MessageBuilder, min_words: u32) Error!u32 {
        assert(min_words <= max_segment_words);
        try self.segments.ensureUnusedCapacity(self.allocator, 1);
        const first = if (self.segments.items.len == 0) self.first_buffer else null;
        var seg: Segment = undefined;
        if (first != null and segWords(first.?) >= min_words) {
            const size_words = @min(segWords(first.?), max_segment_words);
            seg = .{ .bytes = wordSlice(first.?, 0, size_words), .used_words = 0, .owned = false };
        } else {
            const size_words = @min(@max(min_words, self.next_size), max_segment_words);
            const size_bytes = @as(usize, size_words) * word_bytes;
            const b = try self.allocator.alignedAlloc(u8, .@"8", size_bytes);
            seg = .{ .bytes = b, .used_words = 0, .owned = true };
            if (self.grow) self.next_size = @min(self.next_size *| 2, max_grown_words);
        }
        assert(segWords(seg.bytes) >= min_words);
        @memset(seg.bytes, 0);
        self.segments.appendAssumeCapacity(seg);
        return @intCast(self.segments.items.len - 1);
    }

    fn hasRoom(self: *MessageBuilder, seg: u32, size_words: u64) bool {
        const s = self.segments.items[seg];
        return s.used_words + size_words <= segWords(s.bytes);
    }

    fn bump(self: *MessageBuilder, seg: u32, size_words: u32) Loc {
        assert(self.hasRoom(seg, size_words));
        const s = &self.segments.items[seg];
        const at = s.used_words;
        s.used_words += size_words;
        return .{ .seg = seg, .word = at };
    }

    /// Allocates zeroed words, in the last segment when they fit.
    fn allocate(self: *MessageBuilder, size_words: u64) Error!Loc {
        if (size_words > max_segment_words) return error.MessageTooLarge;
        const n = self.segments.items.len;
        if (n > 0 and self.hasRoom(@intCast(n - 1), size_words)) {
            return self.bump(@intCast(n - 1), @intCast(size_words));
        }
        const seg = try self.newSegment(@intCast(size_words));
        return self.bump(seg, @intCast(size_words));
    }

    /// The struct a builder target describes.
    fn structAt(self: *MessageBuilder, t: BuilderTarget) StructBuilder {
        const sp: StructPointer = @bitCast(t.tag);
        assert(sp.kind == .@"struct");
        return .{
            .msg = self,
            .seg = t.seg,
            .data_word = t.start,
            .data_words = sp.data_words,
            .ptr_count = sp.ptr_count,
        };
    }

    /// The list a builder target describes.
    fn listAt(self: *MessageBuilder, t: BuilderTarget) ListBuilder {
        const lp: ListPointer = @bitCast(t.tag);
        assert(lp.kind == .list);
        if (lp.element_size != .inline_composite) {
            return .init(self, t.seg, t.start, .primitive(lp.element_size, lp.count));
        }
        const shape: ListShape = .composite(@bitCast(wordAt(self.bytes(t.seg), t.start)));
        assert(shape.elementWords() <= lp.count);
        return .init(self, t.seg, t.start + 1, shape);
    }

    pub fn rootPointer(self: *MessageBuilder) Error!PointerBuilder {
        if (self.segments.items.len == 0) _ = try self.allocate(1);
        return .{ .msg = self, .seg = 0, .word = 0 };
    }

    /// Starts the root as an empty struct of type `T`, a generated struct.
    pub fn initRoot(self: *MessageBuilder, comptime T: type) Error!T.Builder {
        return .{ ._b = try (try self.rootPointer()).initStruct(T.data_words, T.ptr_count) };
    }

    pub fn getRoot(self: *MessageBuilder, comptime T: type) Error!T.Builder {
        const p = try self.rootPointer();
        return .{ ._b = try p.getStruct(T.data_words, T.ptr_count, null) };
    }

    /// Sets the root to a deep copy of `value`.
    pub fn setRoot(self: *MessageBuilder, comptime T: type, value: T.Reader) Error!void {
        try (try self.rootPointer()).setStruct(value._r);
    }
};

const BuilderTarget = struct {
    seg: u32,
    /// The pointer word that describes the object, with its offset ignored.
    tag: u64,
    /// Word index of the object in `seg`: its content, or a list's tag.
    start: u32,
};

/// Words the object `t` takes, a list's tag included.
fn objectWords(t: BuilderTarget) u32 {
    switch (kindOf(t.tag)) {
        .@"struct" => {
            const sp: StructPointer = @bitCast(t.tag);
            return @as(u32, sp.data_words) + sp.ptr_count;
        },
        .list => {
            const lp: ListPointer = @bitCast(t.tag);
            if (lp.element_size == .inline_composite) return @as(u32, lp.count) + 1;
            return @intCast(ListShape.primitive(lp.element_size, lp.count).elementWords());
        },
        .far, .other => unreachable,
    }
}

/// A pointer in a message being built.
pub const PointerBuilder = struct {
    msg: *MessageBuilder,
    seg: u32,
    word: u32,

    fn bytes(self: PointerBuilder) []u8 {
        return self.msg.bytes(self.seg);
    }

    fn get(self: PointerBuilder) u64 {
        return wordAt(self.bytes(), self.word);
    }

    fn set(self: PointerBuilder, v: u64) void {
        setWord(self.bytes(), self.word, v);
    }

    pub fn isNull(self: PointerBuilder) bool {
        return self.get() == 0;
    }

    /// Sets the pointer to null and zeroes what it pointed to, which stays
    /// in the message as unused space.
    pub fn clear(self: PointerBuilder) void {
        self.zeroTarget();
        self.set(0);
    }

    /// Zeroes the object the pointer points to, its landing pads, and
    /// everything it points to in turn, so replaced data never reaches the
    /// output. It recurses once per level of nesting: data copied from a
    /// reader is bounded by the reader's nesting limit, and data built by
    /// hand is as deep as its builder made it.
    fn zeroTarget(self: PointerBuilder) void {
        const w = self.get();
        if (w == 0 or kindOf(w) == .other) return;
        const t = self.resolve().?;
        if (kindOf(w) == .far) {
            const far: FarPointer = @bitCast(w);
            const pad_words: u32 = if (far.double) 2 else 1;
            @memset(wordSlice(self.msg.bytes(far.segment_id), far.pad_offset_words, pad_words), 0);
        }
        switch (kindOf(t.tag)) {
            .@"struct" => self.msg.structAt(t).view().zeroPointers(),
            .list => {
                const l = self.msg.listAt(t);
                if (l.ptr_count > 0) for (0..l.len) |i| l.elementView(@intCast(i)).zeroPointers();
            },
            .far, .other => unreachable,
        }
        @memset(wordSlice(self.msg.bytes(t.seg), t.start, objectWords(t)), 0);
    }

    fn writeNear(self: PointerBuilder, target_word: u32, tag: u64) void {
        const offset_words = @as(i64, target_word) - self.word - 1;
        self.set(withOffset(tag, @intCast(offset_words)));
    }

    /// Allocates `size_words` for an object described by `tag` and points at
    /// them. When the pointer's segment is full, the object goes elsewhere
    /// behind a landing pad.
    fn alloc(self: PointerBuilder, size_words: u64, tag: u64) Error!Loc {
        self.zeroTarget();
        const m = self.msg;
        if (size_words <= max_segment_words and m.hasRoom(self.seg, size_words)) {
            const loc = m.bump(self.seg, @intCast(size_words));
            self.writeNear(loc.word, tag);
            return loc;
        }
        const pad = try m.allocate(size_words + 1);
        setWord(m.bytes(pad.seg), pad.word, withOffset(tag, 0));
        self.set(farPointer(pad.seg, pad.word, false));
        return .{ .seg = pad.seg, .word = pad.word + 1 };
    }

    /// What the pointer points to. Builders wrote every pointer themselves,
    /// so this trusts them. Capability pointers resolve to null.
    fn resolve(self: PointerBuilder) ?BuilderTarget {
        const w = self.get();
        if (w == 0) return null;
        switch (kindOf(w)) {
            .@"struct", .list => return .{
                .seg = self.seg,
                .tag = w,
                .start = @intCast(@as(i64, self.word) + 1 + offsetOf(w)),
            },
            .far => {},
            .other => return null,
        }
        const far: FarPointer = @bitCast(w);
        const b = self.msg.bytes(far.segment_id);
        const pad = wordAt(b, far.pad_offset_words);
        if (!far.double) return .{
            .seg = far.segment_id,
            .tag = pad,
            .start = @intCast(@as(i64, far.pad_offset_words) + 1 + offsetOf(pad)),
        };
        const content: FarPointer = @bitCast(pad);
        assert(content.kind == .far and !content.double);
        return .{
            .seg = content.segment_id,
            .tag = wordAt(b, far.pad_offset_words + 1),
            .start = content.pad_offset_words,
        };
    }

    pub fn initStruct(self: PointerBuilder, data_words: u16, ptr_count: u16) Error!StructBuilder {
        if (data_words == 0 and ptr_count == 0) {
            self.zeroTarget();
            self.set(zero_sized_struct);
            return .{
                .msg = self.msg,
                .seg = self.seg,
                .data_word = self.word,
                .data_words = 0,
                .ptr_count = 0,
            };
        }
        const tag: StructPointer = .{
            .offset_words = 0,
            .data_words = data_words,
            .ptr_count = ptr_count,
        };
        const loc = try self.alloc(@as(u64, data_words) + ptr_count, @bitCast(tag));
        return .{
            .msg = self.msg,
            .seg = loc.seg,
            .data_word = loc.word,
            .data_words = data_words,
            .ptr_count = ptr_count,
        };
    }

    /// What the pointer points to. A null pointer first gets a copy of
    /// `default`, a trusted encoded pointer, when there is one.
    fn resolveOrCopy(self: PointerBuilder, default: ?[]const u8) Error!?BuilderTarget {
        if (self.resolve()) |t| return t;
        const d = default orelse return null;
        try self.copyFrom(.{ .seg = d });
        return self.resolve();
    }

    /// Returns the struct the pointer points to, creating it when the pointer
    /// is null. A struct written by an older schema is smaller; it is moved
    /// to a new struct of the current size first.
    pub fn getStruct(
        self: PointerBuilder,
        data_words: u16,
        ptr_count: u16,
        default: ?[]const u8,
    ) Error!StructBuilder {
        const t = (try self.resolveOrCopy(default)) orelse {
            return self.initStruct(data_words, ptr_count);
        };
        if (kindOf(t.tag) != .@"struct") return error.UnexpectedPointerType;
        const old = self.msg.structAt(t);
        if (old.data_words >= data_words and old.ptr_count >= ptr_count) return old;
        self.set(0); // Detach, so initStruct does not zero the old struct yet.
        const new = try self.initStruct(
            @max(data_words, old.data_words),
            @max(ptr_count, old.ptr_count),
        );
        try upgradeElement(new, old.view());
        @memset(wordSlice(self.msg.bytes(t.seg), t.start, objectWords(t)), 0);
        return new;
    }

    /// Sets the pointer to a deep copy of `src`.
    pub fn setStruct(self: PointerBuilder, src: StructReader) Error!void {
        return self.copyStruct(src, false);
    }

    /// Copies a struct. A canonical copy drops trailing zero data words and
    /// trailing null pointers.
    fn copyStruct(self: PointerBuilder, src: StructReader, canonical: bool) Error!void {
        const size: Size = if (canonical) canonicalSize(src) else .{
            .data_bytes = @intCast(src.data.len),
            .ptr_count = src.ptr_count,
        };
        const data_words = std.math.divCeil(u32, size.data_bytes, word_bytes) catch unreachable;
        const sb = try self.initStruct(@intCast(data_words), size.ptr_count);
        try copyElement(sb, src, size, canonical);
    }

    pub fn initList(self: PointerBuilder, es: ElementSize, n: u32) Error!ListBuilder {
        assert(es != .inline_composite);
        if (n > max_list_elements) return error.MessageTooLarge;
        const shape: ListShape = .primitive(es, n);
        const tag: ListPointer = .{ .offset_words = 0, .element_size = es, .count = @intCast(n) };
        const loc = try self.alloc(shape.elementWords(), @bitCast(tag));
        return .init(self.msg, loc.seg, loc.word, shape);
    }

    pub fn initStructList(
        self: PointerBuilder,
        n: u32,
        data_words: u16,
        ptr_count: u16,
    ) Error!ListBuilder {
        if (n > max_list_elements) return error.MessageTooLarge;
        const element_tag: CompositeTag = .{
            .element_count = @intCast(n),
            .data_words = data_words,
            .ptr_count = ptr_count,
        };
        const shape: ListShape = .composite(element_tag);
        const size_words = shape.elementWords();
        if (size_words > max_segment_words - 1) return error.MessageTooLarge;
        const tag: ListPointer = .{
            .offset_words = 0,
            .element_size = .inline_composite,
            .count = @intCast(size_words),
        };
        const loc = try self.alloc(size_words + 1, @bitCast(tag));
        setWord(self.msg.bytes(loc.seg), loc.word, @bitCast(element_tag));
        return .init(self.msg, loc.seg, loc.word + 1, shape);
    }

    /// Returns the list the pointer points to. A null pointer gives a copy
    /// of `default`, or an empty list. For lists of structs, pass the
    /// struct's size; elements written by an older schema are moved to a new
    /// list of the current size first.
    pub fn getList(
        self: PointerBuilder,
        es: ElementSize,
        data_words: u16,
        ptr_count: u16,
        default: ?[]const u8,
    ) Error!ListBuilder {
        const t = (try self.resolveOrCopy(default)) orelse {
            return .init(self.msg, self.seg, 0, .{
                .elem = es,
                .len = 0,
                .step_bits = 0,
                .data_bits = 0,
                .ptr_count = 0,
            });
        };
        if (kindOf(t.tag) != .list) return error.UnexpectedPointerType;
        const old = self.msg.listAt(t);
        const old_shape = old.shape();
        if (es != .inline_composite) {
            if (!old_shape.readableAs(es)) return error.IncompatibleListType;
            return old;
        }
        if (old.elem == .bit) return error.IncompatibleListType;
        if (old.elem == .inline_composite and old.data_bits >= @as(u32, data_words) * word_bits and
            old.ptr_count >= ptr_count) return old;
        // Move each element into a list of structs of the current size.
        const old_data_words: u16 = @intCast(wordsForBits(old.data_bits));
        self.set(0); // Detach, so initStructList does not zero the old list yet.
        const new = try self.initStructList(
            old.len,
            @max(data_words, old_data_words),
            @max(ptr_count, old.ptr_count),
        );
        for (0..old.len) |i| {
            const e: u32 = @intCast(i);
            try upgradeElement(new.getStruct(e), old.elementView(e));
        }
        @memset(wordSlice(self.msg.bytes(t.seg), t.start, objectWords(t)), 0);
        return new;
    }

    pub fn setText(self: PointerBuilder, text: []const u8) Error!void {
        if (text.len >= max_list_elements) return error.MessageTooLarge;
        const lb = try self.initList(.byte, @intCast(text.len + 1));
        @memcpy(lb.bytes()[0..text.len], text);
    }

    pub fn initData(self: PointerBuilder, n: u32) Error![]u8 {
        const lb = try self.initList(.byte, n);
        return lb.bytes()[0..n];
    }

    pub fn setData(self: PointerBuilder, data: []const u8) Error!void {
        if (data.len > max_list_elements) return error.MessageTooLarge;
        @memcpy(try self.initData(@intCast(data.len)), data);
    }

    fn getBytes(self: PointerBuilder) Error!?[]u8 {
        const t = self.resolve() orelse return null;
        if (kindOf(t.tag) != .list) return error.UnexpectedPointerType;
        const lp: ListPointer = @bitCast(t.tag);
        if (lp.element_size != .byte) return error.IncompatibleListType;
        return self.msg.bytes(t.seg)[@as(usize, t.start) * word_bytes ..][0..lp.count];
    }

    /// Returns the text, first copying a non-empty `default` into the
    /// message when the pointer is null, as the C++ implementation does.
    pub fn getText(self: PointerBuilder, default: []const u8) Error![]const u8 {
        if (default.len > 0 and self.resolve() == null) try self.setText(default);
        const b = (try self.getBytes()) orelse return default;
        if (b.len == 0 or b[b.len - 1] != 0) return error.InvalidText;
        return b[0 .. b.len - 1];
    }

    /// Returns the data, first copying a non-empty `default` into the
    /// message when the pointer is null.
    pub fn getData(self: PointerBuilder, default: []const u8) Error![]const u8 {
        if (default.len > 0 and self.resolve() == null) try self.setData(default);
        return (try self.getBytes()) orelse default;
    }

    /// Sets the pointer to a deep copy of what `src` points to. `src` may be
    /// untrusted: the copy reads it with all of its reader's checks.
    pub fn copyFrom(self: PointerBuilder, src: PointerReader) Error!void {
        return self.copy(src, false);
    }

    /// Copies what `src` points to. It recurses once per level of nesting,
    /// which the reader's nesting limit bounds.
    fn copy(self: PointerBuilder, src: PointerReader, canonical: bool) Error!void {
        const t = (try src.resolve()) orelse return self.clear();
        return switch (kindOf(t.tag)) {
            .@"struct" => self.copyStruct(try src.getStruct(null), canonical),
            .list => self.copyList(try src.getList(null, null), canonical),
            .far, .other => unreachable,
        };
    }

    /// Sets the pointer to a deep copy of a list, keeping its wire encoding.
    pub fn setList(self: PointerBuilder, src: ListReader) Error!void {
        return self.copyList(src, false);
    }

    /// Copies a list. Padding bits after the last element are not copied. A
    /// canonical copy of a struct list sizes every element to the largest
    /// canonical element.
    fn copyList(self: PointerBuilder, src: ListReader, canonical: bool) Error!void {
        switch (src.elem) {
            .inline_composite => {
                var size: Size = .{ .data_bytes = src.data_bits / 8, .ptr_count = src.ptr_count };
                if (canonical) {
                    size = .{ .data_bytes = 0, .ptr_count = 0 };
                    for (0..src.len) |i| {
                        const c = canonicalSize(src.getStruct(@intCast(i)));
                        size.data_bytes = @max(size.data_bytes, c.data_bytes);
                        size.ptr_count = @max(size.ptr_count, c.ptr_count);
                    }
                }
                const data_words = @divExact(size.data_bytes, word_bytes);
                const lb = try self.initStructList(src.len, @intCast(data_words), size.ptr_count);
                for (0..src.len) |i| {
                    const e: u32 = @intCast(i);
                    try copyElement(lb.getStruct(e), src.getStruct(e), size, canonical);
                }
            },
            .pointer => {
                const lb = try self.initList(.pointer, src.len);
                for (0..src.len) |i| {
                    const e: u32 = @intCast(i);
                    try lb.getPointer(e).copy(src.getPointer(e), canonical);
                }
            },
            else => {
                const lb = try self.initList(src.elem, src.len);
                const bits = @as(u64, src.len) * src.step_bits;
                const whole: usize = @intCast(bits / 8);
                const dst = lb.bytes();
                const from = src.seg[@as(usize, src.start) * word_bytes ..];
                @memcpy(dst[0..whole], from[0..whole]);
                if (bits % 8 != 0) {
                    dst[whole] = from[whole] & ((@as(u8, 1) << @intCast(bits % 8)) - 1);
                }
            },
        }
    }

    /// Points `self` at what `src` points to, then nulls `src`. Both are in
    /// the same message.
    fn transferFrom(self: PointerBuilder, src: PointerBuilder) Error!void {
        assert(self.msg == src.msg);
        const w = src.get();
        src.set(0);
        if (w == 0 or kindOf(w) == .far or kindOf(w) == .other) return self.set(w);
        const sp: StructPointer = @bitCast(w);
        if (sp.kind == .@"struct" and sp.data_words == 0 and sp.ptr_count == 0) {
            return self.set(zero_sized_struct);
        }
        const target: u32 = @intCast(@as(i64, src.word) + 1 + offsetOf(w));
        if (self.seg == src.seg) return self.writeNear(target, w);
        const m = self.msg;
        if (m.hasRoom(src.seg, 1)) {
            const pad = m.bump(src.seg, 1);
            (PointerBuilder{ .msg = m, .seg = pad.seg, .word = pad.word }).writeNear(target, w);
            return self.set(farPointer(pad.seg, pad.word, false));
        }
        const pad = try m.allocate(2);
        const b = m.bytes(pad.seg);
        setWord(b, pad.word, farPointer(src.seg, target, false));
        setWord(b, pad.word + 1, withOffset(w, 0));
        self.set(farPointer(pad.seg, pad.word, true));
    }
};

const Size = struct { data_bytes: u32, ptr_count: u16 };

/// The size of a struct without trailing zero data words and null pointers.
fn canonicalSize(s: StructReader) Size {
    var data_bytes: u32 = @intCast(s.data.len / word_bytes * word_bytes);
    while (data_bytes > 0 and
        std.mem.allEqual(u8, s.data[data_bytes - word_bytes .. data_bytes], 0))
    {
        data_bytes -= word_bytes;
    }
    var ptr_count = s.ptr_count;
    while (ptr_count > 0 and s.getPointer(ptr_count - 1).isNull()) ptr_count -= 1;
    assert(data_bytes % word_bytes == 0);
    return .{ .data_bytes = data_bytes, .ptr_count = ptr_count };
}

/// Copies the first `size` of struct `src` into `dst`.
fn copyElement(dst: StructBuilder, src: StructReader, size: Size, canonical: bool) Error!void {
    const n = @min(size.data_bytes, src.data.len);
    @memcpy(dst.data()[0..n], src.data[0..n]);
    for (0..@min(size.ptr_count, src.ptr_count)) |i| {
        const p: u16 = @intCast(i);
        try dst.getPointer(p).copy(src.getPointer(p), canonical);
    }
}

/// The words `p` and everything it points to take, not counting `p`. It
/// recurses once per level of nesting, which the reader's nesting limit
/// bounds.
pub fn totalSize(p: PointerReader) Error!u64 {
    const t = (try p.resolve()) orelse return 0;
    if (kindOf(t.tag) == .@"struct") {
        const s = try p.getStruct(null);
        var n: u64 = s.data.len / word_bytes + s.ptr_count;
        for (0..s.ptr_count) |i| n += try totalSize(s.getPointer(@intCast(i)));
        return n;
    }
    const l = try p.getList(null, null);
    var n: u64 = wordsForBits(@as(u64, l.len) * l.step_bits);
    if (l.elem == .inline_composite) n += 1;
    if (l.ptr_count > 0) for (0..l.len) |i| {
        const e = l.getStruct(@intCast(i));
        for (0..e.ptr_count) |j| n += try totalSize(e.getPointer(@intCast(j)));
    };
    return n;
}

/// Encodes what `src` points to in canonical form: one segment, objects in
/// preorder, trailing zero data words and null pointers dropped. Equal
/// values always have equal canonical forms, so they can be hashed or
/// signed. Returns the segment, root pointer included; free it with
/// `allocator`.
pub fn canonicalize(allocator: Allocator, src: PointerReader) Error![]align(8) u8 {
    const size_words = try totalSize(src) + 1;
    if (size_words > max_segment_words) return error.MessageTooLarge;
    var mb = MessageBuilder.init(allocator);
    defer mb.deinit();
    mb.next_size = @intCast(size_words);
    try (try mb.rootPointer()).copy(src, true);
    // Canonical objects never exceed their source, so one segment of the
    // source's total size holds them all.
    assert(mb.segmentCount() == 1);
    assert(segWords(mb.segment(0)) <= size_words);
    const out = try allocator.alignedAlloc(u8, .@"8", mb.segment(0).len);
    @memcpy(out, mb.segment(0));
    return out;
}

/// Copies an element's data and moves its pointers into a larger element.
fn upgradeElement(new: StructBuilder, old: ElementView) Error!void {
    assert(new.data_words * word_bytes >= old.data_bytes);
    assert(new.ptr_count >= old.ptr_count);
    const old_data = old.msg.bytes(old.seg)[old.data_byte..][0..old.data_bytes];
    @memcpy(new.data()[0..old.data_bytes], old_data);
    for (0..old.ptr_count) |i| {
        const p: u16 = @intCast(i);
        try new.getPointer(p).transferFrom(old.getPointer(p));
    }
}

/// An element of a list being built, or a struct, located to the byte so
/// that it also describes elements of lists of primitives.
const ElementView = struct {
    msg: *MessageBuilder,
    seg: u32,
    data_byte: usize,
    data_bytes: u32,
    ptr_word: u32,
    ptr_count: u16,

    fn getPointer(self: ElementView, i: u16) PointerBuilder {
        assert(i < self.ptr_count);
        return .{ .msg = self.msg, .seg = self.seg, .word = self.ptr_word + i };
    }

    fn zeroPointers(self: ElementView) void {
        for (0..self.ptr_count) |i| self.getPointer(@intCast(i)).zeroTarget();
    }
};

/// A struct in a message being built.
pub const StructBuilder = struct {
    msg: *MessageBuilder,
    seg: u32,
    data_word: u32,
    data_words: u16,
    ptr_count: u16,

    pub fn data(self: StructBuilder) []u8 {
        return wordSlice(self.msg.bytes(self.seg), self.data_word, self.data_words);
    }

    pub fn readData(
        self: StructBuilder,
        comptime T: type,
        comptime byte_offset: u32,
        default: T,
    ) T {
        comptime assert(byte_offset % @sizeOf(T) == 0);
        return readScalar(T, self.data(), byte_offset, default);
    }

    /// Writes a scalar field. Writes past the data section are dropped; a
    /// builder only has a smaller section than its schema's when it is a
    /// zero-sized struct.
    pub fn writeData(
        self: StructBuilder,
        comptime T: type,
        comptime byte_offset: u32,
        value: T,
        default: T,
    ) void {
        comptime assert(byte_offset % @sizeOf(T) == 0);
        const d = self.data();
        if (byte_offset + @sizeOf(T) > d.len) return;
        writeScalar(T, d, byte_offset, value, default);
    }

    pub fn readBool(self: StructBuilder, comptime bit_offset: u32, default: bool) bool {
        return readBit(self.data(), bit_offset) != default;
    }

    pub fn writeBool(
        self: StructBuilder,
        comptime bit_offset: u32,
        value: bool,
        default: bool,
    ) void {
        const d = self.data();
        if (bit_offset / 8 >= d.len) return;
        writeBit(d, bit_offset, value != default);
    }

    pub fn getPointer(self: StructBuilder, i: u16) PointerBuilder {
        assert(i < self.ptr_count);
        return .{ .msg = self.msg, .seg = self.seg, .word = self.data_word + self.data_words + i };
    }

    fn view(self: StructBuilder) ElementView {
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data_byte = @as(usize, self.data_word) * word_bytes,
            .data_bytes = @as(u32, self.data_words) * word_bytes,
            .ptr_word = self.data_word + self.data_words,
            .ptr_count = self.ptr_count,
        };
    }
};

/// A list in a message being built.
pub const ListBuilder = struct {
    msg: *MessageBuilder,
    seg: u32,
    /// Word index of the first element.
    start: u32,
    len: u32,
    step_bits: u32,
    data_bits: u32,
    ptr_count: u16,
    elem: ElementSize,

    fn init(msg: *MessageBuilder, seg: u32, start: u32, layout: ListShape) ListBuilder {
        return .{
            .msg = msg,
            .seg = seg,
            .start = start,
            .len = layout.len,
            .step_bits = layout.step_bits,
            .data_bits = layout.data_bits,
            .ptr_count = layout.ptr_count,
            .elem = layout.elem,
        };
    }

    fn shape(self: ListBuilder) ListShape {
        return .{
            .elem = self.elem,
            .len = self.len,
            .step_bits = self.step_bits,
            .data_bits = self.data_bits,
            .ptr_count = self.ptr_count,
        };
    }

    fn bytes(self: ListBuilder) []u8 {
        return self.msg.bytes(self.seg)[@as(usize, self.start) * word_bytes ..];
    }

    /// Bit offset of element `i` from the first element.
    fn elemBit(self: ListBuilder, i: u32) u64 {
        assert(i < self.len);
        return @as(u64, i) * self.step_bits;
    }

    pub fn getStruct(self: ListBuilder, i: u32) StructBuilder {
        assert(self.elem == .inline_composite);
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data_word = self.start + @as(u32, @intCast(self.elemBit(i) / word_bits)),
            .data_words = @intCast(self.data_bits / word_bits),
            .ptr_count = self.ptr_count,
        };
    }

    fn elementView(self: ListBuilder, i: u32) ElementView {
        const elem_byte: usize = @intCast(self.elemBit(i) / 8);
        const byte = @as(usize, self.start) * word_bytes + elem_byte;
        const data_bytes = self.data_bits / 8;
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data_byte = byte,
            .data_bytes = data_bytes,
            .ptr_word = @intCast((byte + data_bytes) / word_bytes),
            .ptr_count = self.ptr_count,
        };
    }

    pub fn readData(self: ListBuilder, comptime T: type, i: u32) T {
        if (self.data_bits < @bitSizeOf(T)) return 0;
        return readScalar(T, self.bytes(), self.elemBit(i) / 8, 0);
    }

    pub fn writeData(self: ListBuilder, comptime T: type, i: u32, value: T) void {
        if (self.data_bits < @bitSizeOf(T)) return;
        writeScalar(T, self.bytes(), self.elemBit(i) / 8, value, 0);
    }

    pub fn readBool(self: ListBuilder, i: u32) bool {
        const bit = self.elemBit(i);
        return self.data_bits != 0 and readBit(self.bytes(), bit);
    }

    pub fn writeBool(self: ListBuilder, i: u32, value: bool) void {
        const bit = self.elemBit(i);
        if (self.data_bits != 0) writeBit(self.bytes(), bit, value);
    }

    pub fn getPointer(self: ListBuilder, i: u32) PointerBuilder {
        assert(self.ptr_count > 0);
        return self.elementView(i).getPointer(0);
    }
};
