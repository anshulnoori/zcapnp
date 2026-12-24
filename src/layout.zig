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
const Client = @import("rpc.zig").Client;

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
    /// A capability pointer where none may be: in a message without a cap
    /// table, or in canonical form.
    UnsupportedCapability,
    /// A capability pointer is malformed or names no entry of the cap table.
    InvalidCapability,
    /// The message's cap table is full.
    CapTableFull,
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

pub fn data_bits_per_element(es: ElementSize) u32 {
    return switch (es) {
        .void, .pointer, .inline_composite => 0,
        .bit => 1,
        .byte => 8,
        .two_bytes => 16,
        .four_bytes => 32,
        .eight_bytes => 64,
    };
}

pub fn pointers_per_element(es: ElementSize) u16 {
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

/// A capability: an index into the cap table of the message that holds it.
const CapabilityPointer = packed struct(u64) {
    kind: PointerKind = .other,
    /// Other kinds of `.other` pointer may be defined later; all must be zero.
    reserved: u30 = 0,
    index: u32,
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
    assert(@bitOffsetOf(CapabilityPointer, "index") == 32);
    assert(max_segment_words <= std.math.maxInt(i30));
    assert(max_list_elements <= std.math.maxInt(@FieldType(CompositeTag, "element_count")));
    for (std.enums.values(ElementSize)) |es| {
        assert(data_bits_per_element(es) <= word_bits);
        assert(data_bits_per_element(es) == 0 or pointers_per_element(es) == 0);
    }
}

/// The encoding of a pointer to a struct with no data and no pointers. Its
/// offset is -1 so that it is never all zeros, which would mean null.
const zero_sized_struct: u64 = @bitCast(StructPointer{
    .offset_words = -1,
    .data_words = 0,
    .ptr_count = 0,
});

inline fn kind_of(w: u64) PointerKind {
    return @as(StructPointer, @bitCast(w)).kind;
}

inline fn offset_of(w: u64) i30 {
    return @as(StructPointer, @bitCast(w)).offset_words;
}

/// `tag`, a struct or list pointer, with its offset replaced.
inline fn with_offset(tag: u64, offset_words: i30) u64 {
    assert(kind_of(tag) == .@"struct" or kind_of(tag) == .list);
    var p: StructPointer = @bitCast(tag);
    p.offset_words = offset_words;
    return @bitCast(p);
}

inline fn far_pointer(segment_id: u32, pad_offset_words: u32, double: bool) u64 {
    return @bitCast(FarPointer{
        .double = double,
        .pad_offset_words = @intCast(pad_offset_words),
        .segment_id = segment_id,
    });
}

inline fn word_at(seg: []const u8, index_words: u64) u64 {
    return std.mem.readInt(u64, seg[@intCast(index_words * word_bytes)..][0..word_bytes], .little);
}

inline fn set_word(seg: []u8, index_words: u64, v: u64) void {
    std.mem.writeInt(u64, seg[@intCast(index_words * word_bytes)..][0..word_bytes], v, .little);
}

/// The bytes of `size_words` words starting at word `start_words`.
inline fn word_slice(seg: anytype, start_words: u64, size_words: u64) @TypeOf(seg) {
    return seg[@intCast(start_words * word_bytes)..][0..@intCast(size_words * word_bytes)];
}

inline fn seg_words(seg: []const u8) u64 {
    return @divExact(seg.len, word_bytes);
}

inline fn words_for_bits(bits: u64) u64 {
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
        const data_bits = data_bits_per_element(es);
        const ptr_count = pointers_per_element(es);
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
    fn element_words(self: ListShape) u64 {
        return words_for_bits(@as(u64, self.len) * self.step_bits);
    }

    /// Whether elements of this shape can be read as elements of size `es`.
    fn readable_as(self: ListShape, es: ElementSize) bool {
        if (es == self.elem or es == .inline_composite) return self.elem != .bit or es == .bit;
        if (es == .bit or self.elem == .bit) return false;
        return self.data_bits >= data_bits_per_element(es) and
            self.ptr_count >= pointers_per_element(es);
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
    /// The capabilities that capability pointers index. Only RPC messages
    /// have one; without it, capability pointers fail to read.
    cap_table: ?*const CapTable = null,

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
    /// As in C++, which asks only for segment 1 and treats an empty segment
    /// as absent, an empty second segment does not count.
    pub fn is_canonical(self: *MessageReader, allocator: Allocator) Allocator.Error!bool {
        if (self.segments.len == 0) return false;
        if (self.segments.len > 1 and self.segments[1].len != 0) return false;
        const c = canonicalize(allocator, self.root()) catch |e| switch (e) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return false,
        };
        defer allocator.free(c);
        return std.mem.eql(u8, c, self.segments[0]);
    }

    /// Reads the root as struct type `T`, a generated struct.
    pub fn get_root(self: *MessageReader, comptime T: type) Error!T.Reader {
        return .{ ._r = try self.root().get_struct(null) };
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
fn target_index(seg: []const u8, at: u64, w: u64) Error!u64 {
    const t: i64 = @as(i64, @intCast(at)) + 1 + offset_of(w);
    if (t < 0 or t > seg_words(seg)) return error.PointerOutOfBounds;
    return @intCast(t);
}

/// A pointer in a message being read. The zero value is a null pointer, which
/// is also what a struct returns for pointer fields it does not have.
pub const PointerReader = struct {
    msg: ?*MessageReader = null,
    seg: []const u8 = &.{},
    word: u32 = 0,
    nesting: u32 = std.math.maxInt(u32),

    pub fn is_null(self: PointerReader) bool {
        return self.seg.len == 0 or word_at(self.seg, self.word) == 0;
    }

    /// `self`, or when it is null, the pointer encoded in `default`.
    fn or_default(self: PointerReader, default: ?[]const u8) PointerReader {
        if (!self.is_null()) return self;
        return .{ .seg = default orelse &.{} };
    }

    inline fn resolve(self: PointerReader) Error!?Target {
        if (self.seg.len == 0) return null;
        assert(self.word < seg_words(self.seg));
        const w = word_at(self.seg, self.word);
        if (w == 0) return null;
        switch (kind_of(w)) {
            .@"struct", .list => return .{
                .seg = self.seg,
                .tag = w,
                .start_words = try target_index(self.seg, self.word, w),
            },
            .far => {},
            .other => return error.UnexpectedPointerType,
        }
        const far: FarPointer = @bitCast(w);
        const msg = self.msg orelse return error.InvalidPointer;
        const pad_seg = try msg.segment(far.segment_id);
        const pad_words: u64 = if (far.double) 2 else 1;
        if (far.pad_offset_words + pad_words > seg_words(pad_seg)) return error.PointerOutOfBounds;
        const pad = word_at(pad_seg, far.pad_offset_words);
        if (!far.double) {
            if (kind_of(pad) != .@"struct" and kind_of(pad) != .list) return error.InvalidPointer;
            return .{
                .seg = pad_seg,
                .tag = pad,
                .start_words = try target_index(pad_seg, far.pad_offset_words, pad),
            };
        }
        const content: FarPointer = @bitCast(pad);
        if (content.kind != .far or content.double) return error.InvalidPointer;
        const tag = word_at(pad_seg, far.pad_offset_words + 1);
        if (kind_of(tag) != .@"struct" and kind_of(tag) != .list) return error.InvalidPointer;
        const content_seg = try msg.segment(content.segment_id);
        if (content.pad_offset_words > seg_words(content_seg)) return error.PointerOutOfBounds;
        return .{ .seg = content_seg, .tag = tag, .start_words = content.pad_offset_words };
    }

    fn charge(self: PointerReader, words: u64) Error!void {
        if (self.msg) |m| try m.charge(words);
    }

    /// Reads a struct. A null pointer reads as `default`, an encoded
    /// single-segment message, or as an empty struct when there is none.
    pub fn get_struct(self: PointerReader, default: ?[]const u8) Error!StructReader {
        const p = self.or_default(default);
        const t = (try p.resolve()) orelse return .{};
        if (p.nesting == 0) return error.NestingLimitExceeded;
        if (kind_of(t.tag) != .@"struct") return error.UnexpectedPointerType;
        const sp: StructPointer = @bitCast(t.tag);
        const size_words = @as(u64, sp.data_words) + sp.ptr_count;
        if (t.start_words + size_words > seg_words(t.seg)) return error.PointerOutOfBounds;
        try p.charge(size_words);
        return .{
            .msg = p.msg,
            .seg = t.seg,
            .data = word_slice(t.seg, t.start_words, sp.data_words),
            .ptr_word = @intCast(t.start_words + sp.data_words),
            .ptr_count = sp.ptr_count,
            .nesting = p.nesting - 1,
        };
    }

    /// Reads a list. With `expected` set, fails unless the elements can be
    /// read as that size; `.inline_composite` means a list of structs. A null
    /// pointer reads as `default` or as an empty list.
    pub fn get_list(
        self: PointerReader,
        expected: ?ElementSize,
        default: ?[]const u8,
    ) Error!ListReader {
        const p = self.or_default(default);
        const t = (try p.resolve()) orelse {
            // Empty, but of the expected size: a copy of it reads back as
            // that type, as C++'s `List<T>::Reader()` does.
            return .empty(expected orelse .void);
        };
        if (p.nesting == 0) return error.NestingLimitExceeded;
        if (kind_of(t.tag) != .list) return error.UnexpectedPointerType;
        const lp: ListPointer = @bitCast(t.tag);
        // As in C++, a struct element takes a level below its list.
        const structs = lp.element_size == .inline_composite or expected == .inline_composite;
        if (structs and p.nesting < 2) return error.NestingLimitExceeded;
        var start_words = t.start_words;
        var shape: ListShape = undefined;
        if (lp.element_size == .inline_composite) {
            const size_words: u64 = lp.count;
            if (t.start_words + 1 + size_words > seg_words(t.seg)) return error.PointerOutOfBounds;
            const tag = word_at(t.seg, t.start_words);
            if (kind_of(tag) != .@"struct") return error.InvalidPointer;
            shape = .composite(@bitCast(tag));
            if (shape.element_words() > size_words) return error.PointerOutOfBounds;
            try p.charge(size_words + 1);
            start_words += 1;
        } else {
            shape = .primitive(lp.element_size, lp.count);
            if (t.start_words + shape.element_words() > seg_words(t.seg)) {
                return error.PointerOutOfBounds;
            }
            try p.charge(shape.element_words());
        }
        // Elements with no content cost a word each, so a small message
        // cannot claim a huge list of empty elements.
        if (shape.step_bits == 0) try p.charge(shape.len);
        if (expected) |es| if (!shape.readable_as(es)) return error.IncompatibleListType;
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

    fn get_bytes(self: PointerReader) Error!?[]const u8 {
        const t = (try self.resolve()) orelse return null;
        // Blobs hold no pointers, so as in C++ they spend no nesting.
        if (kind_of(t.tag) != .list) return error.UnexpectedPointerType;
        const lp: ListPointer = @bitCast(t.tag);
        if (lp.element_size != .byte) return error.IncompatibleListType;
        const size_words = words_for_bits(@as(u64, lp.count) * 8);
        if (t.start_words + size_words > seg_words(t.seg)) return error.PointerOutOfBounds;
        try self.charge(size_words);
        return t.seg[@intCast(t.start_words * word_bytes)..][0..lp.count];
    }

    /// Reads text, without its NUL terminator.
    pub fn get_text(self: PointerReader, default: []const u8) Error![]const u8 {
        const b = (try self.get_bytes()) orelse return default;
        if (b.len == 0 or b[b.len - 1] != 0) return error.InvalidText;
        return b[0 .. b.len - 1];
    }

    pub fn get_data(self: PointerReader, default: []const u8) Error![]const u8 {
        return (try self.get_bytes()) orelse default;
    }

    /// Whether the pointer is a capability pointer.
    pub fn is_capability(self: PointerReader) bool {
        return !self.is_null() and kind_of(word_at(self.seg, self.word)) == .other;
    }

    /// Reads a capability. The client is the cap table's: it stays valid
    /// while the message does, and `dup` keeps it longer. A null pointer
    /// reads as the null client.
    pub fn get_capability(self: PointerReader) Error!Client {
        if (self.is_null()) return .{};
        const cp: CapabilityPointer = @bitCast(word_at(self.seg, self.word));
        if (cp.kind != .other) return error.UnexpectedPointerType;
        if (cp.reserved != 0) return error.InvalidCapability;
        const msg = self.msg orelse return error.UnsupportedCapability;
        const table = msg.cap_table orelse return error.UnsupportedCapability;
        return table.get(cp.index) orelse error.InvalidCapability;
    }
};

/// The capabilities a message refers to by index. Entries are owned
/// references: whoever frees the table releases them.
pub const CapTable = struct {
    clients: []Client,
    count: u32 = 0,
    /// The vat whose clients the table holds, when it belongs to one: a
    /// client of another vat would name an unrelated capability of it.
    vat: @FieldType(Client, "vat") = null,

    pub fn get(self: *const CapTable, index: u32) ?Client {
        assert(self.count <= self.clients.len);
        if (index >= self.count) return null;
        return self.clients[index];
    }

    /// Adds `client`, taking over its reference, and returns its index.
    pub fn add(self: *CapTable, client: Client) Error!u32 {
        assert(self.count <= self.clients.len);
        if (self.vat != null and !client.is_null() and client.vat != self.vat) {
            return error.InvalidCapability;
        }
        if (self.count == self.clients.len) return error.CapTableFull;
        self.clients[self.count] = client;
        self.count += 1;
        return self.count - 1;
    }

    pub fn items(self: *const CapTable) []Client {
        return self.clients[0..self.count];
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
    pub fn read_data(
        self: StructReader,
        comptime T: type,
        comptime byte_offset: u32,
        default: T,
    ) T {
        comptime assert(byte_offset % @sizeOf(T) == 0);
        return read_scalar(T, self.data, byte_offset, default);
    }

    pub fn read_bool(self: StructReader, comptime bit_offset: u32, default: bool) bool {
        return read_bit(self.data, bit_offset) != default;
    }

    pub fn get_pointer(self: StructReader, i: u16) PointerReader {
        if (i >= self.ptr_count) return .{};
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .word = self.ptr_word + i,
            .nesting = self.nesting,
        };
    }

    pub fn get_struct(self: StructReader, i: u16, default: ?[]const u8) Error!StructReader {
        return self.get_pointer(i).get_struct(default);
    }

    pub fn get_text(self: StructReader, i: u16, default: []const u8) Error![]const u8 {
        return self.get_pointer(i).get_text(default);
    }

    pub fn get_data(self: StructReader, i: u16, default: []const u8) Error![]const u8 {
        return self.get_pointer(i).get_data(default);
    }

    pub fn has_pointer(self: StructReader, i: u16) bool {
        return !self.get_pointer(i).is_null();
    }
};

/// Reads a scalar stored XOR its default. Bytes past the end of `data` read
/// as zero, so a field an older schema did not have reads as its default.
fn read_scalar(comptime T: type, data: []const u8, byte_offset: u64, default: T) T {
    comptime assert(@sizeOf(T) == @bitSizeOf(T) / 8);
    const U = @Int(.unsigned, @bitSizeOf(T));
    const raw: U = if (byte_offset + @sizeOf(T) <= data.len)
        std.mem.readInt(U, data[@intCast(byte_offset)..][0..@sizeOf(T)], .little)
    else
        0;
    return @bitCast(raw ^ @as(U, @bitCast(default)));
}

fn write_scalar(comptime T: type, data: []u8, byte_offset: u64, value: T, default: T) void {
    const U = @Int(.unsigned, @bitSizeOf(T));
    assert(byte_offset + @sizeOf(T) <= data.len);
    const raw = @as(U, @bitCast(value)) ^ @as(U, @bitCast(default));
    std.mem.writeInt(U, data[@intCast(byte_offset)..][0..@sizeOf(T)], raw, .little);
}

fn read_bit(data: []const u8, bit_offset: u64) bool {
    const byte = bit_offset / 8;
    if (byte >= data.len) return false;
    return (data[@intCast(byte)] >> @intCast(bit_offset % 8)) & 1 == 1;
}

fn write_bit(data: []u8, bit_offset: u64, value: bool) void {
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

    /// An empty list of `es` elements: a copy of it reads back as a list of
    /// that size, as C++'s `List<T>::Reader()` does.
    pub fn empty(es: ElementSize) ListReader {
        if (es == .inline_composite) return .{ .elem = .inline_composite };
        const s: ListShape = .primitive(es, 0);
        return .{
            .elem = es,
            .step_bits = s.step_bits,
            .data_bits = s.data_bits,
            .ptr_count = s.ptr_count,
        };
    }

    fn elem_bit(self: ListReader, i: u32) u64 {
        assert(i < self.len);
        return @as(u64, self.start) * word_bits + @as(u64, i) * self.step_bits;
    }

    /// Reads element `i` as a struct. Lists of primitives and pointers read
    /// as structs whose only field is the element.
    pub fn get_struct(self: ListReader, i: u32) StructReader {
        const byte = self.elem_bit(i) / 8;
        const data_bytes = self.data_bits / 8;
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data = self.seg[@intCast(byte)..][0..data_bytes],
            .ptr_word = @intCast((byte + data_bytes) / word_bytes),
            .ptr_count = self.ptr_count,
            .nesting = self.nesting -| 1,
        };
    }

    /// Element `i` for copying and sizing, which as in C++ spend no level
    /// on the element: only reading it as a struct does.
    fn element(self: ListReader, i: u32) StructReader {
        var s = self.get_struct(i);
        s.nesting = self.nesting;
        return s;
    }

    pub fn read_data(self: ListReader, comptime T: type, i: u32) T {
        if (self.data_bits < @bitSizeOf(T)) return 0;
        return read_scalar(T, self.seg, self.elem_bit(i) / 8, 0);
    }

    pub fn read_bool(self: ListReader, i: u32) bool {
        const bit = self.elem_bit(i);
        return self.data_bits != 0 and read_bit(self.seg, bit);
    }

    pub fn get_pointer(self: ListReader, i: u32) PointerReader {
        if (self.ptr_count == 0) return .{};
        const byte = self.elem_bit(i) / 8 + self.data_bits / 8;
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

/// The state of a message being built. All segments come from `allocator`,
/// except the first when `init_buffer` supplies it. Builders created from
/// it keep a pointer to it, so it must not move while they are in use:
/// `MessageBuilder` keeps it on the heap. The RPC vat keeps one in each
/// message slot, which never moves.
pub const BuilderArena = struct {
    allocator: Allocator,
    segments: std.ArrayList(Segment) = .empty,
    /// Size in words of the next segment allocated.
    next_size: u32 = 1024,
    /// Whether each new segment is twice the size of the last.
    grow: bool = true,
    first_buffer: ?[]align(word_bytes) u8 = null,
    /// Where capability pointers written into the message are recorded.
    cap_table: ?*CapTable = null,
    /// The allocator hands out a fixed buffer, so running out of it means
    /// the message is too large, not that memory is short.
    bounded: bool = false,
    /// The first entries of `segments`, so a message of few segments
    /// allocates no list. Taken once the first segment is added, when the
    /// arena no longer moves.
    first_segments: [4]Segment = undefined,

    const Segment = struct { bytes: []align(word_bytes) u8, used_words: u32, owned: bool };

    /// Growth stops at 512 MiB segments, as in the C++ implementation.
    const max_grown_words: u32 = 1 << 26;

    pub fn init(allocator: Allocator) BuilderArena {
        return .{ .allocator = allocator };
    }

    /// Uses the whole words of `buffer` as the first segment, so small
    /// messages allocate nothing. `buffer` must be at least one word.
    pub fn init_buffer(allocator: Allocator, buffer: []align(word_bytes) u8) BuilderArena {
        assert(buffer.len >= word_bytes);
        const words = buffer.len / word_bytes;
        return .{ .allocator = allocator, .first_buffer = buffer[0 .. words * word_bytes] };
    }

    pub fn deinit(self: *BuilderArena) void {
        for (self.segments.items) |s| if (s.owned) self.allocator.free(s.bytes);
        if (self.owns_list()) self.segments.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn segment_count(self: *const BuilderArena) usize {
        return self.segments.items.len;
    }

    /// The written part of segment `i`.
    pub fn segment(self: *const BuilderArena, i: usize) []const u8 {
        const s = self.segments.items[i];
        return word_slice(s.bytes, 0, s.used_words);
    }

    fn bytes(self: *BuilderArena, seg: u32) []u8 {
        return self.segments.items[seg].bytes;
    }

    fn new_segment(self: *BuilderArena, min_words: u32) Error!u32 {
        assert(min_words <= max_segment_words);
        if (self.segments.items.len == self.segments.capacity) try self.grow_list();
        const first = if (self.segments.items.len == 0) self.first_buffer else null;
        var seg: Segment = undefined;
        if (first != null and seg_words(first.?) >= min_words) {
            const size_words = @min(seg_words(first.?), max_segment_words);
            seg = .{ .bytes = word_slice(first.?, 0, size_words), .used_words = 0, .owned = false };
        } else {
            const size_words = @min(@max(min_words, self.next_size), max_segment_words);
            const size_bytes = @as(usize, size_words) * word_bytes;
            const b = self.allocator.alignedAlloc(u8, .@"8", size_bytes) catch {
                return self.out_of_room();
            };
            seg = .{ .bytes = b, .used_words = 0, .owned = true };
            if (self.grow) self.next_size = @min(self.next_size *| 2, max_grown_words);
        }
        assert(seg_words(seg.bytes) >= min_words);
        self.segments.appendAssumeCapacity(seg);
        return @intCast(self.segments.items.len - 1);
    }

    fn owns_list(self: *const BuilderArena) bool {
        return self.segments.items.ptr != @as([*]const Segment, &self.first_segments);
    }

    fn grow_list(self: *BuilderArena) Error!void {
        if (self.segments.capacity == 0) {
            self.segments = .initBuffer(&self.first_segments);
            return;
        }
        const n = self.segments.items.len;
        var list = std.ArrayList(Segment).initCapacity(self.allocator, n * 2) catch {
            return self.out_of_room();
        };
        list.appendSliceAssumeCapacity(self.segments.items);
        if (self.owns_list()) self.segments.deinit(self.allocator);
        self.segments = list;
    }

    fn out_of_room(self: *const BuilderArena) Error {
        return if (self.bounded) error.MessageTooLarge else error.OutOfMemory;
    }

    fn has_room(self: *BuilderArena, seg: u32, size_words: u64) bool {
        const s = self.segments.items[seg];
        return s.used_words + size_words <= seg_words(s.bytes);
    }

    fn bump(self: *BuilderArena, seg: u32, size_words: u32) Loc {
        assert(self.has_room(seg, size_words));
        const s = &self.segments.items[seg];
        const at = s.used_words;
        s.used_words += size_words;
        // Zeroes only what is handed out, as the C++ builder does with a
        // segment it allocates: a message slot's segment, the whole slot,
        // would otherwise be zeroed whole for every small message.
        @memset(word_slice(@as([]u8, s.bytes), at, size_words), 0);
        return .{ .seg = seg, .word = at };
    }

    /// Allocates zeroed words, in the last segment when they fit.
    fn allocate(self: *BuilderArena, size_words: u64) Error!Loc {
        if (size_words > max_segment_words) return error.MessageTooLarge;
        const n = self.segments.items.len;
        if (n > 0 and self.has_room(@intCast(n - 1), size_words)) {
            return self.bump(@intCast(n - 1), @intCast(size_words));
        }
        const seg = try self.new_segment(@intCast(size_words));
        return self.bump(seg, @intCast(size_words));
    }

    /// The struct a builder target describes.
    fn struct_at(self: *BuilderArena, t: BuilderTarget) StructBuilder {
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
    fn list_at(self: *BuilderArena, t: BuilderTarget) ListBuilder {
        const lp: ListPointer = @bitCast(t.tag);
        assert(lp.kind == .list);
        if (lp.element_size != .inline_composite) {
            return .init(self, t.seg, t.start, .primitive(lp.element_size, lp.count));
        }
        const shape: ListShape = .composite(@bitCast(word_at(self.bytes(t.seg), t.start)));
        assert(shape.element_words() <= lp.count);
        return .init(self, t.seg, t.start + 1, shape);
    }

    pub fn root_pointer(self: *BuilderArena) Error!PointerBuilder {
        if (self.segments.items.len == 0) _ = try self.allocate(1);
        return .{ .msg = self, .seg = 0, .word = 0 };
    }

    /// Starts the root as an empty struct of type `T`, a generated struct.
    pub fn init_root(self: *BuilderArena, comptime T: type) Error!T.Builder {
        return .{ ._b = try (try self.root_pointer()).init_struct(T.data_words, T.ptr_count) };
    }

    pub fn get_root(self: *BuilderArena, comptime T: type) Error!T.Builder {
        const p = try self.root_pointer();
        return .{ ._b = try p.get_struct(T.data_words, T.ptr_count, null) };
    }

    /// Sets the root to a deep copy of `value`.
    pub fn set_root(self: *BuilderArena, comptime T: type, value: T.Reader) Error!void {
        try (try self.root_pointer()).set_struct(value._r);
    }
};

/// A message being built. Its state is on the heap, as `Message` keeps its
/// reader there, so builders made from it stay valid however it moves.
pub const MessageBuilder = struct {
    arena: *BuilderArena,

    pub fn init(allocator: Allocator) Allocator.Error!MessageBuilder {
        const arena = try allocator.create(BuilderArena);
        arena.* = .init(allocator);
        return .{ .arena = arena };
    }

    /// Uses `buffer` as the first segment, so small messages allocate only
    /// the state. `buffer` must be at least one word and outlive the
    /// builder: moving the builder does not move it.
    pub fn init_buffer(
        allocator: Allocator,
        buffer: []align(word_bytes) u8,
    ) Allocator.Error!MessageBuilder {
        const arena = try allocator.create(BuilderArena);
        arena.* = .init_buffer(allocator, buffer);
        return .{ .arena = arena };
    }

    pub fn deinit(self: *MessageBuilder) void {
        const allocator = self.arena.allocator;
        self.arena.deinit();
        allocator.destroy(self.arena);
        self.* = undefined;
    }

    /// Where capability pointers written into the message are recorded.
    pub fn set_cap_table(self: *MessageBuilder, table: ?*CapTable) void {
        self.arena.cap_table = table;
    }

    pub fn segment_count(self: *const MessageBuilder) usize {
        return self.arena.segment_count();
    }

    /// The written part of segment `i`.
    pub fn segment(self: *const MessageBuilder, i: usize) []const u8 {
        return self.arena.segment(i);
    }

    pub fn root_pointer(self: *MessageBuilder) Error!PointerBuilder {
        return self.arena.root_pointer();
    }

    /// Starts the root as an empty struct of type `T`, a generated struct.
    pub fn init_root(self: *MessageBuilder, comptime T: type) Error!T.Builder {
        return self.arena.init_root(T);
    }

    pub fn get_root(self: *MessageBuilder, comptime T: type) Error!T.Builder {
        return self.arena.get_root(T);
    }

    /// Sets the root to a deep copy of `value`.
    pub fn set_root(self: *MessageBuilder, comptime T: type, value: T.Reader) Error!void {
        return self.arena.set_root(T, value);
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
fn object_words(t: BuilderTarget) u32 {
    switch (kind_of(t.tag)) {
        .@"struct" => {
            const sp: StructPointer = @bitCast(t.tag);
            return @as(u32, sp.data_words) + sp.ptr_count;
        },
        .list => {
            const lp: ListPointer = @bitCast(t.tag);
            if (lp.element_size == .inline_composite) return @as(u32, lp.count) + 1;
            return @intCast(ListShape.primitive(lp.element_size, lp.count).element_words());
        },
        .far, .other => unreachable,
    }
}

/// A pointer in a message being built.
pub const PointerBuilder = struct {
    msg: *BuilderArena,
    seg: u32,
    word: u32,

    fn bytes(self: PointerBuilder) []u8 {
        return self.msg.bytes(self.seg);
    }

    fn get(self: PointerBuilder) u64 {
        return word_at(self.bytes(), self.word);
    }

    fn set(self: PointerBuilder, v: u64) void {
        set_word(self.bytes(), self.word, v);
    }

    pub fn is_null(self: PointerBuilder) bool {
        return self.get() == 0;
    }

    /// Sets the pointer to null and zeroes what it pointed to, which stays
    /// in the message as unused space.
    pub fn clear(self: PointerBuilder) void {
        self.zero_target();
        self.set(0);
    }

    /// Zeroes the object the pointer points to, its landing pads, and
    /// everything it points to in turn, so replaced data never reaches the
    /// output. It recurses once per level of nesting: data copied from a
    /// reader is bounded by the reader's nesting limit, and data built by
    /// hand is as deep as its builder made it.
    inline fn zero_target(self: PointerBuilder) void {
        const w = self.get();
        if (w == 0 or kind_of(w) == .other) return;
        self.zero_object(w);
    }

    /// `zero_target` for a pointer `w` to a struct, a list, or a landing pad.
    fn zero_object(self: PointerBuilder, w: u64) void {
        const t = self.resolve().?;
        self.zero_pads(w);
        switch (kind_of(t.tag)) {
            .@"struct" => self.msg.struct_at(t).view().zero_pointers(),
            .list => {
                const l = self.msg.list_at(t);
                if (l.ptr_count > 0) for (0..l.len) |i| l.element_view(@intCast(i)).zero_pointers();
            },
            .far, .other => unreachable,
        }
        @memset(word_slice(self.msg.bytes(t.seg), t.start, object_words(t)), 0);
    }

    /// Zeroes the landing pads of `w`, the pointer's word, if it is far.
    fn zero_pads(self: PointerBuilder, w: u64) void {
        if (kind_of(w) != .far) return;
        const far: FarPointer = @bitCast(w);
        const pad_words: u32 = if (far.double) 2 else 1;
        @memset(word_slice(self.msg.bytes(far.segment_id), far.pad_offset_words, pad_words), 0);
    }

    /// Nulls the pointer and zeroes its landing pads, but not its object,
    /// as C++'s `zeroPointerAndFars`.
    fn detach(self: PointerBuilder) void {
        self.zero_pads(self.get());
        self.set(0);
    }

    fn write_near(self: PointerBuilder, target_word: u32, tag: u64) void {
        const offset_words = @as(i64, target_word) - self.word - 1;
        self.set(with_offset(tag, @intCast(offset_words)));
    }

    /// Allocates `size_words` for an object described by `tag` and points at
    /// them. When the pointer's segment is full, the object goes elsewhere
    /// behind a landing pad.
    fn alloc(self: PointerBuilder, size_words: u64, tag: u64) Error!Loc {
        self.zero_target();
        const m = self.msg;
        if (size_words <= max_segment_words and m.has_room(self.seg, size_words)) {
            const loc = m.bump(self.seg, @intCast(size_words));
            self.write_near(loc.word, tag);
            return loc;
        }
        const pad = try m.allocate(size_words + 1);
        set_word(m.bytes(pad.seg), pad.word, with_offset(tag, 0));
        self.set(far_pointer(pad.seg, pad.word, false));
        return .{ .seg = pad.seg, .word = pad.word + 1 };
    }

    /// What the pointer points to. Builders wrote every pointer themselves,
    /// so this trusts them. Capability pointers resolve to null.
    fn resolve(self: PointerBuilder) ?BuilderTarget {
        const w = self.get();
        if (w == 0) return null;
        switch (kind_of(w)) {
            .@"struct", .list => return .{
                .seg = self.seg,
                .tag = w,
                .start = @intCast(@as(i64, self.word) + 1 + offset_of(w)),
            },
            .far => {},
            .other => return null,
        }
        const far: FarPointer = @bitCast(w);
        const b = self.msg.bytes(far.segment_id);
        const pad = word_at(b, far.pad_offset_words);
        if (!far.double) return .{
            .seg = far.segment_id,
            .tag = pad,
            .start = @intCast(@as(i64, far.pad_offset_words) + 1 + offset_of(pad)),
        };
        const content: FarPointer = @bitCast(pad);
        assert(content.kind == .far and !content.double);
        return .{
            .seg = content.segment_id,
            .tag = word_at(b, far.pad_offset_words + 1),
            .start = content.pad_offset_words,
        };
    }

    pub fn init_struct(self: PointerBuilder, data_words: u16, ptr_count: u16) Error!StructBuilder {
        if (data_words == 0 and ptr_count == 0) {
            self.zero_target();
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
    /// A capability pointer is no object, as C++ checks.
    fn resolve_or_copy(self: PointerBuilder, default: ?[]const u8) Error!?BuilderTarget {
        if (self.resolve()) |t| return t;
        // `resolve` finds no object for a null or a capability pointer.
        if (self.get() != 0) return error.UnexpectedPointerType;
        const d = default orelse return null;
        try self.copy_from(.{ .seg = d });
        return self.resolve();
    }

    /// Returns the struct the pointer points to, creating it when the pointer
    /// is null. A struct written by an older schema is smaller; it is moved
    /// to a new struct of the current size first.
    pub fn get_struct(
        self: PointerBuilder,
        data_words: u16,
        ptr_count: u16,
        default: ?[]const u8,
    ) Error!StructBuilder {
        const t = (try self.resolve_or_copy(default)) orelse {
            return self.init_struct(data_words, ptr_count);
        };
        if (kind_of(t.tag) != .@"struct") return error.UnexpectedPointerType;
        const old = self.msg.struct_at(t);
        if (old.data_words >= data_words and old.ptr_count >= ptr_count) return old;
        return self.upgrade_struct(t, old, data_words, ptr_count);
    }

    /// Moves `old`, the smaller struct at `t`, to a new one of at least
    /// the given size.
    fn upgrade_struct(
        self: PointerBuilder,
        t: BuilderTarget,
        old: StructBuilder,
        data_words: u16,
        ptr_count: u16,
    ) Error!StructBuilder {
        @branchHint(.cold);
        self.detach(); // So init_struct does not zero the old struct yet.
        const new = try self.init_struct(
            @max(data_words, old.data_words),
            @max(ptr_count, old.ptr_count),
        );
        try upgrade_element(new, old.view());
        @memset(word_slice(self.msg.bytes(t.seg), t.start, object_words(t)), 0);
        return new;
    }

    /// Sets the pointer to a deep copy of `src`.
    pub fn set_struct(self: PointerBuilder, src: StructReader) Error!void {
        return self.copy_struct(src, false);
    }

    /// Copies a struct. A canonical copy drops trailing zero data words and
    /// trailing null pointers.
    fn copy_struct(self: PointerBuilder, src: StructReader, canonical: bool) Error!void {
        const size: Size = if (canonical) canonical_size(src) else .{
            .data_bytes = @intCast(src.data.len),
            .ptr_count = src.ptr_count,
        };
        const data_words = std.math.divCeil(u32, size.data_bytes, word_bytes) catch unreachable;
        const sb = try self.init_struct(@intCast(data_words), size.ptr_count);
        try copy_element(sb, src, size, canonical);
    }

    pub fn init_list(self: PointerBuilder, es: ElementSize, n: u32) Error!ListBuilder {
        assert(es != .inline_composite);
        if (n > max_list_elements) return error.MessageTooLarge;
        const shape: ListShape = .primitive(es, n);
        const tag: ListPointer = .{ .offset_words = 0, .element_size = es, .count = @intCast(n) };
        const loc = try self.alloc(shape.element_words(), @bitCast(tag));
        return .init(self.msg, loc.seg, loc.word, shape);
    }

    pub fn init_struct_list(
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
        const size_words = shape.element_words();
        if (size_words > max_segment_words - 1) return error.MessageTooLarge;
        const tag: ListPointer = .{
            .offset_words = 0,
            .element_size = .inline_composite,
            .count = @intCast(size_words),
        };
        const loc = try self.alloc(size_words + 1, @bitCast(tag));
        set_word(self.msg.bytes(loc.seg), loc.word, @bitCast(element_tag));
        return .init(self.msg, loc.seg, loc.word + 1, shape);
    }

    /// Returns the list the pointer points to. A null pointer gives a copy
    /// of `default`, or an empty list. For lists of structs, pass the
    /// struct's size; elements written by an older schema are moved to a new
    /// list of the current size first.
    pub fn get_list(
        self: PointerBuilder,
        es: ElementSize,
        data_words: u16,
        ptr_count: u16,
        default: ?[]const u8,
    ) Error!ListBuilder {
        const t = (try self.resolve_or_copy(default)) orelse {
            return .init(self.msg, self.seg, 0, .{
                .elem = es,
                .len = 0,
                .step_bits = 0,
                .data_bits = 0,
                .ptr_count = 0,
            });
        };
        if (kind_of(t.tag) != .list) return error.UnexpectedPointerType;
        const old = self.msg.list_at(t);
        const old_shape = old.shape();
        if (es != .inline_composite) {
            if (!old_shape.readable_as(es)) return error.IncompatibleListType;
            return old;
        }
        if (old.elem == .bit) return error.IncompatibleListType;
        if (old.elem == .inline_composite and old.data_bits >= @as(u32, data_words) * word_bits and
            old.ptr_count >= ptr_count) return old;
        // Move each element into a list of structs of the current size.
        const old_data_words: u16 = @intCast(words_for_bits(old.data_bits));
        self.detach(); // So init_struct_list does not zero the old list yet.
        const new = try self.init_struct_list(
            old.len,
            @max(data_words, old_data_words),
            @max(ptr_count, old.ptr_count),
        );
        for (0..old.len) |i| {
            const e: u32 = @intCast(i);
            try upgrade_element(new.get_struct(e), old.element_view(e));
        }
        @memset(word_slice(self.msg.bytes(t.seg), t.start, object_words(t)), 0);
        return new;
    }

    pub fn set_text(self: PointerBuilder, text: []const u8) Error!void {
        if (text.len >= max_list_elements) return error.MessageTooLarge;
        const lb = try self.init_list(.byte, @intCast(text.len + 1));
        @memcpy(lb.bytes()[0..text.len], text);
    }

    pub fn init_data(self: PointerBuilder, n: u32) Error![]u8 {
        const lb = try self.init_list(.byte, n);
        return lb.bytes()[0..n];
    }

    pub fn set_data(self: PointerBuilder, data: []const u8) Error!void {
        if (data.len > max_list_elements) return error.MessageTooLarge;
        @memcpy(try self.init_data(@intCast(data.len)), data);
    }

    fn get_bytes(self: PointerBuilder) Error!?[]u8 {
        const t = self.resolve() orelse {
            if (self.get() != 0) return error.UnexpectedPointerType;
            return null;
        };
        if (kind_of(t.tag) != .list) return error.UnexpectedPointerType;
        const lp: ListPointer = @bitCast(t.tag);
        if (lp.element_size != .byte) return error.IncompatibleListType;
        return self.msg.bytes(t.seg)[@as(usize, t.start) * word_bytes ..][0..lp.count];
    }

    /// Returns the text, first copying a non-empty `default` into the
    /// message when the pointer is null, as the C++ implementation does.
    pub fn get_text(self: PointerBuilder, default: []const u8) Error![]const u8 {
        if (default.len > 0 and self.get() == 0) try self.set_text(default);
        const b = (try self.get_bytes()) orelse return default;
        if (b.len == 0 or b[b.len - 1] != 0) return error.InvalidText;
        return b[0 .. b.len - 1];
    }

    /// Returns the data, first copying a non-empty `default` into the
    /// message when the pointer is null.
    pub fn get_data(self: PointerBuilder, default: []const u8) Error![]const u8 {
        if (default.len > 0 and self.get() == 0) try self.set_data(default);
        return (try self.get_bytes()) orelse default;
    }

    /// Sets the pointer to a deep copy of what `src` points to. `src` may be
    /// untrusted: the copy reads it with all of its reader's checks.
    pub fn copy_from(self: PointerBuilder, src: PointerReader) Error!void {
        return self.copy(src, false);
    }

    /// Copies what `src` points to. It recurses once per level of nesting,
    /// which the reader's nesting limit bounds.
    fn copy(self: PointerBuilder, src: PointerReader, canonical: bool) Error!void {
        if (src.is_capability()) {
            if (canonical) return error.UnsupportedCapability;
            return self.set_capability(try src.get_capability());
        }
        const t = (try src.resolve()) orelse return self.clear();
        return switch (kind_of(t.tag)) {
            .@"struct" => self.copy_struct(try src.get_struct(null), canonical),
            .list => self.copy_list(try src.get_list(null, null), canonical),
            .far, .other => unreachable,
        };
    }

    /// Sets the pointer to a deep copy of a list, keeping its wire encoding.
    pub fn set_list(self: PointerBuilder, src: ListReader) Error!void {
        return self.copy_list(src, false);
    }

    /// Copies a list. Padding bits after the last element are not copied. A
    /// canonical copy of a struct list sizes every element to the largest
    /// canonical element.
    fn copy_list(self: PointerBuilder, src: ListReader, canonical: bool) Error!void {
        switch (src.elem) {
            .inline_composite => {
                var size: Size = .{ .data_bytes = src.data_bits / 8, .ptr_count = src.ptr_count };
                if (canonical) {
                    size = .{ .data_bytes = 0, .ptr_count = 0 };
                    for (0..src.len) |i| {
                        const c = canonical_size(src.get_struct(@intCast(i)));
                        size.data_bytes = @max(size.data_bytes, c.data_bytes);
                        size.ptr_count = @max(size.ptr_count, c.ptr_count);
                    }
                }
                const data_words = @divExact(size.data_bytes, word_bytes);
                const lb = try self.init_struct_list(src.len, @intCast(data_words), size.ptr_count);
                // Empty structs have nothing to copy, however many.
                if (data_words == 0 and size.ptr_count == 0) return;
                for (0..src.len) |i| {
                    const e: u32 = @intCast(i);
                    try copy_element(lb.get_struct(e), src.element(e), size, canonical);
                }
            },
            .pointer => {
                const lb = try self.init_list(.pointer, src.len);
                for (0..src.len) |i| {
                    const e: u32 = @intCast(i);
                    try lb.get_pointer(e).copy(src.get_pointer(e), canonical);
                }
            },
            else => {
                const lb = try self.init_list(src.elem, src.len);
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

    /// Sets the pointer to `client`, which the message's cap table keeps a
    /// reference to. The null client writes a null pointer.
    pub fn set_capability(self: PointerBuilder, client: Client) Error!void {
        if (client.is_null()) return self.clear();
        const table = self.msg.cap_table orelse return error.UnsupportedCapability;
        // The reference is taken once the table holds the client: a full
        // table must not leak one.
        const index = try table.add(client);
        _ = client.dup();
        self.zero_target();
        self.set(@bitCast(CapabilityPointer{ .index = index }));
        assert(kind_of(self.get()) == .other);
    }

    /// The client a capability pointer written into this message refers to.
    pub fn get_capability(self: PointerBuilder) Error!Client {
        const w = self.get();
        if (w == 0) return .{};
        const cp: CapabilityPointer = @bitCast(w);
        if (cp.kind != .other) return error.UnexpectedPointerType;
        assert(cp.reserved == 0);
        const table = self.msg.cap_table orelse return error.UnsupportedCapability;
        return table.get(cp.index) orelse error.InvalidCapability;
    }

    /// Points `self` at what `src` points to, then nulls `src`. Both are in
    /// the same message.
    fn transfer_from(self: PointerBuilder, src: PointerBuilder) Error!void {
        assert(self.msg == src.msg);
        const w = src.get();
        src.set(0);
        if (w == 0 or kind_of(w) == .far or kind_of(w) == .other) return self.set(w);
        const sp: StructPointer = @bitCast(w);
        if (sp.kind == .@"struct" and sp.data_words == 0 and sp.ptr_count == 0) {
            return self.set(zero_sized_struct);
        }
        const target: u32 = @intCast(@as(i64, src.word) + 1 + offset_of(w));
        if (self.seg == src.seg) return self.write_near(target, w);
        const m = self.msg;
        if (m.has_room(src.seg, 1)) {
            const pad = m.bump(src.seg, 1);
            (PointerBuilder{ .msg = m, .seg = pad.seg, .word = pad.word }).write_near(target, w);
            return self.set(far_pointer(pad.seg, pad.word, false));
        }
        const pad = try m.allocate(2);
        const b = m.bytes(pad.seg);
        set_word(b, pad.word, far_pointer(src.seg, target, false));
        set_word(b, pad.word + 1, with_offset(w, 0));
        self.set(far_pointer(pad.seg, pad.word, true));
    }
};

const Size = struct { data_bytes: u32, ptr_count: u16 };

/// The size of a struct without trailing zero data words and null pointers.
fn canonical_size(s: StructReader) Size {
    var data_bytes: u32 = @intCast(s.data.len / word_bytes * word_bytes);
    while (data_bytes > 0 and
        std.mem.allEqual(u8, s.data[data_bytes - word_bytes .. data_bytes], 0))
    {
        data_bytes -= word_bytes;
    }
    var ptr_count = s.ptr_count;
    while (ptr_count > 0 and s.get_pointer(ptr_count - 1).is_null()) ptr_count -= 1;
    assert(data_bytes % word_bytes == 0);
    return .{ .data_bytes = data_bytes, .ptr_count = ptr_count };
}

/// Copies the first `size` of struct `src` into `dst`.
fn copy_element(dst: StructBuilder, src: StructReader, size: Size, canonical: bool) Error!void {
    const n = @min(size.data_bytes, src.data.len);
    @memcpy(dst.data()[0..n], src.data[0..n]);
    for (0..@min(size.ptr_count, src.ptr_count)) |i| {
        const p: u16 = @intCast(i);
        try dst.get_pointer(p).copy(src.get_pointer(p), canonical);
    }
}

/// The words `p` and everything it points to take, not counting `p`. It
/// recurses once per level of nesting, which the reader's nesting limit
/// bounds.
pub fn total_size(p: PointerReader) Error!u64 {
    if (p.is_null()) return 0;
    // A near pointer tells its kind itself: only a far one needs resolving
    // here, as `get_struct` and `get_list` resolve it again.
    const kind = switch (kind_of(word_at(p.seg, p.word))) {
        .other => return 0,
        .far => kind_of((try p.resolve()).?.tag),
        else => |k| k,
    };
    if (kind == .@"struct") {
        const s = try p.get_struct(null);
        var n: u64 = s.data.len / word_bytes + s.ptr_count;
        for (0..s.ptr_count) |i| n += try total_size(s.get_pointer(@intCast(i)));
        return n;
    }
    const l = try p.get_list(null, null);
    var n: u64 = words_for_bits(@as(u64, l.len) * l.step_bits);
    if (l.elem == .inline_composite) n += 1;
    if (l.ptr_count > 0) for (0..l.len) |i| {
        const e = l.element(@intCast(i));
        for (0..e.ptr_count) |j| n += try total_size(e.get_pointer(@intCast(j)));
    };
    return n;
}

/// Encodes what `src` points to in canonical form: one segment, objects in
/// preorder, trailing zero data words and null pointers dropped. Equal
/// values always have equal canonical forms, so they can be hashed or
/// signed. Returns the segment, root pointer included; free it with
/// `allocator`.
pub fn canonicalize(allocator: Allocator, src: PointerReader) Error![]align(8) u8 {
    // As C++ `totalSize` does, give back what sizing read, lists of empty
    // structs included: the copy reads it again.
    const remaining = if (src.msg) |m| m.traversal_remaining_words else 0;
    const size = try total_size(src);
    if (src.msg) |m| m.traversal_remaining_words = remaining;
    const size_words = size + 1;
    if (size_words > max_segment_words) return error.MessageTooLarge;
    // Built in place: canonical objects never exceed their source, so one
    // segment of the source's total size holds them all.
    const out = try allocator.alignedAlloc(u8, .@"8", @intCast(size_words * word_bytes));
    errdefer allocator.free(out);
    var mb = BuilderArena.init_buffer(allocator, out);
    defer mb.deinit();
    try (try mb.root_pointer()).copy(src, true);
    assert(mb.segment_count() == 1);
    assert(mb.segment(0).ptr == out.ptr);
    return allocator.realloc(out, mb.segment(0).len);
}

/// Copies an element's data and moves its pointers into a larger element.
fn upgrade_element(new: StructBuilder, old: ElementView) Error!void {
    assert(new.data_words * word_bytes >= old.data_bytes);
    assert(new.ptr_count >= old.ptr_count);
    const old_data = old.msg.bytes(old.seg)[old.data_byte..][0..old.data_bytes];
    @memcpy(new.data()[0..old.data_bytes], old_data);
    for (0..old.ptr_count) |i| {
        const p: u16 = @intCast(i);
        try new.get_pointer(p).transfer_from(old.get_pointer(p));
    }
}

/// An element of a list being built, or a struct, located to the byte so
/// that it also describes elements of lists of primitives.
const ElementView = struct {
    msg: *BuilderArena,
    seg: u32,
    data_byte: usize,
    data_bytes: u32,
    ptr_word: u32,
    ptr_count: u16,

    fn get_pointer(self: ElementView, i: u16) PointerBuilder {
        assert(i < self.ptr_count);
        return .{ .msg = self.msg, .seg = self.seg, .word = self.ptr_word + i };
    }

    fn zero_pointers(self: ElementView) void {
        for (0..self.ptr_count) |i| self.get_pointer(@intCast(i)).zero_target();
    }
};

/// A struct in a message being built.
pub const StructBuilder = struct {
    msg: *BuilderArena,
    seg: u32,
    data_word: u32,
    data_words: u16,
    ptr_count: u16,

    pub fn data(self: StructBuilder) []u8 {
        return word_slice(self.msg.bytes(self.seg), self.data_word, self.data_words);
    }

    pub fn read_data(
        self: StructBuilder,
        comptime T: type,
        comptime byte_offset: u32,
        default: T,
    ) T {
        comptime assert(byte_offset % @sizeOf(T) == 0);
        return read_scalar(T, self.data(), byte_offset, default);
    }

    /// Writes a scalar field. Writes past the data section are dropped; a
    /// builder only has a smaller section than its schema's when it is a
    /// zero-sized struct.
    pub fn write_data(
        self: StructBuilder,
        comptime T: type,
        comptime byte_offset: u32,
        value: T,
        default: T,
    ) void {
        comptime assert(byte_offset % @sizeOf(T) == 0);
        const d = self.data();
        if (byte_offset + @sizeOf(T) > d.len) return;
        write_scalar(T, d, byte_offset, value, default);
    }

    pub fn read_bool(self: StructBuilder, comptime bit_offset: u32, default: bool) bool {
        return read_bit(self.data(), bit_offset) != default;
    }

    pub fn write_bool(
        self: StructBuilder,
        comptime bit_offset: u32,
        value: bool,
        default: bool,
    ) void {
        const d = self.data();
        if (bit_offset / 8 >= d.len) return;
        write_bit(d, bit_offset, value != default);
    }

    /// Overwrites the struct with a deep copy of `src`, as `set_struct`
    /// does for a pointer, but in place: for an element of a struct list,
    /// whose size the list fixes. Fields past this struct's sections are
    /// dropped, and fields `src` lacks read as their defaults. What the
    /// struct pointed to before is zeroed, so it never reaches the output.
    pub fn copy_from(self: StructBuilder, src: StructReader) Error!void {
        const d = self.data();
        const n = @min(d.len, src.data.len);
        @memcpy(d[0..n], src.data[0..n]);
        @memset(d[n..], 0);
        for (0..self.ptr_count) |i| {
            const p: u16 = @intCast(i);
            if (p < src.ptr_count) try self.get_pointer(p).copy(src.get_pointer(p), false) else self.get_pointer(p).clear();
        }
    }

    pub fn get_pointer(self: StructBuilder, i: u16) PointerBuilder {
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
    msg: *BuilderArena,
    seg: u32,
    /// Word index of the first element.
    start: u32,
    len: u32,
    step_bits: u32,
    data_bits: u32,
    ptr_count: u16,
    elem: ElementSize,

    fn init(msg: *BuilderArena, seg: u32, start: u32, layout: ListShape) ListBuilder {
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
    fn elem_bit(self: ListBuilder, i: u32) u64 {
        assert(i < self.len);
        return @as(u64, i) * self.step_bits;
    }

    pub fn get_struct(self: ListBuilder, i: u32) StructBuilder {
        assert(self.elem == .inline_composite);
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data_word = self.start + @as(u32, @intCast(self.elem_bit(i) / word_bits)),
            .data_words = @intCast(self.data_bits / word_bits),
            .ptr_count = self.ptr_count,
        };
    }

    fn element_view(self: ListBuilder, i: u32) ElementView {
        const elem_byte: usize = @intCast(self.elem_bit(i) / 8);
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

    pub fn read_data(self: ListBuilder, comptime T: type, i: u32) T {
        if (self.data_bits < @bitSizeOf(T)) return 0;
        return read_scalar(T, self.bytes(), self.elem_bit(i) / 8, 0);
    }

    pub fn write_data(self: ListBuilder, comptime T: type, i: u32, value: T) void {
        if (self.data_bits < @bitSizeOf(T)) return;
        write_scalar(T, self.bytes(), self.elem_bit(i) / 8, value, 0);
    }

    pub fn read_bool(self: ListBuilder, i: u32) bool {
        const bit = self.elem_bit(i);
        return self.data_bits != 0 and read_bit(self.bytes(), bit);
    }

    pub fn write_bool(self: ListBuilder, i: u32, value: bool) void {
        const bit = self.elem_bit(i);
        if (self.data_bits != 0) write_bit(self.bytes(), bit, value);
    }

    pub fn get_pointer(self: ListBuilder, i: u32) PointerBuilder {
        assert(self.ptr_count > 0);
        return self.element_view(i).get_pointer(0);
    }
};
