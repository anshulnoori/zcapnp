//! Wire-level readers and builders: pointers, structs, and lists.
//!
//! Readers never trust their input. Every pointer is bounds-checked against
//! its segment, every followed pointer is charged against the message's
//! traversal limit, and every struct or list pointer followed uses one level
//! of the nesting limit. Builders write into segments they allocated
//! themselves, so they trust their own pointers.

const std = @import("std");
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

pub fn pointersPerElement(es: ElementSize) u32 {
    return if (es == .pointer) 1 else 0;
}

/// Largest segment, in words. Near pointers carry a signed 30-bit offset and
/// far pointers a 29-bit one, so no segment may be larger.
pub const max_segment_words: u32 = (1 << 29) - 1;
/// Largest element count of a list.
pub const max_list_elements: u32 = (1 << 29) - 1;

inline fn wordAt(seg: []const u8, i: usize) u64 {
    return std.mem.readInt(u64, seg[i * 8 ..][0..8], .little);
}

inline fn setWord(seg: []u8, i: usize, v: u64) void {
    std.mem.writeInt(u64, seg[i * 8 ..][0..8], v, .little);
}

inline fn segWords(seg: []const u8) u64 {
    return seg.len / 8;
}

inline fn pointerOffset(w: u64) i64 {
    const lo: u32 = @truncate(w);
    return @as(i32, @bitCast(lo)) >> 2;
}

inline fn kindOf(w: u64) u2 {
    return @truncate(w);
}

inline fn structDataWords(tag: u64) u16 {
    return @truncate(tag >> 32);
}

inline fn structPtrCount(tag: u64) u16 {
    return @truncate(tag >> 48);
}

/// The encoding of a pointer to a struct with no data and no pointers. Its
/// offset is -1 so that it is never all zeros, which would mean null.
const zero_sized_struct: u64 = 0xffff_fffc;

// ---------------------------------------------------------------------------
// Reading

pub const ReaderOptions = struct {
    /// Words the reader may visit before it fails. Each read of an object
    /// counts again, which stops messages that point many times at one large
    /// object. The default, 64 MiB, matches the C++ implementation.
    traversal_limit_words: u64 = 8 * 1024 * 1024,
    /// How deeply struct and list pointers may nest.
    nesting_limit: u32 = 64,
};

/// A message to read, over segments the caller owns. Readers created from it
/// keep a pointer to it, so it must not move while they are in use.
pub const MessageReader = struct {
    segments: []const []const u8,
    traversal_remaining: u64,
    nesting_limit: u32,

    pub fn init(segments: []const []const u8, options: ReaderOptions) Error!MessageReader {
        for (segments) |s| if (s.len % 8 != 0) return error.InvalidSegment;
        return .{
            .segments = segments,
            .traversal_remaining = options.traversal_limit_words,
            .nesting_limit = options.nesting_limit,
        };
    }

    /// The root pointer. A message with no root word reads as an empty root.
    pub fn root(self: *MessageReader) PointerReader {
        if (self.segments.len == 0 or self.segments[0].len < 8) return .{};
        return .{ .msg = self, .seg = self.segments[0], .word = 0, .nesting = self.nesting_limit };
    }

    /// Whether the message is in canonical form: one segment holding exactly
    /// what `canonicalize` makes of its root. Malformed messages are not.
    pub fn isCanonical(self: *MessageReader, allocator: Allocator) Allocator.Error!bool {
        if (self.segments.len != 1) return false;
        const c = canonicalize(allocator, self.root()) catch |e| return if (e == error.OutOfMemory) error.OutOfMemory else false;
        defer allocator.free(c);
        return std.mem.eql(u8, c, self.segments[0]);
    }

    /// Reads the root as struct type `T`, a generated struct.
    pub fn getRoot(self: *MessageReader, comptime T: type) Error!T.Reader {
        return .{ ._r = try self.root().getStruct(null) };
    }

    fn segment(self: *MessageReader, id: u64) Error![]const u8 {
        if (id >= self.segments.len) return error.InvalidPointer;
        return self.segments[@intCast(id)];
    }

    fn charge(self: *MessageReader, words: u64) Error!void {
        if (words > self.traversal_remaining) return error.TraversalLimitExceeded;
        self.traversal_remaining -= words;
    }
};

const Target = struct {
    seg: []const u8,
    /// The pointer word that describes the object, with its offset ignored.
    tag: u64,
    /// Word index of the object's content in `seg`.
    start: u64,
};

fn targetIndex(seg: []const u8, at: u64, w: u64) Error!u64 {
    const t: i64 = @as(i64, @intCast(at)) + 1 + pointerOffset(w);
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

    fn resolve(self: PointerReader) Error!?Target {
        if (self.seg.len == 0) return null;
        const w = wordAt(self.seg, self.word);
        if (w == 0) return null;
        switch (kindOf(w)) {
            0, 1 => return .{ .seg = self.seg, .tag = w, .start = try targetIndex(self.seg, self.word, w) },
            2 => {
                const msg = self.msg orelse return error.InvalidPointer;
                const pad_seg = try msg.segment(w >> 32);
                const pad_off: u64 = (w >> 3) & 0x1fff_ffff;
                if (w & 4 == 0) {
                    if (pad_off + 1 > segWords(pad_seg)) return error.PointerOutOfBounds;
                    const pad = wordAt(pad_seg, pad_off);
                    if (kindOf(pad) > 1) return error.InvalidPointer;
                    return .{ .seg = pad_seg, .tag = pad, .start = try targetIndex(pad_seg, pad_off, pad) };
                }
                if (pad_off + 2 > segWords(pad_seg)) return error.PointerOutOfBounds;
                const far = wordAt(pad_seg, pad_off);
                const tag = wordAt(pad_seg, pad_off + 1);
                if (kindOf(far) != 2 or far & 4 != 0) return error.InvalidPointer;
                if (kindOf(tag) > 1) return error.InvalidPointer;
                const content_seg = try msg.segment(far >> 32);
                const start = (far >> 3) & 0x1fff_ffff;
                if (start > segWords(content_seg)) return error.PointerOutOfBounds;
                return .{ .seg = content_seg, .tag = tag, .start = start };
            },
            3 => return error.UnsupportedCapability,
        }
    }

    fn charge(self: PointerReader, words: u64) Error!void {
        if (self.msg) |m| try m.charge(words);
    }

    /// Reads a struct. A null pointer reads as `default`, an encoded
    /// single-segment message, or as an empty struct when there is none.
    pub fn getStruct(self: PointerReader, default: ?[]const u8) Error!StructReader {
        const t = (try self.resolve()) orelse {
            if (default) |d| return (PointerReader{ .seg = d }).getStruct(null);
            return .{};
        };
        if (self.nesting == 0) return error.NestingLimitExceeded;
        if (kindOf(t.tag) != 0) return error.UnexpectedPointerType;
        const dw = structDataWords(t.tag);
        const pc = structPtrCount(t.tag);
        if (t.start + dw + pc > segWords(t.seg)) return error.PointerOutOfBounds;
        try self.charge(@as(u64, dw) + pc);
        const start: usize = @intCast(t.start);
        return .{
            .msg = self.msg,
            .seg = t.seg,
            .data = t.seg[start * 8 ..][0 .. @as(usize, dw) * 8],
            .ptr_word = @intCast(start + dw),
            .ptr_count = pc,
            .nesting = self.nesting - 1,
        };
    }

    /// Reads a list. With `expected` set, fails unless the elements can be
    /// read as that size; `.inline_composite` means a list of structs. A null
    /// pointer reads as `default` or as an empty list.
    pub fn getList(self: PointerReader, expected: ?ElementSize, default: ?[]const u8) Error!ListReader {
        const t = (try self.resolve()) orelse {
            if (default) |d| return (PointerReader{ .seg = d }).getList(expected, null);
            return .{};
        };
        if (self.nesting == 0) return error.NestingLimitExceeded;
        if (kindOf(t.tag) != 1) return error.UnexpectedPointerType;
        const es: ElementSize = @fromBackingInt(@intCast(@as(u3, @truncate(t.tag >> 32))));
        const n: u32 = @truncate(t.tag >> 35);
        if (es == .inline_composite) {
            const word_count: u64 = n;
            if (t.start + 1 + word_count > segWords(t.seg)) return error.PointerOutOfBounds;
            const tag = wordAt(t.seg, @intCast(t.start));
            if (kindOf(tag) != 0) return error.InvalidPointer;
            const count: u32 = @truncate((tag >> 2) & 0x3fff_ffff);
            const dw = structDataWords(tag);
            const pc = structPtrCount(tag);
            const per: u64 = @as(u64, dw) + pc;
            if (@as(u64, count) * per > word_count) return error.PointerOutOfBounds;
            try self.charge(word_count + 1);
            // Elements with no content cost a word each, so a small message
            // cannot claim a huge list of empty structs.
            if (per == 0) try self.charge(count);
            if (expected) |ex| switch (ex) {
                .void, .inline_composite => {},
                .bit => return error.IncompatibleListType,
                .byte, .two_bytes, .four_bytes, .eight_bytes => if (dw == 0) return error.IncompatibleListType,
                .pointer => if (pc == 0) return error.IncompatibleListType,
            };
            return .{
                .msg = self.msg,
                .seg = t.seg,
                .start = @intCast(t.start + 1),
                .len = count,
                .step_bits = @intCast(per * 64),
                .data_bits = @as(u32, dw) * 64,
                .ptr_count = pc,
                .elem = es,
                .nesting = self.nesting - 1,
            };
        }
        const db = dataBitsPerElement(es);
        const pp = pointersPerElement(es);
        const step: u64 = db + pp * 64;
        const words = (@as(u64, n) * step + 63) / 64;
        if (t.start + words > segWords(t.seg)) return error.PointerOutOfBounds;
        try self.charge(words);
        if (step == 0) try self.charge(n);
        if (expected) |ex| if (ex != es) {
            if (ex == .bit or es == .bit) return error.IncompatibleListType;
            if (ex != .inline_composite and (db < dataBitsPerElement(ex) or pp < pointersPerElement(ex)))
                return error.IncompatibleListType;
        };
        return .{
            .msg = self.msg,
            .seg = t.seg,
            .start = @intCast(t.start),
            .len = n,
            .step_bits = @intCast(step),
            .data_bits = db,
            .ptr_count = @intCast(pp),
            .elem = es,
            .nesting = self.nesting - 1,
        };
    }

    fn getBytes(self: PointerReader) Error!?[]const u8 {
        const t = (try self.resolve()) orelse return null;
        if (self.nesting == 0) return error.NestingLimitExceeded;
        if (kindOf(t.tag) != 1) return error.UnexpectedPointerType;
        if (@as(u3, @truncate(t.tag >> 32)) != @backingInt(ElementSize.byte)) return error.IncompatibleListType;
        const n: u64 = t.tag >> 35;
        const words = (n + 7) / 8;
        if (t.start + words > segWords(t.seg)) return error.PointerOutOfBounds;
        try self.charge(words);
        return t.seg[@intCast(t.start * 8)..][0..@intCast(n)];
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
    pub fn readData(self: StructReader, comptime T: type, byte_offset: u32, default: T) T {
        return readScalar(T, self.data, byte_offset, default);
    }

    pub fn readBool(self: StructReader, bit_offset: u32, default: bool) bool {
        const byte = bit_offset / 8;
        const v = byte < self.data.len and (self.data[byte] >> @intCast(bit_offset % 8)) & 1 == 1;
        return v != default;
    }

    pub fn getPointer(self: StructReader, i: u16) PointerReader {
        if (i >= self.ptr_count) return .{};
        return .{ .msg = self.msg, .seg = self.seg, .word = self.ptr_word + i, .nesting = self.nesting };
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

fn readScalar(comptime T: type, data: []const u8, byte_offset: u32, default: T) T {
    const U = @Int(.unsigned, @bitSizeOf(T));
    const size = @sizeOf(T);
    const raw: U = if (@as(usize, byte_offset) + size <= data.len)
        std.mem.readInt(U, data[byte_offset..][0..size], .little)
    else
        0;
    return @bitCast(raw ^ @as(U, @bitCast(default)));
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

    fn elemByte(self: ListReader, i: u32) usize {
        std.debug.assert(i < self.len);
        return @as(usize, self.start) * 8 + @as(usize, i) * self.step_bits / 8;
    }

    /// Reads element `i` as a struct. Lists of primitives and pointers read
    /// as structs whose only field is the element.
    pub fn getStruct(self: ListReader, i: u32) StructReader {
        const byte = self.elemByte(i);
        const data_bytes = self.data_bits / 8;
        return .{
            .msg = self.msg,
            .seg = self.seg,
            .data = self.seg[byte..][0..data_bytes],
            .ptr_word = @intCast((byte + data_bytes) / 8),
            .ptr_count = self.ptr_count,
            .nesting = self.nesting,
        };
    }

    pub fn readData(self: ListReader, comptime T: type, i: u32) T {
        if (self.data_bits < @bitSizeOf(T)) return 0;
        return readScalar(T, self.seg, @intCast(self.elemByte(i)), 0);
    }

    pub fn readBool(self: ListReader, i: u32) bool {
        std.debug.assert(i < self.len);
        if (self.data_bits == 0) return false;
        const bit = @as(usize, self.start) * 64 + @as(usize, i) * self.step_bits;
        return (self.seg[bit / 8] >> @intCast(bit % 8)) & 1 == 1;
    }

    pub fn getPointer(self: ListReader, i: u32) PointerReader {
        if (self.ptr_count == 0) return .{};
        const byte = self.elemByte(i) + self.data_bits / 8;
        return .{ .msg = self.msg, .seg = self.seg, .word = @intCast(byte / 8), .nesting = self.nesting };
    }
};

// ---------------------------------------------------------------------------
// Building

pub const Loc = struct { seg: u32, word: u32 };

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
    first_buffer: ?[]align(8) u8 = null,

    pub const Segment = struct { bytes: []align(8) u8, used: u32, owned: bool };

    pub fn init(allocator: Allocator) MessageBuilder {
        return .{ .allocator = allocator };
    }

    /// Uses `buffer` as the first segment, so small messages allocate only
    /// the segment list. `buffer` must be at least one word.
    pub fn initBuffer(allocator: Allocator, buffer: []align(8) u8) MessageBuilder {
        std.debug.assert(buffer.len >= 8);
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
        return s.bytes[0 .. @as(usize, s.used) * 8];
    }

    fn bytes(self: *MessageBuilder, seg: u32) []u8 {
        return self.segments.items[seg].bytes;
    }

    fn newSegment(self: *MessageBuilder, min_words: u64) Error!u32 {
        if (min_words > max_segment_words) return error.MessageTooLarge;
        try self.segments.ensureUnusedCapacity(self.allocator, 1);
        var seg: Segment = undefined;
        if (self.segments.items.len == 0 and self.first_buffer != null and
            self.first_buffer.?.len / 8 >= min_words)
        {
            const buf = self.first_buffer.?;
            const n = @min(buf.len / 8, max_segment_words);
            seg = .{ .bytes = buf[0 .. n * 8], .used = 0, .owned = false };
        } else {
            const words: u32 = @intCast(@max(min_words, self.next_size));
            seg = .{ .bytes = try self.allocator.alignedAlloc(u8, .@"8", @as(usize, words) * 8), .used = 0, .owned = true };
            if (self.grow) self.next_size = @min(self.next_size *| 2, 1 << 26);
        }
        @memset(seg.bytes, 0);
        self.segments.appendAssumeCapacity(seg);
        return @intCast(self.segments.items.len - 1);
    }

    fn hasRoom(self: *MessageBuilder, seg: u32, words: u64) bool {
        const s = self.segments.items[seg];
        return s.used + words <= s.bytes.len / 8;
    }

    fn bump(self: *MessageBuilder, seg: u32, words: u32) Loc {
        const s = &self.segments.items[seg];
        const at = s.used;
        s.used += words;
        return .{ .seg = seg, .word = at };
    }

    /// Allocates zeroed words, in the last segment when they fit.
    fn allocate(self: *MessageBuilder, words: u64) Error!Loc {
        if (words > max_segment_words) return error.MessageTooLarge;
        const n = self.segments.items.len;
        if (n > 0 and self.hasRoom(@intCast(n - 1), words)) return self.bump(@intCast(n - 1), @intCast(words));
        const seg = try self.newSegment(words);
        return self.bump(seg, @intCast(words));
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
        return .{ ._b = try (try self.rootPointer()).getStruct(T.data_words, T.ptr_count, null) };
    }

    /// Sets the root to a deep copy of `value`.
    pub fn setRoot(self: *MessageBuilder, comptime T: type, value: T.Reader) Error!void {
        try (try self.rootPointer()).setStruct(value._r);
    }
};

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
    /// output.
    fn zeroTarget(self: PointerBuilder) void {
        const w = self.get();
        if (w == 0 or kindOf(w) == 3) return;
        const t = self.resolve().?;
        if (kindOf(w) == 2) {
            const pad_words: usize = if (w & 4 == 0) 1 else 2;
            @memset(self.msg.bytes(@intCast(w >> 32))[((w >> 3) & 0x1fff_ffff) * 8 ..][0 .. pad_words * 8], 0);
        }
        const b = self.msg.bytes(t.seg);
        var words: usize = undefined;
        if (kindOf(t.tag) == 0) {
            const dw = structDataWords(t.tag);
            const pc = structPtrCount(t.tag);
            for (0..pc) |i| (PointerBuilder{ .msg = self.msg, .seg = t.seg, .word = t.start + dw + @as(u32, @intCast(i)) }).zeroTarget();
            words = @as(usize, dw) + pc;
        } else {
            const es: ElementSize = @fromBackingInt(@as(u3, @truncate(t.tag >> 32)));
            const n: usize = @intCast(t.tag >> 35);
            switch (es) {
                .pointer => {
                    for (0..n) |i| (PointerBuilder{ .msg = self.msg, .seg = t.seg, .word = t.start + @as(u32, @intCast(i)) }).zeroTarget();
                    words = n;
                },
                .inline_composite => {
                    const tag = wordAt(b, t.start);
                    const dw = structDataWords(tag);
                    const pc = structPtrCount(tag);
                    const count: usize = @intCast((tag >> 2) & 0x3fff_ffff);
                    for (0..count) |e| for (0..pc) |i| (PointerBuilder{
                        .msg = self.msg,
                        .seg = t.seg,
                        .word = t.start + 1 + @as(u32, @intCast(e * (@as(usize, dw) + pc) + dw + i)),
                    }).zeroTarget();
                    words = n + 1;
                },
                else => words = (n * dataBitsPerElement(es) + 63) / 64,
            }
        }
        @memset(b[@as(usize, t.start) * 8 ..][0 .. words * 8], 0);
    }

    fn writeNear(self: PointerBuilder, target: u32, tag: u64) void {
        const off: i32 = @as(i32, @intCast(target)) - @as(i32, @intCast(self.word)) - 1;
        const lo: u32 = @bitCast(off << 2);
        self.set((tag & ~@as(u64, 0xffff_fffc)) | lo);
    }

    /// Allocates `words` for an object described by `tag` and points at them.
    /// When the pointer's segment is full, the object goes elsewhere behind a
    /// landing pad.
    fn alloc(self: PointerBuilder, words: u64, tag: u64) Error!Loc {
        self.zeroTarget();
        const m = self.msg;
        if (words <= max_segment_words and m.hasRoom(self.seg, words)) {
            const loc = m.bump(self.seg, @intCast(words));
            self.writeNear(loc.word, tag);
            return loc;
        }
        const loc = try m.allocate(words + 1);
        setWord(m.bytes(loc.seg), loc.word, tag & ~@as(u64, 0xffff_fffc));
        self.set(2 | (@as(u64, loc.word) << 3) | (@as(u64, loc.seg) << 32));
        return .{ .seg = loc.seg, .word = loc.word + 1 };
    }

    const TargetB = struct { seg: u32, tag: u64, start: u32 };

    fn resolve(self: PointerBuilder) ?TargetB {
        const w = self.get();
        if (w == 0) return null;
        switch (kindOf(w)) {
            0, 1 => return .{ .seg = self.seg, .tag = w, .start = @intCast(@as(i64, self.word) + 1 + pointerOffset(w)) },
            2 => {
                const pad_seg: u32 = @intCast(w >> 32);
                const pad_off: u32 = @intCast((w >> 3) & 0x1fff_ffff);
                const b = self.msg.bytes(pad_seg);
                if (w & 4 == 0) {
                    const pad = wordAt(b, pad_off);
                    return .{ .seg = pad_seg, .tag = pad, .start = @intCast(@as(i64, pad_off) + 1 + pointerOffset(pad)) };
                }
                const far = wordAt(b, pad_off);
                return .{ .seg = @intCast(far >> 32), .tag = wordAt(b, pad_off + 1), .start = @intCast((far >> 3) & 0x1fff_ffff) };
            },
            3 => return null,
        }
    }

    pub fn initStruct(self: PointerBuilder, data_words: u16, ptr_count: u16) Error!StructBuilder {
        if (data_words == 0 and ptr_count == 0) {
            self.zeroTarget();
            self.set(zero_sized_struct);
            return .{ .msg = self.msg, .seg = self.seg, .data_word = self.word, .data_words = 0, .ptr_count = 0 };
        }
        const tag = (@as(u64, data_words) << 32) | (@as(u64, ptr_count) << 48);
        const loc = try self.alloc(@as(u64, data_words) + ptr_count, tag);
        return .{ .msg = self.msg, .seg = loc.seg, .data_word = loc.word, .data_words = data_words, .ptr_count = ptr_count };
    }

    /// Returns the struct the pointer points to, creating it when the pointer
    /// is null. A struct written by an older schema is smaller; it is moved
    /// to a new struct of the current size first.
    pub fn getStruct(self: PointerBuilder, data_words: u16, ptr_count: u16, default: ?[]const u8) Error!StructBuilder {
        const t = self.resolve() orelse {
            if (default) |d| {
                try self.copyFrom(.{ .seg = d });
                return self.getStruct(data_words, ptr_count, null);
            }
            return self.initStruct(data_words, ptr_count);
        };
        if (kindOf(t.tag) != 0) return error.UnexpectedPointerType;
        const old: StructBuilder = .{
            .msg = self.msg,
            .seg = t.seg,
            .data_word = t.start,
            .data_words = structDataWords(t.tag),
            .ptr_count = structPtrCount(t.tag),
        };
        if (old.data_words >= data_words and old.ptr_count >= ptr_count) return old;
        self.set(0); // detach, so initStruct does not zero the old struct yet
        const new = try self.initStruct(@max(data_words, old.data_words), @max(ptr_count, old.ptr_count));
        try upgradeElement(new, old.view());
        @memset(self.msg.bytes(old.seg)[@as(usize, old.data_word) * 8 ..][0 .. (@as(usize, old.data_words) + old.ptr_count) * 8], 0);
        return new;
    }

    /// Sets the pointer to a deep copy of `src`.
    pub fn setStruct(self: PointerBuilder, src: StructReader) Error!void {
        return self.copyStruct(src, false);
    }

    /// Copies a struct. A canonical copy drops trailing zero data words and
    /// trailing null pointers.
    fn copyStruct(self: PointerBuilder, src: StructReader, canonical: bool) Error!void {
        const size = if (canonical) canonicalSize(src) else Size{ .data = src.data.len, .ptrs = src.ptr_count };
        const sb = try self.initStruct(@intCast((size.data + 7) / 8), size.ptrs);
        try copyElement(sb, src, size, canonical);
    }

    pub fn initList(self: PointerBuilder, es: ElementSize, n: u32) Error!ListBuilder {
        std.debug.assert(es != .inline_composite);
        if (n > max_list_elements) return error.MessageTooLarge;
        const db = dataBitsPerElement(es);
        const pp = pointersPerElement(es);
        const step = db + pp * 64;
        const words = (@as(u64, n) * step + 63) / 64;
        const tag = 1 | (@as(u64, @backingInt(es)) << 32) | (@as(u64, n) << 35);
        const loc = try self.alloc(words, tag);
        return .{ .msg = self.msg, .seg = loc.seg, .start = loc.word, .len = n, .step_bits = step, .data_bits = db, .ptr_count = @intCast(pp), .elem = es };
    }

    pub fn initStructList(self: PointerBuilder, n: u32, data_words: u16, ptr_count: u16) Error!ListBuilder {
        const per: u64 = @as(u64, data_words) + ptr_count;
        const words = @as(u64, n) * per;
        if (words > max_segment_words - 1) return error.MessageTooLarge;
        const tag = 1 | (@as(u64, 7) << 32) | (words << 35);
        const loc = try self.alloc(words + 1, tag);
        setWord(self.msg.bytes(loc.seg), loc.word, (@as(u64, n) << 2) | (@as(u64, data_words) << 32) | (@as(u64, ptr_count) << 48));
        return .{
            .msg = self.msg,
            .seg = loc.seg,
            .start = loc.word + 1,
            .len = n,
            .step_bits = @intCast(per * 64),
            .data_bits = @as(u32, data_words) * 64,
            .ptr_count = ptr_count,
            .elem = .inline_composite,
        };
    }

    /// Returns the list the pointer points to. A null pointer gives a copy
    /// of `default`, or an empty list. For lists of structs, pass the
    /// struct's size; elements written by an older schema are moved to a new
    /// list of the current size first.
    pub fn getList(self: PointerBuilder, es: ElementSize, data_words: u16, ptr_count: u16, default: ?[]const u8) Error!ListBuilder {
        const t = self.resolve() orelse {
            if (default) |d| {
                try self.copyFrom(.{ .seg = d });
                return self.getList(es, data_words, ptr_count, null);
            }
            return .{ .msg = self.msg, .seg = self.seg, .start = 0, .len = 0, .step_bits = 0, .data_bits = 0, .ptr_count = 0, .elem = es };
        };
        if (kindOf(t.tag) != 1) return error.UnexpectedPointerType;
        const wire: ElementSize = @fromBackingInt(@intCast(@as(u3, @truncate(t.tag >> 32))));
        var lb: ListBuilder = undefined;
        if (wire == .inline_composite) {
            const tag = wordAt(self.msg.bytes(t.seg), t.start);
            const dw = structDataWords(tag);
            const pc = structPtrCount(tag);
            lb = .{
                .msg = self.msg,
                .seg = t.seg,
                .start = t.start + 1,
                .len = @truncate((tag >> 2) & 0x3fff_ffff),
                .step_bits = (@as(u32, dw) + pc) * 64,
                .data_bits = @as(u32, dw) * 64,
                .ptr_count = pc,
                .elem = wire,
            };
        } else {
            const db = dataBitsPerElement(wire);
            const pp = pointersPerElement(wire);
            lb = .{ .msg = self.msg, .seg = t.seg, .start = t.start, .len = @truncate(t.tag >> 35), .step_bits = db + pp * 64, .data_bits = db, .ptr_count = @intCast(pp), .elem = wire };
        }
        if (es != .inline_composite) {
            if (wire == es) return lb;
            if (es == .bit or wire == .bit) return error.IncompatibleListType;
            if (lb.data_bits < dataBitsPerElement(es) or lb.ptr_count < pointersPerElement(es)) return error.IncompatibleListType;
            return lb;
        }
        if (wire == .bit) return error.IncompatibleListType;
        if (wire == .inline_composite and lb.data_bits >= @as(u32, data_words) * 64 and lb.ptr_count >= ptr_count) return lb;
        // Move each element into a list of structs of the current size.
        const ndw: u16 = @max(data_words, @as(u16, @intCast((lb.data_bits + 63) / 64)));
        const npc: u16 = @max(ptr_count, lb.ptr_count);
        self.set(0); // detach, so initStructList does not zero the old list yet
        const new = try self.initStructList(lb.len, ndw, npc);
        for (0..lb.len) |i| try upgradeElement(new.getStruct(@intCast(i)), lb.elementView(@intCast(i)));
        const old_words = if (wire == .inline_composite) @as(usize, @truncate(t.tag >> 35)) + 1 else (@as(usize, lb.len) * lb.step_bits + 63) / 64;
        @memset(self.msg.bytes(t.seg)[@as(usize, t.start) * 8 ..][0 .. old_words * 8], 0);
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
        if (kindOf(t.tag) != 1) return error.UnexpectedPointerType;
        if (@as(u3, @truncate(t.tag >> 32)) != @backingInt(ElementSize.byte)) return error.IncompatibleListType;
        return self.msg.bytes(t.seg)[@as(usize, t.start) * 8 ..][0..@intCast(t.tag >> 35)];
    }

    /// Returns the text, first copying a non-empty `default` into the
    /// message when the pointer is null, as the C++ implementation does.
    pub fn getText(self: PointerBuilder, default: []const u8) Error![]const u8 {
        const b = (try self.getBytes()) orelse {
            if (default.len == 0) return default;
            try self.setText(default);
            return self.getText("");
        };
        if (b.len == 0 or b[b.len - 1] != 0) return error.InvalidText;
        return b[0 .. b.len - 1];
    }

    /// Returns the data, first copying a non-empty `default` into the
    /// message when the pointer is null.
    pub fn getData(self: PointerBuilder, default: []const u8) Error![]const u8 {
        return (try self.getBytes()) orelse {
            if (default.len == 0) return default;
            try self.setData(default);
            return self.getData("");
        };
    }

    /// Sets the pointer to a deep copy of what `src` points to. `src` may be
    /// untrusted: the copy reads it with all of its reader's checks.
    pub fn copyFrom(self: PointerBuilder, src: PointerReader) Error!void {
        return self.copy(src, false);
    }

    fn copy(self: PointerBuilder, src: PointerReader, canonical: bool) Error!void {
        const t = (try src.resolve()) orelse return self.clear();
        if (kindOf(t.tag) == 0) return self.copyStruct(try src.getStruct(null), canonical);
        return self.copyList(try src.getList(null, null), canonical);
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
                var size: Size = .{ .data = src.data_bits / 8, .ptrs = src.ptr_count };
                if (canonical) {
                    size = .{ .data = 0, .ptrs = 0 };
                    for (0..src.len) |i| {
                        const c = canonicalSize(src.getStruct(@intCast(i)));
                        size = .{ .data = @max(size.data, c.data), .ptrs = @max(size.ptrs, c.ptrs) };
                    }
                }
                const lb = try self.initStructList(src.len, @intCast((size.data + 7) / 8), size.ptrs);
                for (0..src.len) |i| try copyElement(lb.getStruct(@intCast(i)), src.getStruct(@intCast(i)), size, canonical);
            },
            .pointer => {
                const lb = try self.initList(.pointer, src.len);
                for (0..src.len) |i| try lb.getPointer(@intCast(i)).copy(src.getPointer(@intCast(i)), canonical);
            },
            else => {
                const lb = try self.initList(src.elem, src.len);
                const bits = @as(usize, src.len) * src.step_bits;
                const dst = lb.bytes();
                const from = src.seg[@as(usize, src.start) * 8 ..];
                @memcpy(dst[0 .. bits / 8], from[0 .. bits / 8]);
                if (bits % 8 != 0) dst[bits / 8] = from[bits / 8] & ((@as(u8, 1) << @intCast(bits % 8)) - 1);
            },
        }
    }

    /// Points `self` at what `src` points to, then nulls `src`. Both are in
    /// the same message.
    fn transferFrom(self: PointerBuilder, src: PointerBuilder) Error!void {
        const w = src.get();
        src.set(0);
        if (w == 0 or kindOf(w) >= 2) return self.set(w);
        if (kindOf(w) == 0 and structDataWords(w) == 0 and structPtrCount(w) == 0) return self.set(zero_sized_struct);
        const target: u32 = @intCast(@as(i64, src.word) + 1 + pointerOffset(w));
        if (self.seg == src.seg) return self.writeNear(target, w);
        const m = self.msg;
        if (m.hasRoom(src.seg, 1)) {
            const pad = m.bump(src.seg, 1);
            (PointerBuilder{ .msg = m, .seg = pad.seg, .word = pad.word }).writeNear(target, w);
            return self.set(2 | (@as(u64, pad.word) << 3) | (@as(u64, pad.seg) << 32));
        }
        const pad = try m.allocate(2);
        const b = m.bytes(pad.seg);
        setWord(b, pad.word, 2 | (@as(u64, target) << 3) | (@as(u64, src.seg) << 32));
        setWord(b, pad.word + 1, w & ~@as(u64, 0xffff_fffc));
        self.set(6 | (@as(u64, pad.word) << 3) | (@as(u64, pad.seg) << 32));
    }
};

const Size = struct { data: usize, ptrs: u16 };

/// The size of a struct without trailing zero data words and null pointers.
fn canonicalSize(s: StructReader) Size {
    var data = s.data.len / 8 * 8;
    while (data > 0 and std.mem.allEqual(u8, s.data[data - 8 .. data], 0)) data -= 8;
    var ptrs = s.ptr_count;
    while (ptrs > 0 and s.getPointer(ptrs - 1).isNull()) ptrs -= 1;
    return .{ .data = data, .ptrs = ptrs };
}

/// Copies the first `size` of struct `src` into `dst`.
fn copyElement(dst: StructBuilder, src: StructReader, size: Size, canonical: bool) Error!void {
    const n = @min(size.data, src.data.len);
    @memcpy(dst.data()[0..n], src.data[0..n]);
    for (0..@min(size.ptrs, src.ptr_count)) |i| try dst.getPointer(@intCast(i)).copy(src.getPointer(@intCast(i)), canonical);
}

/// The words `p` and everything it points to take, not counting `p`.
pub fn totalSize(p: PointerReader) Error!u64 {
    const t = (try p.resolve()) orelse return 0;
    if (kindOf(t.tag) == 0) {
        const s = try p.getStruct(null);
        var n: u64 = s.data.len / 8 + s.ptr_count;
        for (0..s.ptr_count) |i| n += try totalSize(s.getPointer(@intCast(i)));
        return n;
    }
    const l = try p.getList(null, null);
    var n: u64 = (@as(u64, l.len) * l.step_bits + 63) / 64;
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
    const words = try totalSize(src) + 1;
    if (words > max_segment_words) return error.MessageTooLarge;
    var mb = MessageBuilder.init(allocator);
    defer mb.deinit();
    mb.next_size = @intCast(words);
    try (try mb.rootPointer()).copy(src, true);
    std.debug.assert(mb.segmentCount() == 1);
    const out = try allocator.alignedAlloc(u8, .@"8", mb.segment(0).len);
    @memcpy(out, mb.segment(0));
    return out;
}

/// Copies an element's data and moves its pointers into a larger element.
fn upgradeElement(new: StructBuilder, old: ElementView) Error!void {
    @memcpy(new.data()[0..old.data_bytes], old.msg.bytes(old.seg)[old.data_byte..][0..old.data_bytes]);
    for (0..old.ptr_count) |i| try new.getPointer(@intCast(i)).transferFrom(.{ .msg = old.msg, .seg = old.seg, .word = old.ptr_word + @as(u32, @intCast(i)) });
}

const ElementView = struct { msg: *MessageBuilder, seg: u32, data_byte: usize, data_bytes: usize, ptr_word: u32, ptr_count: u16 };

/// A struct in a message being built.
pub const StructBuilder = struct {
    msg: *MessageBuilder,
    seg: u32,
    data_word: u32,
    data_words: u16,
    ptr_count: u16,

    pub fn data(self: StructBuilder) []u8 {
        return self.msg.bytes(self.seg)[@as(usize, self.data_word) * 8 ..][0 .. @as(usize, self.data_words) * 8];
    }

    pub fn readData(self: StructBuilder, comptime T: type, byte_offset: u32, default: T) T {
        return readScalar(T, self.data(), byte_offset, default);
    }

    pub fn writeData(self: StructBuilder, comptime T: type, byte_offset: u32, value: T, default: T) void {
        const U = @Int(.unsigned, @bitSizeOf(T));
        const d = self.data();
        if (@as(usize, byte_offset) + @sizeOf(T) > d.len) return;
        std.mem.writeInt(U, d[byte_offset..][0..@sizeOf(T)], @as(U, @bitCast(value)) ^ @as(U, @bitCast(default)), .little);
    }

    pub fn readBool(self: StructBuilder, bit_offset: u32, default: bool) bool {
        return self.asReader().readBool(bit_offset, default);
    }

    pub fn writeBool(self: StructBuilder, bit_offset: u32, value: bool, default: bool) void {
        const d = self.data();
        const byte = bit_offset / 8;
        if (byte >= d.len) return;
        const mask: u8 = @as(u8, 1) << @intCast(bit_offset % 8);
        if (value != default) d[byte] |= mask else d[byte] &= ~mask;
    }

    pub fn getPointer(self: StructBuilder, i: u16) PointerBuilder {
        std.debug.assert(i < self.ptr_count);
        return .{ .msg = self.msg, .seg = self.seg, .word = self.data_word + self.data_words + i };
    }

    /// A reader over this struct's data section only. Use it to read
    /// scalar fields; it does not follow pointers.
    fn asReader(self: StructBuilder) StructReader {
        return .{ .data = self.data() };
    }

    fn view(self: StructBuilder) ElementView {
        return .{ .msg = self.msg, .seg = self.seg, .data_byte = @as(usize, self.data_word) * 8, .data_bytes = @as(usize, self.data_words) * 8, .ptr_word = self.data_word + self.data_words, .ptr_count = self.ptr_count };
    }
};

/// A list in a message being built.
pub const ListBuilder = struct {
    msg: *MessageBuilder,
    seg: u32,
    start: u32,
    len: u32,
    step_bits: u32,
    data_bits: u32,
    ptr_count: u16,
    elem: ElementSize,

    fn bytes(self: ListBuilder) []u8 {
        return self.msg.bytes(self.seg)[@as(usize, self.start) * 8 ..];
    }

    fn elemByte(self: ListBuilder, i: u32) usize {
        std.debug.assert(i < self.len);
        return @as(usize, i) * self.step_bits / 8;
    }

    pub fn getStruct(self: ListBuilder, i: u32) StructBuilder {
        std.debug.assert(self.elem == .inline_composite);
        const byte = self.elemByte(i);
        return .{ .msg = self.msg, .seg = self.seg, .data_word = self.start + @as(u32, @intCast(byte / 8)), .data_words = @intCast(self.data_bits / 64), .ptr_count = self.ptr_count };
    }

    fn elementView(self: ListBuilder, i: u32) ElementView {
        const byte = @as(usize, self.start) * 8 + self.elemByte(i);
        const db = self.data_bits / 8;
        return .{ .msg = self.msg, .seg = self.seg, .data_byte = byte, .data_bytes = db, .ptr_word = @intCast((byte + db) / 8), .ptr_count = self.ptr_count };
    }

    pub fn readData(self: ListBuilder, comptime T: type, i: u32) T {
        if (self.data_bits < @bitSizeOf(T)) return 0;
        return readScalar(T, self.bytes(), @intCast(self.elemByte(i)), 0);
    }

    pub fn writeData(self: ListBuilder, comptime T: type, i: u32, value: T) void {
        if (self.data_bits < @bitSizeOf(T)) return;
        const U = @Int(.unsigned, @bitSizeOf(T));
        std.mem.writeInt(U, self.bytes()[self.elemByte(i)..][0..@sizeOf(T)], @bitCast(value), .little);
    }

    pub fn readBool(self: ListBuilder, i: u32) bool {
        std.debug.assert(i < self.len);
        if (self.data_bits == 0) return false;
        const bit = @as(usize, i) * self.step_bits;
        return (self.bytes()[bit / 8] >> @intCast(bit % 8)) & 1 == 1;
    }

    pub fn writeBool(self: ListBuilder, i: u32, value: bool) void {
        std.debug.assert(i < self.len);
        if (self.data_bits == 0) return;
        const bit = @as(usize, i) * self.step_bits;
        const mask: u8 = @as(u8, 1) << @intCast(bit % 8);
        const b = &self.bytes()[bit / 8];
        if (value) b.* |= mask else b.* &= ~mask;
    }

    pub fn getPointer(self: ListBuilder, i: u32) PointerBuilder {
        std.debug.assert(self.ptr_count > 0);
        const byte = @as(usize, self.start) * 8 + self.elemByte(i) + self.data_bits / 8;
        return .{ .msg = self.msg, .seg = self.seg, .word = @intCast(byte / 8) };
    }
};
