//! The standard stream framing: a segment table followed by the segments.
//!
//! The table is a little-endian u32 holding the segment count minus one, a
//! u32 size in words for each segment, and four bytes of padding when needed
//! to end on a word boundary.

const std = @import("std");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const Io = std.Io;
const layout = @import("layout.zig");

/// The most segments a framed message may have: C++ requires fewer than 512
/// (`serialize.c++`).
pub const max_segments = 511;

pub const ReadError = layout.Error || Io.Reader.Error || error{
    /// The segment table claims too many segments.
    TooManySegments,
    /// The segments together are larger than the traversal limit allows.
    MessageTooLarge,
    /// A packed run continues past the end of the message.
    InvalidPackedInput,
    /// The stream ended partway through a message, as C++'s "Premature
    /// EOF". One that ends between messages fails with `EndOfStream`.
    TruncatedMessage,
};

/// A message read from a stream. It owns its buffer and its reader; free
/// them with `deinit`. Readers from `get_root` point at the reader, which
/// stays put however the message moves.
pub const Message = struct {
    allocator: Allocator,
    buffer: []align(8) u8,
    segments: [][]const u8,
    reader: *layout.MessageReader,

    pub fn deinit(self: *Message) void {
        self.allocator.free(parts_bytes(self.reader, self.segments.len));
        self.allocator.free(self.buffer);
        self.* = undefined;
    }

    pub fn get_root(self: *const Message, comptime T: type) layout.Error!T.Reader {
        return self.reader.get_root(T);
    }
};

/// Bytes in the largest segment table.
const max_header_bytes = table_bytes(max_segments);

comptime {
    assert(max_header_bytes % word_bytes == 0);
    assert(max_segments <= std.math.maxInt(u32));
}

const word_bytes = 8;

/// Reading a message can also run out of memory for its buffer.
const ReadAllocError = ReadError || error{OutOfMemory};

/// Bytes in the table of a message with `count` segments: the count, a size
/// for each segment, and padding to a whole word.
fn table_bytes(count: u32) usize {
    assert(count > 0);
    return std.mem.alignForward(usize, 4 + 4 * @as(usize, count), word_bytes);
}

fn segment_words(header: []const u8, i: usize) u32 {
    return std.mem.readInt(u32, header[4 + 4 * i ..][0..4], .little);
}

const Table = struct { count: u32, size_words: u64, header_bytes: usize };

fn check_table(prefix: []const u8, options: layout.ReaderOptions) ReadError!?Table {
    if (prefix.len < 4) return null;
    const count = std.mem.readInt(u32, prefix[0..4], .little) +% 1;
    if (count == 0 or count > max_segments) return error.TooManySegments;
    const header_bytes = table_bytes(count);
    if (prefix.len < header_bytes) return null;
    var size_words: u64 = 0;
    for (0..count) |i| size_words += segment_words(prefix, i);
    // A message larger than the traversal limit could never be read fully, so
    // refuse it before allocating its buffer.
    if (size_words > options.traversal_limit_words) return error.MessageTooLarge;
    return .{ .count = count, .size_words = size_words, .header_bytes = header_bytes };
}

/// The full size in bytes of the framed message at the start of `bytes`, or
/// null when `bytes` does not yet hold the whole segment table. Use it to
/// collect a message from a non-blocking socket.
pub fn frame_size(bytes: []const u8, options: layout.ReaderOptions) ReadError!?usize {
    const t = (try check_table(bytes, options)) orelse return null;
    return t.header_bytes + @as(usize, @intCast(t.size_words)) * word_bytes;
}

/// Reads one framed message from `r`, which may deliver it in pieces.
/// Returns `error.EndOfStream` when the stream ends cleanly, between
/// messages, and `error.TruncatedMessage` when it ends inside one.
pub fn read_message(
    allocator: Allocator,
    r: *Io.Reader,
    options: layout.ReaderOptions,
) ReadAllocError!Message {
    var plain: Plain = .{ .r = r };
    return read_framed(allocator, &plain, options);
}

/// Reads one framed message in the packed encoding from `r`.
pub fn read_packed_message(
    allocator: Allocator,
    r: *Io.Reader,
    options: layout.ReaderOptions,
) ReadAllocError!Message {
    var unpacker: Unpacker = .{ .r = r };
    var msg = try read_framed(allocator, &unpacker, options);
    if (!unpacker.clean()) {
        msg.deinit();
        return error.InvalidPackedInput;
    }
    return msg;
}

/// Reads the plain encoding. `started` is set once a byte of the message
/// was read: an end before that is clean. Neither source peeks, so `r` may
/// have no buffer.
const Plain = struct {
    r: *Io.Reader,
    started: bool = false,
    fn read_all(p: *Plain, dst: []u8) Io.Reader.Error!void {
        const n = try p.r.readSliceShort(dst);
        p.started = p.started or n > 0;
        if (n < dst.len) return error.EndOfStream;
    }
};

/// Reads a message through `src`, a `Plain` or an `Unpacker`.
fn read_framed(
    allocator: Allocator,
    src: anytype,
    options: layout.ReaderOptions,
) ReadAllocError!Message {
    // Nothing left is a clean end; an end after the first byte is not.
    return read_frame_started(allocator, src, options) catch |err| switch (err) {
        error.EndOfStream => if (src.started) error.TruncatedMessage else error.EndOfStream,
        else => |e| e,
    };
}

fn read_frame_started(
    allocator: Allocator,
    src: anytype,
    options: layout.ReaderOptions,
) ReadAllocError!Message {
    // The table is at least one word, and both encodings read whole words.
    var header: [max_header_bytes]u8 = undefined;
    try src.read_all(header[0..word_bytes]);
    const count = std.mem.readInt(u32, header[0..4], .little) +% 1;
    if (count == 0 or count > max_segments) return error.TooManySegments;
    const header_bytes = table_bytes(count);
    try src.read_all(header[word_bytes..header_bytes]);
    const t = (try check_table(header[0..header_bytes], options)).?;
    assert(t.count == count);

    const buffer = try allocator.alignedAlloc(u8, .@"8", @intCast(t.size_words * word_bytes));
    errdefer allocator.free(buffer);
    // The reader and the list of segments share one allocation.
    const parts = try allocator.alignedAlloc(u8, .@"8", reader_bytes + count * @sizeOf([]const u8));
    errdefer allocator.free(parts);
    const reader: *layout.MessageReader = @ptrCast(parts[0..reader_bytes]);
    const list: [*][]const u8 = @ptrCast(@alignCast(parts[reader_bytes..].ptr));
    const segments = list[0..count];
    try src.read_all(buffer);
    split_segments(header[0..header_bytes], buffer, segments);
    reader.* = try .init(segments, options);
    assert(parts.ptr == parts_bytes(reader, count).ptr);
    return .{ .allocator = allocator, .buffer = buffer, .segments = segments, .reader = reader };
}

/// Bytes of a `Message`'s reader, in front of its list of segments.
const reader_bytes = std.mem.alignForward(
    usize,
    @sizeOf(layout.MessageReader),
    @alignOf([]const u8),
);

comptime {
    // Both parts are aligned within an allocation aligned to 8.
    assert(@alignOf(layout.MessageReader) <= 8);
    assert(@alignOf([]const u8) <= 8);
}

/// The allocation a `Message`'s reader starts, with `count` segments.
fn parts_bytes(reader: *layout.MessageReader, count: usize) []align(8) u8 {
    const start: [*]align(8) u8 = @ptrCast(reader);
    return start[0 .. reader_bytes + count * @sizeOf([]const u8)];
}

fn split_segments(header: []const u8, body: []const u8, segments: [][]const u8) void {
    var offset_bytes: usize = 0;
    for (segments, 0..) |*s, i| {
        const size_bytes = @as(usize, segment_words(header, i)) * word_bytes;
        s.* = body[offset_bytes..][0..size_bytes];
        offset_bytes += size_bytes;
    }
    assert(offset_bytes == body.len);
}

/// Reads a framed message in `bytes` in place, without copying segments.
/// Fills `segments`, which must have room for every segment (at most
/// `max_segments`), and returns the reader and the frame's length. Readers
/// from the reader point at it: keep it in place while they are in use.
pub fn parse_frame(
    bytes: []const u8,
    segments: [][]const u8,
    options: layout.ReaderOptions,
) ReadError!struct { reader: layout.MessageReader, len: usize } {
    const t = (try check_table(bytes, options)) orelse return error.EndOfStream;
    const len = t.header_bytes + @as(usize, @intCast(t.size_words)) * word_bytes;
    if (bytes.len < len) return error.EndOfStream;
    if (segments.len < t.count) return error.TooManySegments;
    split_segments(bytes[0..t.header_bytes], bytes[t.header_bytes..len], segments[0..t.count]);
    return .{ .reader = try layout.MessageReader.init(segments[0..t.count], options), .len = len };
}

/// The segment table of `segments`.
fn encode_header(buffer: *[max_header_bytes]u8, segments: []const []const u8) []const u8 {
    assert(segments.len > 0);
    assert(segments.len <= max_segments);
    const count: u32 = @intCast(segments.len);
    const header = buffer[0..table_bytes(count)];
    @memset(header, 0);
    std.mem.writeInt(u32, header[0..4], count - 1, .little);
    for (segments, 0..) |s, i| {
        const size_words: u32 = @intCast(@divExact(s.len, word_bytes));
        std.mem.writeInt(u32, header[4 + 4 * i ..][0..4], size_words, .little);
    }
    return header;
}

/// The written segments of `msg`, which gets a root pointer when it has none.
fn built_segments(
    msg: *layout.BuilderArena,
    buffer: *[max_segments][]const u8,
) layout.Error![]const []const u8 {
    _ = try msg.root_pointer();
    const n = msg.segment_count();
    if (n > max_segments) return error.MessageTooLarge;
    for (buffer[0..n], 0..) |*s, i| s.* = msg.segment(i);
    return buffer[0..n];
}

/// Writes `segments` with their segment table. Does not flush `w`.
pub fn write_segments(w: *Io.Writer, segments: []const []const u8) Io.Writer.Error!void {
    var header: [max_header_bytes]u8 = undefined;
    try w.writeAll(encode_header(&header, segments));
    for (segments) |s| try w.writeAll(s);
}

/// Writes a built message with its segment table. Does not flush `w`.
pub fn write_message(
    w: *Io.Writer,
    msg: *layout.MessageBuilder,
) (Io.Writer.Error || layout.Error)!void {
    var buffer: [max_segments][]const u8 = undefined;
    try write_segments(w, try built_segments(msg.arena, &buffer));
}

// ---------------------------------------------------------------------------
// The packed encoding
//
// Each word becomes a tag byte, with a bit set for each nonzero byte,
// followed by those bytes. A zero tag is followed by a count of further zero
// words; a 0xff tag is followed by a count of words copied verbatim.

/// Undoes the packed encoding one word at a time. Runs may cross the reads
/// of one message, but not the end of it.
const Unpacker = struct {
    r: *Io.Reader,
    /// Zero words still to emit from the last zero tag's run.
    zero_words: u8 = 0,
    /// Verbatim words still to copy from the last 0xff tag's run.
    raw_words: u8 = 0,
    /// Whether a byte of the message was read: see `Plain`.
    started: bool = false,

    /// One byte from a reader without a buffer.
    fn take_unbuffered(u: *Unpacker) Io.Reader.Error!u8 {
        var byte: [1]u8 = undefined;
        try u.r.readSliceAll(&byte);
        u.started = true;
        return byte[0];
    }

    /// `read_all` for a reader without a buffer, which cannot peek.
    fn read_all_unbuffered(u: *Unpacker, dst: []u8) Io.Reader.Error!void {
        var i: usize = 0;
        while (i < dst.len) : (i += word_bytes) {
            const word = dst[i..][0..word_bytes];
            if (u.zero_words > 0) {
                @memset(word, 0);
                u.zero_words -= 1;
            } else if (u.raw_words > 0) {
                try u.r.readSliceAll(word);
                u.raw_words -= 1;
            } else {
                const tag = try u.take_unbuffered();
                for (word, 0..) |*b, bit| {
                    b.* = if (tag >> @intCast(bit) & 1 == 1) try u.take_unbuffered() else 0;
                }
                if (tag == 0) u.zero_words = try u.take_unbuffered();
                if (tag == 0xff) u.raw_words = try u.take_unbuffered();
            }
        }
    }

    fn read_all(u: *Unpacker, dst: []u8) Io.Reader.Error!void {
        assert(dst.len % word_bytes == 0);
        if (u.r.buffer.len == 0) return u.read_all_unbuffered(dst);
        if (!u.started) {
            _ = try u.r.peekByte();
            u.started = true;
        }
        var i: usize = 0;
        while (i < dst.len) {
            if (u.zero_words > 0) {
                @memset(dst[i..][0..word_bytes], 0);
                u.zero_words -= 1;
                i += word_bytes;
            } else if (u.raw_words > 0) {
                const n: usize = @min(u.raw_words, (dst.len - i) / word_bytes);
                try u.r.readSliceAll(dst[i..][0 .. n * word_bytes]);
                u.raw_words -= @intCast(n);
                i += n * word_bytes;
            } else {
                const tag = try u.r.takeByte();
                const word = dst[i..][0..word_bytes];
                const buffered = u.r.buffered();
                if (buffered.len >= word_bytes) {
                    // The word's bytes are all buffered: one check, not eight.
                    var n: usize = 0;
                    for (word, 0..) |*b, bit| {
                        const set = tag >> @intCast(bit) & 1;
                        b.* = buffered[n] & (@as(u8, 0) -% set);
                        n += set;
                    }
                    u.r.toss(n);
                } else for (word, 0..) |*b, bit| {
                    b.* = if (tag >> @intCast(bit) & 1 == 1) try u.r.takeByte() else 0;
                }
                if (tag == 0) u.zero_words = try u.r.takeByte();
                if (tag == 0xff) u.raw_words = try u.r.takeByte();
                i += word_bytes;
            }
        }
        assert(i == dst.len);
    }

    fn clean(u: Unpacker) bool {
        return u.zero_words == 0 and u.raw_words == 0;
    }
};

/// Fills `dst`, a whole number of words, from packed input in `r`, such as
/// a single segment packed without a segment table.
pub fn unpack(r: *Io.Reader, dst: []u8) (Io.Reader.Error || error{InvalidPackedInput})!void {
    var u: Unpacker = .{ .r = r };
    try u.read_all(dst);
    if (!u.clean()) return error.InvalidPackedInput;
}

/// Writes `bytes`, a whole number of words, in the packed encoding, choosing
/// runs the way the C++ implementation does so the output matches it.
pub fn pack(w: *Io.Writer, bytes: []const u8) Io.Writer.Error!void {
    assert(bytes.len % word_bytes == 0);
    const max_run_words = std.math.maxInt(u8);
    var i: usize = 0;
    while (i < bytes.len) {
        const word = bytes[i..][0..word_bytes];
        i += word_bytes;
        var out: [1 + word_bytes]u8 = undefined;
        var n: usize = 1;
        var tag: u8 = 0;
        for (word, 0..) |b, bit| if (b != 0) {
            tag |= @as(u8, 1) << @intCast(bit);
            out[n] = b;
            n += 1;
        };
        out[0] = tag;
        // Copies all of `out` when it fits, a fixed size, and keeps `n`.
        const free = w.unusedCapacitySlice();
        if (free.len >= out.len) {
            free[0..out.len].* = out;
            w.advance(n);
        } else try w.writeAll(out[0..n]);
        if (tag == 0) {
            var run_words: u8 = 0;
            while (run_words < max_run_words and i < bytes.len and
                std.mem.allEqual(u8, bytes[i..][0..word_bytes], 0)) : (run_words += 1)
            {
                i += word_bytes;
            }
            try w.writeByte(run_words);
        } else if (tag == 0xff) {
            // Copy words verbatim while packing would not save space: until
            // a word has two or more zero bytes.
            const start = i;
            while (i - start < max_run_words * word_bytes and i < bytes.len and
                std.mem.countScalar(u8, bytes[i..][0..word_bytes], 0) < 2)
            {
                i += word_bytes;
            }
            try w.writeByte(@intCast((i - start) / word_bytes));
            try w.writeAll(bytes[start..i]);
        }
    }
}

/// Writes a built message in the packed encoding. Does not flush `w`.
pub fn write_packed_message(
    w: *Io.Writer,
    msg: *layout.MessageBuilder,
) (Io.Writer.Error || layout.Error)!void {
    var buffer: [max_segments][]const u8 = undefined;
    const segments = try built_segments(msg.arena, &buffer);
    var header: [max_header_bytes]u8 = undefined;
    try pack(w, encode_header(&header, segments));
    for (segments) |s| try pack(w, s);
}
