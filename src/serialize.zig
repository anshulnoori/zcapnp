//! The standard stream framing: a segment table followed by the segments.
//!
//! The table is a little-endian u32 holding the segment count minus one, a
//! u32 size in words for each segment, and four bytes of padding when needed
//! to end on a word boundary.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Io = std.Io;
const layout = @import("layout.zig");

/// The most segments a framed message may have. The C++ implementation uses
/// the same limit.
pub const max_segments = 512;

pub const ReadError = layout.Error || Io.Reader.Error || error{
    /// The segment table claims too many segments.
    TooManySegments,
    /// The segments together are larger than the traversal limit allows.
    MessageTooLarge,
    /// A packed run continues past the end of the message.
    InvalidPackedInput,
};

/// A message read from a stream. It owns its buffer; free it with `deinit`.
/// Readers from `root` point into it, so it must not move while they are in
/// use.
pub const Message = struct {
    allocator: Allocator,
    buffer: []align(8) u8,
    segments: [][]const u8,
    reader: layout.MessageReader,

    pub fn deinit(self: *Message) void {
        self.allocator.free(self.segments);
        self.allocator.free(self.buffer);
        self.* = undefined;
    }

    pub fn getRoot(self: *Message, comptime T: type) layout.Error!T.Reader {
        return self.reader.getRoot(T);
    }
};

const Table = struct { count: u32, words: u64, header_bytes: usize };

fn checkTable(prefix: []const u8, options: layout.ReaderOptions) ReadError!?Table {
    if (prefix.len < 4) return null;
    const count = std.mem.readInt(u32, prefix[0..4], .little) +% 1;
    if (count == 0 or count > max_segments) return error.TooManySegments;
    const header_bytes: usize = (4 + 4 * @as(usize, count) + 7) / 8 * 8;
    if (prefix.len < header_bytes) return null;
    var words: u64 = 0;
    for (0..count) |i| words += std.mem.readInt(u32, prefix[4 + 4 * i ..][0..4], .little);
    // A message larger than the traversal limit could never be read fully, so
    // refuse it before allocating its buffer.
    if (words > options.traversal_limit_words) return error.MessageTooLarge;
    return .{ .count = count, .words = words, .header_bytes = header_bytes };
}

/// The full size in bytes of the framed message at the start of `bytes`, or
/// null when `bytes` does not yet hold the whole segment table. Use it to
/// collect a message from a non-blocking socket.
pub fn frameSize(bytes: []const u8, options: layout.ReaderOptions) ReadError!?usize {
    const t = (try checkTable(bytes, options)) orelse return null;
    return t.header_bytes + @as(usize, @intCast(t.words)) * 8;
}

/// Reads one framed message from `r`, which may deliver it in pieces.
/// Returns `error.EndOfStream` when the stream ends, including cleanly
/// between messages.
pub fn readMessage(allocator: Allocator, r: *Io.Reader, options: layout.ReaderOptions) (ReadError || error{OutOfMemory})!Message {
    var plain: Plain = .{ .r = r };
    return readFramed(allocator, &plain, options);
}

/// Reads one framed message in the packed encoding from `r`.
pub fn readPackedMessage(allocator: Allocator, r: *Io.Reader, options: layout.ReaderOptions) (ReadError || error{OutOfMemory})!Message {
    var unpacker: Unpacker = .{ .r = r };
    const msg = try readFramed(allocator, &unpacker, options);
    if (!unpacker.clean()) {
        var m = msg;
        m.deinit();
        return error.InvalidPackedInput;
    }
    return msg;
}

const Plain = struct {
    r: *Io.Reader,
    fn readAll(p: *Plain, dst: []u8) Io.Reader.Error!void {
        return p.r.readSliceAll(dst);
    }
};

fn readFramed(allocator: Allocator, src: anytype, options: layout.ReaderOptions) (ReadError || error{OutOfMemory})!Message {
    // The table is at least one word, and both encodings read whole words.
    var header: [4 + 4 * max_segments + 4]u8 = undefined;
    try src.readAll(header[0..8]);
    const count = std.mem.readInt(u32, header[0..4], .little) +% 1;
    if (count == 0 or count > max_segments) return error.TooManySegments;
    const header_bytes: usize = (4 + 4 * @as(usize, count) + 7) / 8 * 8;
    try src.readAll(header[8..header_bytes]);
    const t = (try checkTable(header[0..header_bytes], options)).?;

    const buffer = try allocator.alignedAlloc(u8, .@"8", @intCast(t.words * 8));
    errdefer allocator.free(buffer);
    const segments = try allocator.alloc([]const u8, count);
    errdefer allocator.free(segments);
    try src.readAll(buffer);
    splitSegments(header[0..header_bytes], buffer, segments);
    return .{
        .allocator = allocator,
        .buffer = buffer,
        .segments = segments,
        .reader = try layout.MessageReader.init(segments, options),
    };
}

fn splitSegments(header: []const u8, body: []const u8, segments: [][]const u8) void {
    var off: usize = 0;
    for (segments, 0..) |*s, i| {
        const n = @as(usize, std.mem.readInt(u32, header[4 + 4 * i ..][0..4], .little)) * 8;
        s.* = body[off..][0..n];
        off += n;
    }
}

/// Reads a framed message in `bytes` in place, without copying segments.
/// Fills `segments`, which must have room for every segment (at most
/// `max_segments`), and returns the reader and the frame's length.
pub fn parseFrame(bytes: []const u8, segments: [][]const u8, options: layout.ReaderOptions) ReadError!struct { reader: layout.MessageReader, len: usize } {
    const t = (try checkTable(bytes, options)) orelse return error.EndOfStream;
    const len = t.header_bytes + @as(usize, @intCast(t.words)) * 8;
    if (bytes.len < len) return error.EndOfStream;
    if (segments.len < t.count) return error.TooManySegments;
    splitSegments(bytes[0..t.header_bytes], bytes[t.header_bytes..len], segments[0..t.count]);
    return .{ .reader = try layout.MessageReader.init(segments[0..t.count], options), .len = len };
}

/// Writes `segments` with their segment table. Does not flush `w`.
pub fn writeSegments(w: *Io.Writer, segments: []const []const u8) Io.Writer.Error!void {
    std.debug.assert(segments.len > 0 and segments.len <= max_segments);
    var header: [4 + 4 * max_segments + 4]u8 = @splat(0);
    std.mem.writeInt(u32, header[0..4], @intCast(segments.len - 1), .little);
    for (segments, 0..) |s, i| std.mem.writeInt(u32, header[4 + 4 * i ..][0..4], @intCast(s.len / 8), .little);
    try w.writeAll(header[0 .. (4 + 4 * segments.len + 7) / 8 * 8]);
    for (segments) |s| try w.writeAll(s);
}

/// Writes a built message with its segment table. Does not flush `w`.
pub fn writeMessage(w: *Io.Writer, msg: *layout.MessageBuilder) (Io.Writer.Error || layout.Error)!void {
    _ = try msg.rootPointer();
    var segs: [max_segments][]const u8 = undefined;
    const n = msg.segmentCount();
    if (n > max_segments) return error.MessageTooLarge;
    for (0..n) |i| segs[i] = msg.segment(i);
    try writeSegments(w, segs[0..n]);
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
    zeros: usize = 0,
    raw: usize = 0,

    fn readAll(u: *Unpacker, dst: []u8) Io.Reader.Error!void {
        std.debug.assert(dst.len % 8 == 0);
        var i: usize = 0;
        while (i < dst.len) : (i += 8) {
            const w = dst[i..][0..8];
            if (u.zeros > 0) {
                @memset(w, 0);
                u.zeros -= 1;
            } else if (u.raw > 0) {
                const n = @min(u.raw, (dst.len - i) / 8);
                try u.r.readSliceAll(dst[i..][0 .. n * 8]);
                u.raw -= n;
                i += n * 8 - 8;
            } else {
                const tag = try u.r.takeByte();
                for (w, 0..) |*b, bit| b.* = if (tag >> @intCast(bit) & 1 == 1) try u.r.takeByte() else 0;
                if (tag == 0) u.zeros = try u.r.takeByte();
                if (tag == 0xff) u.raw = try u.r.takeByte();
            }
        }
    }

    fn clean(u: Unpacker) bool {
        return u.zeros == 0 and u.raw == 0;
    }
};

/// Fills `dst`, a whole number of words, from packed input in `r`, such as
/// a single segment packed without a segment table.
pub fn unpack(r: *Io.Reader, dst: []u8) (Io.Reader.Error || error{InvalidPackedInput})!void {
    var u: Unpacker = .{ .r = r };
    try u.readAll(dst);
    if (!u.clean()) return error.InvalidPackedInput;
}

/// Writes `bytes`, a whole number of words, in the packed encoding, choosing
/// runs the way the C++ implementation does so the output matches it.
pub fn pack(w: *Io.Writer, bytes: []const u8) Io.Writer.Error!void {
    std.debug.assert(bytes.len % 8 == 0);
    var i: usize = 0;
    while (i < bytes.len) {
        const word = bytes[i..][0..8];
        i += 8;
        var out: [9]u8 = undefined;
        var n: usize = 1;
        var tag: u8 = 0;
        for (word, 0..) |b, bit| if (b != 0) {
            tag |= @as(u8, 1) << @intCast(bit);
            out[n] = b;
            n += 1;
        };
        out[0] = tag;
        try w.writeAll(out[0..n]);
        if (tag == 0) {
            var run: usize = 0;
            while (run < 255 and i < bytes.len and std.mem.readInt(u64, bytes[i..][0..8], .little) == 0) : (run += 1) i += 8;
            try w.writeByte(@intCast(run));
        } else if (tag == 0xff) {
            // Copy words verbatim while packing would not save space: until
            // a word has two or more zero bytes.
            const start = i;
            while (i - start < 255 * 8 and i < bytes.len and std.mem.countScalar(u8, bytes[i..][0..8], 0) < 2) i += 8;
            try w.writeByte(@intCast((i - start) / 8));
            try w.writeAll(bytes[start..i]);
        }
    }
}

/// Writes a built message in the packed encoding. Does not flush `w`.
pub fn writePackedMessage(w: *Io.Writer, msg: *layout.MessageBuilder) (Io.Writer.Error || layout.Error)!void {
    _ = try msg.rootPointer();
    const n = msg.segmentCount();
    if (n > max_segments) return error.MessageTooLarge;
    var header: [4 + 4 * max_segments + 4]u8 = @splat(0);
    std.mem.writeInt(u32, header[0..4], @intCast(n - 1), .little);
    for (0..n) |i| std.mem.writeInt(u32, header[4 + 4 * i ..][0..4], @intCast(msg.segment(i).len / 8), .little);
    try pack(w, header[0 .. (4 + 4 * n + 7) / 8 * 8]);
    for (0..n) |i| try pack(w, msg.segment(i));
}
