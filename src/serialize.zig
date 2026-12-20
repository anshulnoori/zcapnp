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
    var header: [4 + 4 * max_segments + 4]u8 = undefined;
    try r.readSliceAll(header[0..4]);
    const count = std.mem.readInt(u32, header[0..4], .little) +% 1;
    if (count == 0 or count > max_segments) return error.TooManySegments;
    const header_bytes: usize = (4 + 4 * @as(usize, count) + 7) / 8 * 8;
    try r.readSliceAll(header[4..header_bytes]);
    const t = (try checkTable(header[0..header_bytes], options)).?;

    const buffer = try allocator.alignedAlloc(u8, .@"8", @intCast(t.words * 8));
    errdefer allocator.free(buffer);
    const segments = try allocator.alloc([]const u8, count);
    errdefer allocator.free(segments);
    try r.readSliceAll(buffer);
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
