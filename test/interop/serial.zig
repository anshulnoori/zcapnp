//! Writes or reads test.capnp's TestAllTypes, filled as the C++ reference's
//! initTestMessage fills it, for test/interop/go.sh to check against Go.
//!
//!     serial write FILE          the message, framed
//!     serial write-packed FILE   the same, packed
//!     serial read FILE           reads a framed message and checks every
//!                                field, as checkTestMessage does
//!     serial read-packed FILE    the same, packed
//!     serial canonical IN OUT    writes the canonical form of framed IN
//!
//! It reuses test/conformance.zig's init and check functions, so go.sh
//! builds it in a directory next to copies of test/*.zig and the generated
//! gen/test.capnp.zig, as conformance.zig imports them by path.

const std = @import("std");
const capnp = @import("capnp");
const conformance = @import("conformance.zig");
const t = @import("gen/test.capnp.zig");

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const gpa = init.gpa;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 3 and args.len != 4) return usage();
    const mode = args[1];
    const path = args[2];
    const cwd = std.Io.Dir.cwd();
    if (std.mem.eql(u8, mode, "write") or std.mem.eql(u8, mode, "write-packed")) {
        var mb: capnp.MessageBuilder = try .init(gpa);
        defer mb.deinit();
        try conformance.init_test_message(try mb.init_root(t.TestAllTypes));
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        if (std.mem.eql(u8, mode, "write")) {
            try capnp.write_message(&out.writer, &mb);
        } else {
            try capnp.write_packed_message(&out.writer, &mb);
        }
        return cwd.writeFile(io, .{ .sub_path = path, .data = out.written() });
    }
    if (std.mem.eql(u8, mode, "read") or std.mem.eql(u8, mode, "read-packed")) {
        var msg = try read(io, gpa, path, std.mem.eql(u8, mode, "read-packed"));
        defer msg.deinit();
        try conformance.check_test_message(try msg.get_root(t.TestAllTypes));
        return;
    }
    if (std.mem.eql(u8, mode, "canonical") and args.len == 4) {
        var msg = try read(io, gpa, path, false);
        defer msg.deinit();
        const out = try capnp.canonicalize(gpa, msg.reader.root());
        defer gpa.free(out);
        return cwd.writeFile(io, .{ .sub_path = args[3], .data = out });
    }
    return usage();
}

fn read(io: std.Io, gpa: std.mem.Allocator, path: []const u8, is_packed: bool) !capnp.Message {
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, gpa, .limited(1 << 20));
    defer gpa.free(bytes);
    var r: std.Io.Reader = .fixed(bytes);
    if (is_packed) return capnp.read_packed_message(gpa, &r, .{});
    return capnp.read_message(gpa, &r, .{});
}

fn usage() error{Usage} {
    std.debug.print("usage: serial (write|write-packed|read|read-packed) FILE\n" ++
        "       serial canonical IN OUT\n", .{});
    return error.Usage;
}
