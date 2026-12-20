//! capnpc-zig: a `capnp compile` plugin that writes one `.zig` file per
//! schema file, `foo.capnp` becoming `foo.capnp.zig`.
//!
//!     capnp compile -o zig:out/dir foo.capnp
//!
//! The generated files import the runtime as the module `capnp`.

const std = @import("std");
const capnp = @import("capnp");
const schema = @import("schema.capnp.zig");
const Generator = @import("Generator.zig");

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const io = init.io;

    var in_buf: [64 * 1024]u8 = undefined;
    var stdin = std.Io.File.stdin().reader(io, &in_buf);
    // The request is trusted: it comes from the schema compiler.
    var msg = try capnp.read_message(arena, &stdin.interface, .{
        .traversal_limit_words = std.math.maxInt(u64),
        .nesting_limit = 1024,
    });
    const req = try msg.get_root(schema.CodeGeneratorRequest);

    var gen = try Generator.init(arena, req);
    const files = try req.get_requested_files();
    for (0..files.len()) |i| {
        const f = files.get(@intCast(i));
        const source = try gen.generate_file(f.get_id(), try f.get_filename());
        const path = std.mem.trimStart(u8, try f.get_filename(), "/");
        const name = try std.fmt.allocPrint(arena, "{s}.zig", .{path});
        if (std.fs.path.dirname(name)) |dir| try std.Io.Dir.cwd().createDirPath(io, dir);
        try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = name, .data = source });
    }
}
