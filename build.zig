const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const capnp = b.addModule("capnp", .{ .root_source_file = b.path("src/capnp.zig") });
    const exe = b.addExecutable(.{
        .name = "capnpc-zig",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/capnpc-zig/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "capnp", .module = capnp }},
        }),
    });
    b.installArtifact(exe);
}
