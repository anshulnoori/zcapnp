//! expect: release must be fn
//! A hook that takes an `Io` too would never run.
const std = @import("std");
const capnp = @import("capnp");
const t = @import("test_schema");

const Impl = struct {
    pub const partial = true;

    pub fn release(self: *Impl, io: std.Io) void {
        _ = self;
        _ = io;
    }
};

export fn serve() void {
    var impl: Impl = .{};
    _ = capnp.rpc.Server.of(t.TestInterface, &impl);
}
