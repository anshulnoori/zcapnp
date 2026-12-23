//! expect: release must be fn
//! A generic `release` would never be found as the hook.
const capnp = @import("capnp");
const t = @import("test_schema");

const Impl = struct {
    pub const partial = true;

    pub fn release(self: anytype) void {
        _ = self;
    }
};

export fn serve() void {
    var impl: Impl = .{};
    _ = capnp.rpc.Server.of(t.TestInterface, &impl);
}
