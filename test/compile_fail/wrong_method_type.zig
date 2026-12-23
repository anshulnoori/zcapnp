//! expect: foo must be fn
//! A method that takes another method's `Call` would serve nothing.
const capnp = @import("capnp");
const t = @import("test_schema");
const rpc = capnp.rpc;

const Impl = struct {
    pub const partial = true;

    pub fn foo(_: *Impl, _: rpc.Call(t.TestInterface.Methods.bar)) rpc.Error!void {}
};

export fn serve() void {
    var impl: Impl = .{};
    _ = rpc.Server.of(t.TestInterface, &impl);
}
