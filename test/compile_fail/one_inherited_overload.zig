//! expect: serves another `close`
//! An impl that is not partial serves `Shutter`'s `close` but not
//! `Closer`'s, which `Door` inherits too: as any missing method, a
//! compile error.
const capnp = @import("capnp");
const gaps = @import("gaps");

const Impl = struct {
    pub fn close(_: *Impl, call: capnp.rpc.Call(gaps.Shutter.Methods.close)) capnp.rpc.Error!void {
        _ = call;
    }

    pub fn open(_: *Impl, call: capnp.rpc.Call(gaps.Shutter.Methods.open)) capnp.rpc.Error!void {
        _ = call;
    }
};

export fn serve() void {
    var impl: Impl = .{};
    _ = capnp.rpc.Server.of(gaps.Door, &impl);
}
