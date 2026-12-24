//! expect: expected type 'test.capnp.TestInterface.Client'
//! As C++'s `PromiseFulfiller<T>`, a resolver takes only a client of its
//! promise's interface.
const capnp = @import("capnp");
const t = @import("test_schema");

export fn resolve(vat: *capnp.rpc.Vat, other: *const t.TestCallOrder.Client) void {
    const p = capnp.rpc.new_promise(t.TestInterface.Client, vat) catch return;
    p.resolver.resolve(undefined, other.*);
}
