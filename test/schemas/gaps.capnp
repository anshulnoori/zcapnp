@0xd6a1f3c3b2e4a59a;
# Schema features the other test schemas lack, for the generator tests.
struct NegZero {
  f32 @0 :Float32 = -0.0;
  f64 @1 :Float64 = -0.0;
}
struct Names {
  fooHTTPBar @0 :UInt8;
  parseURL @1 :UInt8;
}
interface Iface {}
struct CapUnion {
  union {
    n @0 :UInt8;
    cap @1 :Iface;
  }
}
const boolConst :Bool = true;
enum Color { red @0; green @1; }
struct Nested {
  outer :group {
    a @0 :UInt8;
    inner :group {
      color @1 :Color;
      flag @2 :Bool;
    }
  }
  u :union {
    n @3 :UInt8;
    d @4 :Data;
    l @5 :List(UInt8);
  }
}
# Two interfaces with a method of one name, and one that extends both,
# which C++ serves with an overload for each.
interface Closer { close @0 () -> (n :UInt8); }
interface Shutter { close @0 () -> (s :Text); open @1 () -> (); }
interface Door extends(Closer, Shutter) {}
# Two `release` methods, which an impl serves with one generic method.
interface Lease { release @0 () -> (n :UInt8); }
interface Loan { release @0 () -> (); }
interface Tenancy extends(Lease, Loan) {}
# A subinterface that declares a method its superclass has, which hides it.
interface Base { get @0 () -> (n :Int32); }
interface Derived extends(Base) { get @0 () -> (s :Text); }
interface MoreDerived extends(Derived) {}
# An interface reached by two paths, which the client names once.
interface Shared { shared @0 () -> (); }
interface Left extends(Shared) { left @0 () -> (); }
interface Right extends(Shared) { right @0 () -> (); }
interface Both extends(Left, Right) {}
# Constants named as the generator's own encoded values once were.
struct ClashInner { v @0 :UInt32; }
struct Clash {
  inner @0 :ClashInner = (v = 3);
  const defaultInner :UInt32 = 5;
  const box :ClashInner = (v = 4);
  const constBox :UInt32 = 6;
}
