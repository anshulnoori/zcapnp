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
