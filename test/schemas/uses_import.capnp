@0xb1c2d3e4f5061728;
using All = import "all.capnp";
struct Wrapper {
  inner @0 :All.Inner;
  color @1 :All.Color;
  colors @2 :List(All.Color);
}
