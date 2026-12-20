@0xa0b1c2d3e4f50617;

enum Color { red @0; green @1; blue @2; }

struct Inner {
  n @0 :Int32;
  label @1 :Text;
}

struct AllTypes {
  voidField @0 :Void;
  boolField @1 :Bool;
  int8Field @2 :Int8;
  int16Field @3 :Int16;
  int32Field @4 :Int32;
  int64Field @5 :Int64;
  uint8Field @6 :UInt8;
  uint16Field @7 :UInt16;
  uint32Field @8 :UInt32;
  uint64Field @9 :UInt64;
  float32Field @10 :Float32;
  float64Field @11 :Float64;
  textField @12 :Text;
  dataField @13 :Data;
  structField @14 :Inner;
  enumField @15 :Color;
  boolList @16 :List(Bool);
  int8List @17 :List(Int8);
  int16List @18 :List(Int16);
  int32List @19 :List(Int32);
  int64List @20 :List(Int64);
  uint64List @21 :List(UInt64);
  float32List @22 :List(Float32);
  float64List @23 :List(Float64);
  textList @24 :List(Text);
  dataList @25 :List(Data);
  structList @26 :List(Inner);
  enumList @27 :List(Color);
  voidList @28 :List(Void);
  nestedList @29 :List(List(Int32));
  anyField @30 :AnyPointer;
  self @31 :AllTypes;
}

struct Defaults {
  boolField @0 :Bool = true;
  int8Field @1 :Int8 = -123;
  int16Field @2 :Int16 = -12345;
  int32Field @3 :Int32 = -12345678;
  int64Field @4 :Int64 = -123456789012345;
  uint8Field @5 :UInt8 = 234;
  uint16Field @6 :UInt16 = 45678;
  uint32Field @7 :UInt32 = 3456789012;
  uint64Field @8 :UInt64 = 12345678901234567890;
  float32Field @9 :Float32 = 1234.5;
  float64Field @10 :Float64 = -123e45;
  textField @11 :Text = "foo\nbar \"q\"";
  dataField @12 :Data = 0x"de ad be ef";
  structField @13 :Inner = (n = 7, label = "seven");
  enumField @14 :Color = blue;
  int32List @15 :List(Int32) = [1, 2, 3];
  textList @16 :List(Text) = ["a", "bc"];
  structList @17 :List(Inner) = [(n = 1), (n = 2, label = "two")];
  nanField @18 :Float64 = nan;
  infField @19 :Float32 = -inf;
}

struct Groups {
  id @0 :UInt64;
  point :group { x @1 :Int32; y @2 :Int32 = 9; name @3 :Text; }
  shape :union {
    circle :group { radius @4 :Float64; }
    square @5 :Float32;
    none @6 :Void;
  }
  union {
    a @7 :Int16;
    b @8 :Text;
  }
}

const answer :Int32 = 42;
const greeting :Text = "hi";
const pi :Float64 = 3.14159;
const favorite :Color = green;
const origin :Inner = (n = 0, label = "origin");
const primes :List(UInt16) = [2, 3, 5, 7];
const blob :Data = 0x"0102";

struct Outer {
  struct Nested {
    enum Mode { on @0; off @1; }
    mode @0 :Mode = off;
  }
  nested @0 :Nested;
  keyword @1 :Int32;
  error @2 :Text;
  type @3 :UInt8;
}

struct Generic(T) {
  value @0 :T;
  count @1 :UInt32;
}

struct UsesGeneric {
  g @0 :Generic(Inner);
}
