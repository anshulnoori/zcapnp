@0xd1e2f30415263748;
enum Kind { a @0; b @1; }
struct Item { id @0 :UInt64; name @1 :Text; }
struct Record {
  id @0 :UInt64;
  name @1 :Text;
  items @2 :List(Item);
  kind @3 :Kind;
  union { x @4 :Int32; y @5 :Text; }
  small @6 :List(UInt32);
}
