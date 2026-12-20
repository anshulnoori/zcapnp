@0xe1f2031425364758;
enum Kind { a @0; b @1; c @2; }
struct Item { id @0 :UInt64; name @1 :Text; price @2 :Float64 = 1.5; tags @3 :List(Text); }
struct Record {
  id @0 :UInt64;
  name @1 :Text;
  items @2 :List(Item);
  kind @3 :Kind;
  union { x @4 :Int32; y @5 :Text; z @8 :Item; }
  small @6 :List(UInt32);
  added @7 :UInt32 = 77;
  extra @9 :Item;
  note @10 :Text = "default note";
}
