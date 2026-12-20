@0xc5d1a3f2e4b69871;
struct Hlc { wall @0 :Int64; counter @1 :UInt32; device @2 :UInt64; }
enum ListStatus { current @0; planning @1; completed @2; dropped @3; paused @4; repeating @5; }
struct Change {
  stamp @0 :Hlc; origin @1 :UInt64; seq @2 :UInt64; mediaId @3 :Int64;
  union {
    status @4 :ListStatus;
    progress @5 :Int32;
    resume :group { episode @6 :Int32; position @7 :Float64; length @8 :Float64; }
    remove @9 :Void;
  }
}
struct Request { id @0 :UInt64; union { hello @1 :Text; snapshot @2 :Void; change @3 :Change; changesAfter @4 :UInt64; } }
struct Response { id @0 :UInt64; union { error @1 :Text; changes @2 :List(Change); ok @3 :Void; } }
