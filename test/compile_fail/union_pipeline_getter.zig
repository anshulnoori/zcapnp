//! expect: no field or member function named 'get_cap'
//! As in C++, a pipeline has no getter for a union member, which may not be
//! the one the results hold.
const gaps = @import("gaps");

export fn pipeline(p: *const gaps.CapUnion.Pipeline) void {
    _ = p.get_cap(undefined) catch {};
}
