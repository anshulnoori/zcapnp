# zcapnp

Cap'n Proto serialization for Zig 0.17.1, in pure Zig with no C dependencies.

It has zero-copy readers, builders that allocate from your allocator, standard
stream framing over `std.Io`, read limits for untrusted input, and
`capnpc-zig`, a `capnp compile` plugin that writes plain `.zig` files. It
reads and writes the C++ reference implementation's test message byte for
byte.

Not yet: RPC, the dynamic (reflection) API, JSON.

## Using it without build.zig

The library is one module whose root is `src/capnp.zig`. Generated files
import it as `capnp`:

```sh
zig build-exe --dep capnp --dep schema -Mmain=src/main.zig \
  -Mcapnp=zcapnp/src/capnp.zig \
  --dep capnp -Mschema=gen/ani.capnp.zig
```

When generated files import each other, put them in one module: give that
module a root file next to them that imports each one. A `.zig` file can
belong to only one module.

With `build.zig`, depend on this package and use its `capnp` module and
`capnpc-zig` artifact.

## Generating code

Build the plugin, then run the reference schema compiler with it:

```sh
zig build-exe -OReleaseSafe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig
capnp compile -I"$CAPNP_INCLUDE" --src-prefix=schemas -o./capnpc-zig:gen schemas/ani.capnp
```

This writes `gen/ani.capnp.zig`. `capnpc-zig` reads the request on stdin and
writes into its working directory, which `capnp compile` sets to the
directory after the colon.

## The generated API

For `struct Change` the plugin writes `Change.Reader`, `Change.Builder`, and
`Change.Which` for its union. Every name the schema writes in camelCase
becomes snake_case: field `fooBar` reads with `get_foo_bar()`, enumerant
`fooBar` is `.foo_bar`, and constant `fooBar` is `foo_bar`. Scalars read with
`get_x()`; pointers read with `get_x()` returning an error union, and
`has_x()`. Builders add `set_x`, `init_x`, and for structs and lists
`set_x(reader)`, which deep-copies. Groups are `get_x()` and `init_x()`.
Enums are non-exhaustive `enum(u16)`, so values from a newer schema read as
their number.

```zig
const capnp = @import("capnp");
const ani = @import("schema");

// Write
var mb = capnp.MessageBuilder.init(allocator);
defer mb.deinit();
const req = try mb.init_root(ani.Request);
req.set_id(1);
try req.set_hello("ani-tui 0.4");
try capnp.write_message(writer, &mb); // then writer.flush()

// Read
var msg = try capnp.read_message(allocator, reader, .{});
defer msg.deinit();
const r = try msg.get_root(ani.Request);
switch (r.which()) {
    .hello => std.debug.print("{s}\n", .{try r.get_hello()}),
    .change => handle(try r.get_change()),
    else => {}, // includes members added by newer versions
}
```

`read_message` takes any `*std.Io.Reader` and reads one framed message, however
the stream delivers it. `write_packed_message` and `read_packed_message` do the
same in the packed encoding, which drops zero bytes. For non-blocking sockets, `frame_size` says how many
bytes a message needs, and `parse_frame` reads one in place from a buffer.

`canonicalize` encodes a value in canonical form, the one encoding equal
values share, for hashing or signing; `MessageReader.is_canonical` checks
that a message is already in it. `total_size` gives the words a value takes.

## Untrusted input

Readers check every pointer against its segment and fail with an error
instead of reading out of bounds. `ReaderOptions` sets two limits: the
traversal limit (default 64 MiB of reads, counting repeated reads of shared
objects) and the nesting limit (default 64). `read_message` refuses segment
tables over 512 segments or larger than the traversal limit before allocating.

## Testing

`test/run.sh` needs `zig` and `capnp` on `PATH`. It regenerates the
generator's own bindings and checks they are unchanged, runs the tests, has
the C++ `capnp decode` read messages this library wrote, and builds a static
musl binary. `test/conformance` holds capnproto v1.1.0's `test.capnp` and test
messages, under their MIT license.

## License

MIT
