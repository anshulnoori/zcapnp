//! Cap'n Proto serialization for Zig.
//!
//! This is the library's only root file. Generated code imports it as the
//! module `capnp`.

const std = @import("std");
const layout = @import("layout.zig");
const framing = @import("serialize.zig");

/// Cap'n Proto RPC.
pub const rpc = @import("rpc.zig");

pub const Error = layout.Error;
pub const ElementSize = layout.ElementSize;
pub const ReaderOptions = layout.ReaderOptions;
pub const MessageReader = layout.MessageReader;
pub const MessageBuilder = layout.MessageBuilder;
pub const PointerReader = layout.PointerReader;
pub const PointerBuilder = layout.PointerBuilder;
pub const StructReader = layout.StructReader;
pub const StructBuilder = layout.StructBuilder;
pub const RawListReader = layout.ListReader;
pub const RawListBuilder = layout.ListBuilder;
pub const canonicalize = layout.canonicalize;
pub const CapTable = layout.CapTable;
pub const total_size = layout.total_size;

pub const Message = framing.Message;
pub const ReadError = framing.ReadError;
pub const read_message = framing.read_message;
pub const write_message = framing.write_message;
pub const write_segments = framing.write_segments;
pub const read_packed_message = framing.read_packed_message;
pub const write_packed_message = framing.write_packed_message;
pub const pack = framing.pack;
pub const unpack = framing.unpack;
pub const frame_size = framing.frame_size;
pub const parse_frame = framing.parse_frame;
pub const max_segments = framing.max_segments;

/// What a schema type is, for types that are not plain Zig scalars or enums.
pub const Kind = enum { @"struct", text, data, list, any_pointer, interface };

pub const Text = struct {
    pub const capnp_kind: Kind = .text;
};

pub const Data = struct {
    pub const capnp_kind: Kind = .data;
};

/// An untyped pointer: `AnyPointer` in a schema.
pub const AnyPointer = struct {
    pub const capnp_kind: Kind = .any_pointer;
    pub const Reader = PointerReader;
    pub const Builder = PointerBuilder;
};

/// The schema type `List(E)`. `E` is a Zig scalar (`void`, `bool`, `i8` to
/// `u64`, `f32`, `f64`), a generated enum or struct, `Text`, `Data`,
/// `AnyPointer`, or another `List`.
pub fn List(comptime E: type) type {
    return struct {
        pub const capnp_kind: Kind = .list;
        pub const Elem = E;
        pub const Reader = ListReader(E);
        pub const Builder = ListBuilder(E);
    };
}

fn kind_of(comptime E: type) ?Kind {
    return switch (@typeInfo(E)) {
        .@"struct" => if (@hasDecl(E, "capnp_kind"))
            E.capnp_kind
        else
            @compileError(@typeName(E) ++ " is not a Cap'n Proto type"),
        else => null,
    };
}

/// The wire element size of a list of `E`. Lists of structs report
/// `.inline_composite`.
pub fn element_size(comptime E: type) ElementSize {
    if (comptime kind_of(E)) |k| return if (k == .@"struct") .inline_composite else .pointer;
    return comptime switch (@typeInfo(E)) {
        .void => .void,
        .bool => .bit,
        .@"enum" => .two_bytes,
        .int, .float => switch (@bitSizeOf(E)) {
            8 => .byte,
            16 => .two_bytes,
            32 => .four_bytes,
            64 => .eight_bytes,
            else => @compileError("unsupported list element " ++ @typeName(E)),
        },
        else => @compileError("unsupported list element " ++ @typeName(E)),
    };
}

/// Reads a list of `E` from `p`.
pub fn read_list(comptime E: type, p: PointerReader, default: ?[]const u8) Error!ListReader(E) {
    return .{ .raw = try p.get_list(element_size(E), default) };
}

/// Starts a list of `n` elements of `E` at `p`.
pub fn init_list(comptime E: type, p: PointerBuilder, n: u32) Error!ListBuilder(E) {
    const es = comptime element_size(E);
    if (es == .inline_composite) {
        return .{ .raw = try p.init_struct_list(n, E.data_words, E.ptr_count) };
    }
    return .{ .raw = try p.init_list(es, n) };
}

/// Returns the list of `E` at `p`, a copy of `default` when `p` is null.
pub fn get_list(comptime E: type, p: PointerBuilder, default: ?[]const u8) Error!ListBuilder(E) {
    const es = comptime element_size(E);
    if (es == .inline_composite) {
        return .{ .raw = try p.get_list(es, E.data_words, E.ptr_count, default) };
    }
    return .{ .raw = try p.get_list(es, 0, 0, default) };
}

pub fn ListReader(comptime E: type) type {
    return struct {
        raw: layout.ListReader = .empty(element_size(E)),

        const Self = @This();
        pub const Elem = E;

        pub fn len(self: Self) u32 {
            return self.raw.len;
        }

        const Item = if (kind_of(E)) |k| switch (k) {
            .@"struct", .any_pointer => E.Reader,
            .text, .data => Error![]const u8,
            .list => Error!E.Reader,
            .interface => Error!E.Client,
        } else E;

        /// Element `i`, which must be less than `len()`.
        pub fn get(self: Self, i: u32) Item {
            if (comptime kind_of(E)) |k| switch (k) {
                .@"struct" => return .{ ._r = self.raw.get_struct(i) },
                .any_pointer => return self.raw.get_pointer(i),
                .text => return self.raw.get_pointer(i).get_text(""),
                .data => return self.raw.get_pointer(i).get_data(""),
                .list => return read_list(E.Elem, self.raw.get_pointer(i), null),
                .interface => return .{ .raw = try self.raw.get_pointer(i).get_capability() },
            };
            return switch (@typeInfo(E)) {
                .void => {},
                .bool => self.raw.read_bool(i),
                .@"enum" => @fromBackingInt(@intCast(self.raw.read_data(u16, i))),
                else => self.raw.read_data(E, i),
            };
        }
    };
}

pub fn ListBuilder(comptime E: type) type {
    return struct {
        raw: layout.ListBuilder,

        const Self = @This();
        pub const Elem = E;

        pub fn len(self: Self) u32 {
            return self.raw.len;
        }

        const Item = if (kind_of(E)) |k| switch (k) {
            .@"struct", .any_pointer => E.Builder,
            .text, .data => Error![]const u8,
            .list => Error!E.Builder,
            .interface => Error!E.Client,
        } else E;

        /// Element `i`. For structs and pointers this is a builder for it.
        pub fn get(self: Self, i: u32) Item {
            if (comptime kind_of(E)) |k| switch (k) {
                .@"struct" => return .{ ._b = self.raw.get_struct(i) },
                .any_pointer => return self.raw.get_pointer(i),
                .text => return self.raw.get_pointer(i).get_text(""),
                .data => return self.raw.get_pointer(i).get_data(""),
                .list => return get_list(E.Elem, self.raw.get_pointer(i), null),
                .interface => return .{ .raw = try self.raw.get_pointer(i).get_capability() },
            };
            return switch (@typeInfo(E)) {
                .void => {},
                .bool => self.raw.read_bool(i),
                .@"enum" => @fromBackingInt(@intCast(self.raw.read_data(u16, i))),
                else => self.raw.read_data(E, i),
            };
        }

        const SetArg = if (kind_of(E)) |k| switch (k) {
            .@"struct" => E.Reader,
            .any_pointer => @compileError("use get(i) to build pointer elements"),
            .text, .data => []const u8,
            .list => E.Reader,
            .interface => E.Client,
        } else E;

        const SetResult = if (kind_of(E) != null) Error!void else void;

        /// Sets element `i`. Structs, text, data, and lists are copied into
        /// the message; a struct is copied in place, at the list's size.
        pub fn set(self: Self, i: u32, value: SetArg) SetResult {
            if (comptime kind_of(E)) |k| switch (k) {
                .@"struct" => return self.raw.get_struct(i).copy_from(value._r),
                .text => return self.raw.get_pointer(i).set_text(value),
                .data => return self.raw.get_pointer(i).set_data(value),
                .list => return self.raw.get_pointer(i).set_list(value.raw),
                .interface => return self.raw.get_pointer(i).set_capability(value.raw),
                else => unreachable,
            };
            switch (@typeInfo(E)) {
                .void => {},
                .bool => self.raw.write_bool(i, value),
                .@"enum" => self.raw.write_data(u16, i, @backingInt(value)),
                else => self.raw.write_data(E, i, value),
            }
        }

        /// Starts element `i` as a list of `n` elements.
        pub fn init(self: Self, i: u32, n: u32) Error!E.Builder {
            comptime std.debug.assert(kind_of(E).? == .list);
            return init_list(E.Elem, self.raw.get_pointer(i), n);
        }
    };
}

/// Reads what `p` points to as `T`: a generated struct, `Text`, `Data`, or a
/// `List`. This is how to read an `AnyPointer` field.
pub fn read_as(comptime T: type, p: PointerReader) Error!ReaderOf(T) {
    return switch (comptime kind_of(T).?) {
        .@"struct" => .{ ._r = try p.get_struct(null) },
        .text => p.get_text(""),
        .data => p.get_data(""),
        .list => read_list(T.Elem, p, null),
        .any_pointer => p,
        .interface => .{ .raw = try p.get_capability() },
    };
}

/// Returns what `p` points to as `T`, as `read_as` does for builders.
pub fn get_as(comptime T: type, p: PointerBuilder) Error!BuilderOf(T) {
    return switch (comptime kind_of(T).?) {
        .@"struct" => .{ ._b = try p.get_struct(T.data_words, T.ptr_count, null) },
        .text => p.get_text(""),
        .data => p.get_data(""),
        .list => get_list(T.Elem, p, null),
        .any_pointer => p,
        .interface => .{ .raw = try p.get_capability() },
    };
}

/// Starts a struct of type `T` at `p`.
pub fn init_as(comptime T: type, p: PointerBuilder) Error!T.Builder {
    return .{ ._b = try p.init_struct(T.data_words, T.ptr_count) };
}

fn ReaderOf(comptime T: type) type {
    return switch (kind_of(T).?) {
        .text, .data => []const u8,
        .interface => T.Client,
        else => T.Reader,
    };
}

fn BuilderOf(comptime T: type) type {
    return switch (kind_of(T).?) {
        .text, .data => []const u8,
        .interface => T.Client,
        else => T.Builder,
    };
}

/// Reads a struct constant from its encoding, which the code generator
/// emitted and is trusted.
pub fn read_const_struct(comptime T: type, bytes: []const u8) T.Reader {
    return .{ ._r = (PointerReader{ .seg = bytes }).get_struct(null) catch unreachable };
}

/// Reads a list constant from its encoding, which the code generator emitted
/// and is trusted.
pub fn read_const_list(comptime E: type, bytes: []const u8) ListReader(E) {
    return read_list(E, .{ .seg = bytes }, null) catch unreachable;
}
