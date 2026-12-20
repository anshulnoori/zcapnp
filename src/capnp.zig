//! Cap'n Proto serialization for Zig.
//!
//! This is the library's only root file. Generated code imports it as the
//! module `capnp`.

const std = @import("std");
const layout = @import("layout.zig");
const framing = @import("serialize.zig");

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
pub const totalSize = layout.totalSize;

pub const Message = framing.Message;
pub const ReadError = framing.ReadError;
pub const readMessage = framing.readMessage;
pub const writeMessage = framing.writeMessage;
pub const writeSegments = framing.writeSegments;
pub const readPackedMessage = framing.readPackedMessage;
pub const writePackedMessage = framing.writePackedMessage;
pub const pack = framing.pack;
pub const unpack = framing.unpack;
pub const frameSize = framing.frameSize;
pub const parseFrame = framing.parseFrame;
pub const max_segments = framing.max_segments;

/// What a schema type is, for types that are not plain Zig scalars or enums.
pub const Kind = enum { @"struct", text, data, list, any_pointer };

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

fn kindOf(comptime E: type) ?Kind {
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
pub fn elementSize(comptime E: type) ElementSize {
    if (comptime kindOf(E)) |k| return if (k == .@"struct") .inline_composite else .pointer;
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
pub fn readList(comptime E: type, p: PointerReader, default: ?[]const u8) Error!ListReader(E) {
    return .{ .raw = try p.getList(elementSize(E), default) };
}

/// Starts a list of `n` elements of `E` at `p`.
pub fn initList(comptime E: type, p: PointerBuilder, n: u32) Error!ListBuilder(E) {
    const es = comptime elementSize(E);
    if (es == .inline_composite) {
        return .{ .raw = try p.initStructList(n, E.data_words, E.ptr_count) };
    }
    return .{ .raw = try p.initList(es, n) };
}

/// Returns the list of `E` at `p`, a copy of `default` when `p` is null.
pub fn getList(comptime E: type, p: PointerBuilder, default: ?[]const u8) Error!ListBuilder(E) {
    const es = comptime elementSize(E);
    if (es == .inline_composite) {
        return .{ .raw = try p.getList(es, E.data_words, E.ptr_count, default) };
    }
    return .{ .raw = try p.getList(es, 0, 0, default) };
}

pub fn ListReader(comptime E: type) type {
    return struct {
        raw: layout.ListReader = .{},

        const Self = @This();
        pub const Elem = E;

        pub fn len(self: Self) u32 {
            return self.raw.len;
        }

        const Item = if (kindOf(E)) |k| switch (k) {
            .@"struct", .any_pointer => E.Reader,
            .text, .data => Error![]const u8,
            .list => Error!E.Reader,
        } else E;

        /// Element `i`, which must be less than `len()`.
        pub fn get(self: Self, i: u32) Item {
            if (comptime kindOf(E)) |k| switch (k) {
                .@"struct" => return .{ ._r = self.raw.getStruct(i) },
                .any_pointer => return self.raw.getPointer(i),
                .text => return self.raw.getPointer(i).getText(""),
                .data => return self.raw.getPointer(i).getData(""),
                .list => return readList(E.Elem, self.raw.getPointer(i), null),
            };
            return switch (@typeInfo(E)) {
                .void => {},
                .bool => self.raw.readBool(i),
                .@"enum" => @fromBackingInt(@intCast(self.raw.readData(u16, i))),
                else => self.raw.readData(E, i),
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

        const Item = if (kindOf(E)) |k| switch (k) {
            .@"struct", .any_pointer => E.Builder,
            .text, .data => Error![]const u8,
            .list => Error!E.Builder,
        } else E;

        /// Element `i`. For structs and pointers this is a builder for it.
        pub fn get(self: Self, i: u32) Item {
            if (comptime kindOf(E)) |k| switch (k) {
                .@"struct" => return .{ ._b = self.raw.getStruct(i) },
                .any_pointer => return self.raw.getPointer(i),
                .text => return self.raw.getPointer(i).getText(""),
                .data => return self.raw.getPointer(i).getData(""),
                .list => return getList(E.Elem, self.raw.getPointer(i), null),
            };
            return switch (@typeInfo(E)) {
                .void => {},
                .bool => self.raw.readBool(i),
                .@"enum" => @fromBackingInt(@intCast(self.raw.readData(u16, i))),
                else => self.raw.readData(E, i),
            };
        }

        const SetArg = if (kindOf(E)) |k| switch (k) {
            .@"struct", .any_pointer => @compileError("use get(i) to build struct elements"),
            .text, .data => []const u8,
            .list => E.Reader,
        } else E;

        const SetResult = if (kindOf(E) != null) Error!void else void;

        /// Sets element `i`. Text, data, and lists are copied into the message.
        pub fn set(self: Self, i: u32, value: SetArg) SetResult {
            if (comptime kindOf(E)) |k| switch (k) {
                .text => return self.raw.getPointer(i).setText(value),
                .data => return self.raw.getPointer(i).setData(value),
                .list => return self.raw.getPointer(i).setList(value.raw),
                else => unreachable,
            };
            switch (@typeInfo(E)) {
                .void => {},
                .bool => self.raw.writeBool(i, value),
                .@"enum" => self.raw.writeData(u16, i, @backingInt(value)),
                else => self.raw.writeData(E, i, value),
            }
        }

        /// Starts element `i` as a list of `n` elements.
        pub fn init(self: Self, i: u32, n: u32) Error!E.Builder {
            comptime std.debug.assert(kindOf(E).? == .list);
            return initList(E.Elem, self.raw.getPointer(i), n);
        }
    };
}

/// Reads what `p` points to as `T`: a generated struct, `Text`, `Data`, or a
/// `List`. This is how to read an `AnyPointer` field.
pub fn readAs(comptime T: type, p: PointerReader) Error!ReaderOf(T) {
    return switch (comptime kindOf(T).?) {
        .@"struct" => .{ ._r = try p.getStruct(null) },
        .text => p.getText(""),
        .data => p.getData(""),
        .list => readList(T.Elem, p, null),
        .any_pointer => p,
    };
}

/// Returns what `p` points to as `T`, as `readAs` does for builders.
pub fn getAs(comptime T: type, p: PointerBuilder) Error!BuilderOf(T) {
    return switch (comptime kindOf(T).?) {
        .@"struct" => .{ ._b = try p.getStruct(T.data_words, T.ptr_count, null) },
        .text => p.getText(""),
        .data => p.getData(""),
        .list => getList(T.Elem, p, null),
        .any_pointer => p,
    };
}

/// Starts a struct of type `T` at `p`.
pub fn initAs(comptime T: type, p: PointerBuilder) Error!T.Builder {
    return .{ ._b = try p.initStruct(T.data_words, T.ptr_count) };
}

fn ReaderOf(comptime T: type) type {
    return switch (kindOf(T).?) {
        .text, .data => []const u8,
        else => T.Reader,
    };
}

fn BuilderOf(comptime T: type) type {
    return switch (kindOf(T).?) {
        .text, .data => []const u8,
        else => T.Builder,
    };
}

/// Reads a struct constant from its encoding, which the code generator
/// emitted and is trusted.
pub fn readConstStruct(comptime T: type, bytes: []const u8) T.Reader {
    return .{ ._r = (PointerReader{ .seg = bytes }).getStruct(null) catch unreachable };
}

/// Reads a list constant from its encoding, which the code generator emitted
/// and is trusted.
pub fn readConstList(comptime E: type, bytes: []const u8) ListReader(E) {
    return readList(E, .{ .seg = bytes }, null) catch unreachable;
}
