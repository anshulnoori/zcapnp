//! Cap'n Proto RPC, Level 1: two-party calls, promise pipelining, and
//! capabilities passed in both directions.
//!
//! A `Vat` owns every table, message slot, and client of the capabilities it
//! hosts or holds. One actor runs it: `IoDriver.run` on a `std.Io`, or the
//! io_uring driver on Linux. Any task may hold clients, send requests, and
//! wait for results; those operations hand work to the actor through a
//! bounded inbox and never touch its tables.

const std = @import("std");
const assert = std.debug.assert;
const layout = @import("layout.zig");
const capnp = @import("capnp.zig");

pub const Vat = @import("rpc/Vat.zig");
pub const wire = @import("rpc/rpc.capnp.zig");
pub const IoDriver = @import("rpc/IoDriver.zig");
pub const websocket = @import("rpc/websocket.zig");
/// What a connection runs over, for either driver's `attach_over`.
pub const Transport = @import("rpc/transport.zig").Transport;
pub const UringDriver = if (@import("builtin").os.tag == .linux)
    @import("rpc/UringDriver.zig")
else
    void;

pub const Options = Vat.Options;
// What `Options.on_session` takes and is told, and what `Vat.metrics` and
// `Vat.session_usage` report: see their docs in `Vat`.
pub const SessionHook = Vat.SessionHook;
pub const SessionEvent = Vat.SessionEvent;
pub const Side = Vat.Side;
pub const Metrics = Vat.Metrics;
pub const SessionUsage = Vat.SessionUsage;
/// `std.Io`, for generated code, which imports only `capnp`.
pub const Io = std.Io;
pub const Failure = Vat.Failure;

pub const Error = layout.Error || Io.Cancelable || error{
    /// The call failed on the side that ran it.
    Failed,
    /// The callee was out of resources, or a table of this vat was full.
    Overloaded,
    /// The connection the call depended on is gone.
    Disconnected,
    /// The callee does not implement the method.
    Unimplemented,
    /// The client is null, which every call fails on.
    NullCapability,
    /// The vat is shutting down.
    Closed,
};

/// Turns off Nagle's algorithm on a TCP stream, so a small frame is sent at
/// once instead of waiting for the peer to acknowledge the last one. Does
/// nothing on other sockets, such as Unix sockets, which refuse the option.
pub fn no_delay(stream: Io.net.Stream) void {
    if (@import("builtin").os.tag == .windows) return;
    const on: c_int = 1;
    std.posix.setsockopt(
        stream.socket.handle,
        std.posix.IPPROTO.TCP,
        std.posix.TCP.NODELAY,
        std.mem.asBytes(&on),
    ) catch {};
}

/// A reference to a capability. Each copy that is kept must be balanced:
/// `dup` adds a reference and `release` drops one. Clients read from a
/// message belong to that message and stay valid while it does. A client
/// belongs to its vat: messages and promises of another vat refuse it. To
/// pass a capability on to another vat, serve a forwarder in that vat.
pub const Client = struct {
    vat: ?*Vat = null,
    index: u32 = 0,
    generation: u32 = 0,

    pub fn is_null(self: Client) bool {
        return self.vat == null;
    }

    pub fn dup(self: Client) Client {
        const vat = self.vat orelse return self;
        vat.client_dup(self);
        return self;
    }

    pub fn release(self: Client, io: Io) void {
        const vat = self.vat orelse return;
        vat.client_release(io, self);
    }

    /// The server in this program this client leads to, once it resolves
    /// and every call made through it before has been delivered, or null
    /// when it leads to a peer or is broken. As `CapabilityServerSet`
    /// does in C++, compare the result's `ptr` with servers you own.
    /// Waiting can be canceled. Fails with `Overloaded` while
    /// `(sessions_max + 1) * calls_max` others wait. From a server method,
    /// it answers at once, and fails with `Overloaded` where it would wait.
    pub fn local_server(self: Client, io: Io) Error!?Server {
        const vat = self.vat orelse return null;
        return vat.local_server(io, self);
    }

    /// Starts a call of method `M` on this client.
    pub fn request(self: Client, io: Io, comptime M: type) Error!Request(M) {
        const vat = self.vat orelse return error.NullCapability;
        return .{ .raw = try vat.request_start(io, self, M.interface_id, M.id) };
    }
};

/// Resolves a promise capability of type `C` made by `new_promise`. Call
/// `resolve` or `reject` once: the promise keeps the first resolution, and
/// later calls do nothing.
pub fn Resolver(comptime C: type) type {
    return struct {
        node: Client,

        /// Calls to the promise go to `to` from now on. The caller keeps
        /// its own reference to `to`.
        pub fn resolve(self: @This(), io: Io, to: C) void {
            // A client of another vat is none of this vat's capabilities.
            if (to.raw.vat != null and to.raw.vat != self.node.vat) {
                return self.reject(io, .init(.failed, "capability of another vat"));
            }
            self.node.vat.?.promise_resolve(io, self.node, to.raw.dup());
        }

        /// Calls to the promise fail with `failure` from now on.
        /// When no capability is free to carry `failure`, the promise breaks
        /// with a generic one instead.
        pub fn reject(self: @This(), io: Io, failure: Failure) void {
            const vat = self.node.vat.?;
            vat.promise_resolve(io, self.node, vat.broken_client(failure) catch .{});
        }
    };
}

/// A promise capability of type `C`, a generated client type, that this
/// program resolves later, and its resolver. Calls made to it before it
/// resolves wait, and then go to its resolution in order.
pub fn new_promise(comptime C: type, vat: *Vat) Error!struct { client: C, resolver: Resolver(C) } {
    const node = try vat.promise_client();
    return .{ .client = .{ .raw = node }, .resolver = .{ .node = node } };
}

/// A client of `Interface`, a generated interface type, served by `impl` in
/// this vat, as `Server.of(Interface, impl)` serves it.
pub fn local(comptime Interface: type, vat: *Vat, io: Io, impl: anytype) Error!Interface.Client {
    return .{ .raw = try vat.local_client(io, Server.of(Interface, impl)) };
}

/// What generated server code implements: one function that dispatches a
/// call, and an optional hook run when the last reference goes away. Each
/// `local_client` makes a client of its own, whose hook runs once its last
/// reference goes: to hand one server out many times, `dup` one client. The
/// hook runs on the vat's actor, under the rules of a server method. It
/// does not run for a server the vat still holds when it ends: one given
/// as `Options.bootstrap` or to `set_bootstrap`, or released after
/// `shutdown`. Free such a server after `deinit`.
pub const Server = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        dispatch: *const fn (ptr: *anyopaque, ctx: *CallContext) Error!void,
        release: ?*const fn (ptr: *anyopaque) void = null,
    };

    /// The server for `impl`, a pointer to a struct with a method for each
    /// method of `Interface` and its superclasses, named as each one's
    /// generated client names them. A struct that declares `pub const partial = true;`
    /// may leave methods out; calls to them fail as unimplemented. Of two
    /// inherited methods with one name, a function that takes one's `Call`
    /// serves only it, which leaves the other out, as only a partial impl
    /// may; a generic one (`call: anytype`) serves both, told apart by
    /// `@TypeOf(call).Method`, as a C++ server overrides each overload.
    /// A `pub fn release(self: *Impl) void`, or `*const Impl`, runs once the
    /// last client is released; a schema method named `release` or
    /// `partial` is a method, not the hook or the flag, and any other
    /// `release` is a compile error. Methods and the hook must be `pub`:
    /// `Server.of` cannot see a hook that is not, which then never runs.
    pub fn of(comptime Interface: type, impl: anytype) Server {
        const Impl = @typeInfo(@TypeOf(impl)).pointer.child;
        const S = struct {
            fn dispatch(ptr: *anyopaque, ctx: *CallContext) Error!void {
                const self: *Impl = @ptrCast(@alignCast(ptr));
                inline for (comptime interfaces_of(Interface)) |I| {
                    if (ctx.interface_id == I.type_id) return dispatch_method(I, Impl, self, ctx);
                }
                return error.Unimplemented;
            }
            fn release(ptr: *anyopaque) void {
                const self: *Impl = @ptrCast(@alignCast(ptr));
                self.release();
            }
        };
        comptime check_impl(Interface, Impl);
        const vtable = comptime &VTable{
            .dispatch = S.dispatch,
            .release = if (has_release_hook(Interface, Impl)) S.release else null,
        };
        return .{ .ptr = impl, .vtable = vtable };
    }
};

/// A `release` that takes only the impl is the hook, and one that takes a
/// `Call`, or a generic one where `Interface` has a `release` method, is a
/// method. Any other is a compile error, as is a hook that does
/// not take the impl by pointer and return `void`: a hook on a copy, one
/// that takes more, or one that returns an error, would go unnoticed.
fn has_release_hook(comptime Interface: type, comptime Impl: type) bool {
    if (!@hasDecl(Impl, "release")) return false;
    const info = @typeInfo(@TypeOf(Impl.release));
    if (info != .@"fn") return false;
    const message = @typeName(Impl) ++ ".release must be fn (*" ++ @typeName(Impl) ++ ") void";
    const params = info.@"fn".param_types;
    if (params.len == 2) {
        if (params[1]) |P| {
            if (@typeInfo(P) == .@"struct" and @hasDecl(P, "Method") and P == Call(P.Method)) {
                return false;
            }
        } else if (has_method(Interface, "release")) {
            // A generic method serving each `release` the interface has.
            return false;
        }
    }
    if (params.len != 1) @compileError(message);
    // A generic one would go unnoticed too.
    const Self = params[0] orelse @compileError(message);
    if (Self != *Impl and Self != *const Impl and Self != Impl) return false;
    if (Self == Impl or info.@"fn".return_type != void) @compileError(message);
    return true;
}

/// Whether `Interface` has or inherits a method named `name`.
fn has_method(comptime Interface: type, comptime name: []const u8) bool {
    for (interfaces_of(Interface)) |I| for (I.methods) |M| {
        if (std.mem.eql(u8, M.name, name)) return true;
    };
    return false;
}

/// Whether `M` is a `-> stream` method: capnpc-zig marks those.
fn is_stream(comptime M: type) bool {
    return @hasDecl(M, "is_stream") and M.is_stream;
}

/// `Interface` and every interface it extends, each once.
fn interfaces_of(comptime Interface: type) []const type {
    comptime {
        var list: []const type = &.{Interface};
        for (Interface.superclasses) |S| {
            for (interfaces_of(S)) |I| {
                if (std.mem.findScalar(type, list, I) == null) list = list ++ .{I};
            }
        }
        return list;
    }
}

/// Whether `Impl` serves method `M`: with a function of its name that takes
/// its `Call`, or a generic one, which serves each method of that name an
/// interface inherits, as a C++ server overrides each overload.
fn serves(comptime Impl: type, comptime M: type) bool {
    if (!@hasDecl(Impl, M.name)) return false;
    const F = @TypeOf(@field(Impl, M.name));
    if (F == fn (*Impl, Call(M)) Error!void) return true;
    const info = @typeInfo(F);
    return info == .@"fn" and info.@"fn".is_generic;
}

/// Whether `Impl` serves another method of `M`'s name that `Interface`
/// inherits. `M` is then unimplemented, as a C++ overload not overridden,
/// which only a partial impl may leave.
fn serves_other(comptime Interface: type, comptime Impl: type, comptime M: type) bool {
    for (interfaces_of(Interface)) |I| for (I.methods) |N| {
        if (N != M and std.mem.eql(u8, N.name, M.name) and serves(Impl, N)) return true;
    };
    return false;
}

fn check_impl(comptime Interface: type, comptime Impl: type) void {
    const partial = @hasDecl(Impl, "partial") and @TypeOf(Impl.partial) == bool and Impl.partial;
    for (interfaces_of(Interface)) |I| for (I.methods) |M| {
        if (!@hasDecl(Impl, M.name)) {
            if (partial) continue;
            @compileError(@typeName(Impl) ++ " lacks method `" ++ M.name ++ "` of " ++
                @typeName(I) ++ " (is it `pub`?); add it, or declare `pub const partial = true;`");
        }
        if (serves(Impl, M)) continue;
        if (serves_other(Interface, Impl, M)) {
            if (partial) continue;
            @compileError(@typeName(Impl) ++ "." ++ M.name ++ " serves another `" ++
                M.name ++ "`, not " ++ @typeName(I) ++
                "'s; serve both with one generic function (`call: anytype`), " ++
                "or declare `pub const partial = true;`");
        }
        // `Error`'s whole set, spelled out, would be hundreds of characters.
        @compileError(@typeName(Impl) ++ "." ++ M.name ++ " must be fn (*" ++ @typeName(Impl) ++
            ", rpc.Call(" ++ @typeName(M) ++ ")) rpc.Error!void");
    };
}

fn dispatch_method(
    comptime I: type,
    comptime Impl: type,
    self: *Impl,
    ctx: *CallContext,
) Error!void {
    const count = I.methods.len;
    if (count == 0) return error.Unimplemented;
    switch (ctx.method_id) {
        inline 0...count - 1 => |id| {
            const M = I.methods[id];
            comptime assert(M.id == id);
            if (comptime !serves(Impl, M)) return error.Unimplemented;
            ctx.stream = comptime is_stream(M);
            return @field(Impl, M.name)(self, Call(M){ .ctx = ctx, .promise = ctx.promise });
        },
        else => return error.Unimplemented,
    }
}

/// A call being built. `params` writes the parameters; `send` starts the
/// call, and `deinit` discards it unsent. `send_stream` and `tail_call`
/// always take the request, and `send` takes it when it succeeds, so
/// `defer request.deinit(io)` after building one is always right. A second
/// send is a bug that safe builds catch.
pub fn Request(comptime M: type) type {
    return struct {
        raw: Vat.RawRequest,

        const Self = @This();
        pub const Method = M;

        /// The slot of a request that was sent or discarded.
        const taken = std.math.maxInt(u32);

        fn take(self: *Self) Vat.RawRequest {
            assert(self.raw.slot != taken);
            const raw = self.raw;
            self.raw.slot = taken;
            return raw;
        }

        /// Valid until `send` or `deinit`.
        pub fn params(self: Self) Error!M.Params.Builder {
            assert(self.raw.slot != taken); // Used after send or deinit.
            return capnp.get_as(M.Params, try self.raw.content());
        }

        /// Sets the parameters to a deep copy of `value`, as forwarding a
        /// call's parameters needs.
        pub fn set_params(self: Self, value: M.Params.Reader) Error!void {
            assert(self.raw.slot != taken); // Used after send or deinit.
            return (try self.raw.content()).set_struct(value._r);
        }

        /// Sends the call. When it fails, the request is still the
        /// caller's to `deinit`, as before it was sent. Inside a server
        /// method it fails with `Overloaded` once the vat has no promise
        /// free, where waiting for one would wait for the method itself.
        pub fn send(self: *Self, io: Io) Error!Promise(M) {
            assert(self.raw.slot != taken);
            const promise: Promise(M) = .{ .raw = try self.raw.send(io) };
            self.raw.slot = taken;
            return promise;
        }

        /// Sends a call to a `-> stream` method and returns once there is
        /// room for more: when the calls in flight through the capability
        /// fit its window, or, for a server in this vat, when the call ends.
        /// The call goes on if the sender is canceled meanwhile. Fails when
        /// the call failed, or an earlier stream call through the same
        /// capability did. Unlike `send`, it takes the request even when
        /// it fails, which does not say whether the call went. Inside a
        /// server method it returns once the call is queued, without the
        /// window, and fails `Overloaded` once slots run out: a method
        /// that forwards stream calls should end with a tail call.
        pub fn send_stream(self: *Self, io: Io) Error!void {
            if (comptime !is_stream(M)) {
                @compileError(M.name ++ " is not a `-> stream` method; use `send`");
            }
            return self.take().send_stream(io);
        }

        /// Discards the request unless it was sent; a second `deinit` does
        /// nothing.
        pub fn deinit(self: *Self, io: Io) void {
            if (self.raw.slot == taken) return;
            self.take().discard(io);
        }
    };
}

/// The eventual result of a call. Drop it with `deinit`, which cancels the
/// call when it has not returned yet.
pub fn Promise(comptime M: type) type {
    return struct {
        raw: Vat.RawPromise,

        const Self = @This();
        pub const Method = M;

        /// Waits for the call to return. The response stays valid, and may
        /// move, until `deinit`. Panics inside a server method, which runs
        /// on the actor that would end the wait.
        pub fn wait(self: *Self, io: Io) Error!Response(M) {
            assert(self.raw.handle.index != dropped); // Used after deinit.
            return .{ .raw = try self.raw.wait(io) };
        }

        /// Pipelined access to the results: calls on capabilities reached
        /// through it go to the callee without waiting for the return. It
        /// borrows the promise: take clients from it before `deinit`.
        /// Clients taken from it stay valid after that, until released.
        pub fn pipeline(self: *Self) M.Results.Pipeline {
            assert(self.raw.handle.index != dropped); // Used after deinit.
            return .{ .raw = .{ .vat = self.raw.vat, .promise = self.raw.handle } };
        }

        /// The exception's reason when the call failed.
        pub fn failure(self: *const Self) ?*const Failure {
            assert(self.raw.handle.index != dropped); // Used after deinit.
            return self.raw.failure();
        }

        /// A second `deinit` of the same handle does nothing. Copies of a
        /// promise are separate handles: drop it through one of them only.
        pub fn deinit(self: *Self, io: Io) void {
            if (self.raw.handle.index == dropped) return;
            self.raw.deinit(io);
            self.raw.handle.index = dropped;
        }

        const dropped = std.math.maxInt(u32);
    };
}

pub fn Response(comptime M: type) type {
    return struct {
        raw: Vat.RawResponse,

        pub const Method = M;

        pub fn results(self: @This()) Error!M.Results.Reader {
            return capnp.read_as(M.Results, try self.raw.content());
        }
    };
}

/// A path into a promised struct, for pipelined calls.
pub const Pipeline = struct {
    vat: *Vat,
    promise: Vat.Handle,
    ops: Vat.Ops = .{},
    /// The path went past `Vat.pipeline_ops_max` fields.
    too_long: bool = false,

    /// The struct or capability in pointer field `index`.
    pub fn field(self: Pipeline, index: u16) Pipeline {
        var p = self;
        if (p.ops.count < Vat.pipeline_ops_max) p.ops.push(index) else p.too_long = true;
        return p;
    }

    /// A client for the capability at the end of the path. Release it.
    /// Fails with `error.Overloaded` for a path past the limit.
    pub fn client(self: Pipeline, io: Io) Error!Client {
        if (self.too_long) return error.Overloaded;
        return self.vat.pipeline_client(io, self.promise, self.ops);
    }
};

/// What a server method sees of the call it handles.
pub const CallContext = Vat.CallContext;

/// What a server method gets of its call. Valid only while the method
/// runs, on the actor: hand a task the `Deferred` from `defer_return`,
/// never the `Call`, which safe builds check.
pub fn Call(comptime M: type) type {
    return struct {
        ctx: *CallContext,
        /// The call's own promise: a `Call` kept past its method and used
        /// in a later one sees that method's context at the same address.
        promise: Vat.Handle,

        const Self = @This();
        pub const Method = M;

        /// Whether this call's method runs, on this thread: a `Call` is
        /// valid only then.
        pub fn running(self: Self) bool {
            if (!self.ctx.running()) return false;
            const p = self.ctx.promise;
            return p.index == self.promise.index and p.generation == self.promise.generation;
        }

        pub fn params(self: Self) Error!M.Params.Reader {
            assert(self.running());
            return capnp.read_as(M.Params, try self.ctx.params_content());
        }

        /// The results, started empty on first use.
        pub fn results(self: Self) Error!M.Results.Builder {
            assert(self.running());
            return capnp.get_as(M.Results, try self.ctx.results_content(null));
        }

        /// Sets the results to a deep copy of `value`, as C++'s
        /// `setResults` does.
        pub fn set_results(self: Self, value: M.Results.Reader) Error!void {
            assert(self.running());
            return (try self.ctx.results_content(null)).set_struct(value._r);
        }

        /// Starts the call this method ends with, to method `N` of
        /// `target`: fill in its params, then pass it to `tail_call`, or
        /// `deinit` it. Fails with `Overloaded` when no message slot is
        /// free, since the method may not wait.
        pub fn tail_request(self: Self, target: Client, comptime N: type) Error!Request(N) {
            assert(self.running());
            comptime check_tail(M, N);
            return .{ .raw = try self.ctx.tail_request(target, N.interface_id, N.id) };
        }

        /// Ends the method with `request`, from `tail_request`: the caller
        /// gets its results, and its calls pipelined on this one go to it.
        /// Write no results, before or after; the method may not defer too.
        pub fn tail_call(self: Self, request: anytype) void {
            assert(self.running());
            comptime check_tail(M, @TypeOf(request.*).Method);
            self.ctx.tail_call(request.take());
        }

        /// The pipeline: results with only their capabilities, for calls
        /// pipelined on this call before it returns. Started empty on first
        /// use, in a message slot taken without waiting: fails with
        /// `Overloaded` when none is free, and the call goes on without one.
        pub fn pipeline(self: Self) Error!M.Results.Builder {
            assert(self.running());
            return capnp.get_as(M.Results, try self.ctx.pipeline_content(null));
        }

        /// Calls pipelined on this call go to the pipeline's capabilities
        /// once the method returns, as C++'s `setPipeline` does, so they
        /// need not wait for a deferred call's results. Those results
        /// should hold the same capabilities.
        pub fn set_pipeline(self: Self) void {
            assert(self.running());
            self.ctx.set_pipeline();
        }

        /// Keeps the call open after the method returns, to finish it from
        /// another task with the returned handle. Write results before
        /// this, or afterwards through the handle. If the method then
        /// fails, the failure ends the call unless the handle ended it
        /// first; a later end through the handle only frees the results
        /// written through it or before this, and the params, which it
        /// holds until then. End every handle, even after a failure or a
        /// shutdown: each holds a message slot, and `Vat.deinit` keeps the
        /// vat's memory while one is open (`Usage.handles` counts them). A
        /// method that hands its handle to a task it cannot start fails it:
        /// `catch return deferred.fail(io, ...)`. Its methods take `*Self`:
        /// a task keeps it in a `var`.
        pub fn defer_return(self: Self) Deferred(M) {
            assert(self.running());
            return .{ .raw = self.ctx.defer_return() };
        }

        /// Fails the call with `failure`, as C++'s `KJ_FAIL_REQUIRE` does,
        /// when the method returns what this returns:
        /// `return call.fail(.init(.failed, "no such key"));`.
        pub fn fail(self: Self, failure: Failure) Error {
            assert(self.running());
            self.ctx.failure = failure;
            return failure.to_error();
        }

        /// Whether the caller canceled the call.
        pub fn is_canceled(self: Self) bool {
            assert(self.running());
            return self.ctx.is_canceled();
        }
    };
}

/// A tail call hands its results to the caller as they are, so method `N`
/// must have method `M`'s results type, as in C++.
fn check_tail(comptime M: type, comptime N: type) void {
    if (N.Results != M.Results) {
        @compileError("a tail call from " ++ @typeName(M) ++ " must have its results type, not " ++
            @typeName(N.Results));
    }
}

/// A call whose method returned without finishing it. `finish`, `fail` and
/// `tail_call` end it once: later ones on the same handle do nothing, and
/// after one, only those may be called. Each handle must be ended, and the
/// call that ends it must have returned, before `Vat.deinit`, or deinit
/// leaks the vat's memory, which the handle could still read. Copies of a
/// handle are one handle: end the call through one of them only, as two
/// copies that both end it free its results twice. Tasks that may both end
/// it need a lock.
pub fn Deferred(comptime M: type) type {
    return struct {
        raw: Vat.RawDeferred,

        const Self = @This();
        pub const Method = M;

        /// The params, held by the handle until it ends the call.
        pub fn params(self: *Self) Error!M.Params.Reader {
            return capnp.read_as(M.Params, try self.raw.params_content());
        }

        /// The results, started empty on first use, in a message slot
        /// that may be waited for. From a server method it is taken without
        /// waiting, and fails `Overloaded` when none is free.
        pub fn results(self: *Self, io: Io) Error!M.Results.Builder {
            return capnp.get_as(M.Results, try self.raw.results_content(io));
        }

        /// Sets the results to a deep copy of `value`.
        pub fn set_results(self: *Self, io: Io, value: M.Results.Reader) Error!void {
            return (try self.raw.results_content(io)).set_struct(value._r);
        }

        pub fn finish(self: *Self, io: Io) void {
            self.raw.finish(io, null);
        }

        /// The pipeline, as `Call.pipeline` builds it, in a slot taken as
        /// `results` takes one. Set it with `set_pipeline` before finishing.
        pub fn pipeline(self: *Self, io: Io) Error!M.Results.Builder {
            return capnp.get_as(M.Results, try self.raw.pipeline_content(io));
        }

        /// Hands the pipeline to the vat, as `Call.set_pipeline` does.
        pub fn set_pipeline(self: *Self, io: Io) void {
            self.raw.set_pipeline(io);
        }

        /// Ends the call with `request`, from `Client.request`, as
        /// `Call.tail_call` does: no results may have been written, through
        /// the handle or before `defer_return`.
        pub fn tail_call(self: *Self, io: Io, request: anytype) void {
            comptime check_tail(M, @TypeOf(request.*).Method);
            self.raw.tail_call(io, request.take());
        }

        pub fn fail(self: *Self, io: Io, failure: Failure) void {
            self.raw.finish(io, failure);
        }

        pub fn is_canceled(self: *Self) bool {
            return self.raw.is_canceled();
        }
    };
}
