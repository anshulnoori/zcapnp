//! The RPC protocol core: every table of a vat, and how each message and
//! command changes them.
//!
//! One actor runs a vat. Only the actor calls `apply` and `receive`, and those
//! run to completion without suspending: they use `io` only to wake tasks
//! that wait on an `Io.Event` and to put into queues that always have room.
//! Other tasks reach the actor through `post`, and touch only atomics and the
//! free lists: `Io.Queue`s, and the lock-free `SlotStack` of slots.
//!
//! The protocol follows the C++ reference implementation, `rpc.c++` at
//! capnproto v1.1.0, and the comments in `rpc.capnp`.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const Allocator = std.mem.Allocator;
const Io = std.Io;

const layout = @import("../layout.zig");
const framing = @import("../serialize.zig");
const capnp = @import("../capnp.zig");
const rpc = @import("../rpc.zig");
const wire = @import("rpc.capnp.zig");

const Client = rpc.Client;
const Server = rpc.Server;
const Error = rpc.Error;

const Vat = @This();

pub const Options = struct {
    /// Limits for reading every message a peer sends.
    reader: layout.ReaderOptions = .{},
    /// The largest message, framing included, sent or received: at least
    /// 16 KiB, a multiple of 8. A peer that sends a larger one is aborted;
    /// a larger outgoing message fails with `error.MessageTooLarge`, save
    /// the `unimplemented` echo of a message this vat does not handle,
    /// which is up to 16 bytes larger, as C++ echoes it.
    message_bytes_max: u32 = 256 * 1024,
    /// Connections open at once. A driver's `attach` waits for one past
    /// it, so idle peers can hold every session: a server that accepts
    /// untrusted peers should use `attach_or_refuse` and close the stream.
    sessions_max: u16 = 4,
    /// Calls in flight on one connection, in each direction. More calls
    /// this vat makes wait their turn. A peer's call counts until its
    /// `Return` is written, where C++ counts it until the `Return` is
    /// queued, with no bound on what waits to be written: so a peer that
    /// reads slowly, or not at all, holds `calls_max` replies at most. A
    /// zcapnp peer has no more calls in flight than this counts, except
    /// for `Return`s written that the driver has not reported yet, so it
    /// is held back only until that report. A call over the limit waits,
    /// and the vat reads nothing more from that peer until one returns, as
    /// C++'s `RpcSystem::setFlowLimit` stops reading. As there, the peer
    /// can stall when every call in flight waits on it, on callbacks whose
    /// `Return`s it sent after the held call. The peer going ends a stall
    /// (on `IoDriver`, see `read_buffer_bytes`), and so does `shutdown`; a
    /// larger limit makes one unlikely. Returned answers stay until their
    /// `Finish`: each connection keeps `calls_max` answers, in flight or
    /// returned, of its own, and more from a pool that all connections
    /// share, `answers_shared_max`. A call past both is answered
    /// `overloaded`.
    /// A tail call redirected to the peer (`sendResultsTo.yourself`) counts
    /// among this vat's calls until the peer finishes the answer it ends,
    /// which C++ does not cap: a peer holding `calls_max` such results
    /// holds this vat's further calls to it, on that connection alone.
    calls_max: u16 = 16,
    /// Answers past each connection's own `calls_max` that all
    /// connections share, as a client that holds many responses at once
    /// needs. One connection takes at most `4 * calls_max` of them, and
    /// with `slots_max` set, fewer (see `answers_per_session_max`), so to
    /// let one hold more, raise `calls_max`. Null is
    /// `sessions_max * calls_max`. A vat with many sessions that each hold
    /// few responses can set it far lower.
    answers_shared_max: ?u32 = null,
    /// Capabilities on one connection, in each direction: given by the
    /// peer, and given to it.
    caps_max: u16 = 256,
    /// Capabilities in one message.
    caps_per_message_max: u16 = 64,
    /// Message slots of the whole vat, each of `message_bytes_max` and the
    /// echo's 16 bytes, which sessions share: at least `slots_min`. Each
    /// session keeps one slot of them to read with, so its reader never
    /// waits on another peer while its own frames hold none. Past the rest,
    /// a call that would take the last free slot, or whose results find
    /// none, is answered `overloaded`, and readers and tasks wait: a call
    /// holds its slot until it returns, so deferred calls could otherwise
    /// hold every slot their results need. Null is the most the sessions can
    /// hold at once, and `calls_max` more for local calls, which peers never
    /// run short of: see `slots_count`. Local requests, results and pipelines take from
    /// the same slots, so local code that holds more than that can make a
    /// peer's calls fail `overloaded`. About `sessions_max * (2 * calls_max + 2)`
    /// slots serve that many peers with `calls_max` calls each in flight,
    /// deferred ones included, as a deferred call holds its params' slot and
    /// its results': a std.Io reader reads fewer frames ahead the more
    /// sessions are open, `(slots_max - sessions_max) / open - calls_max`,
    /// at least 2, which slows each busy peer by about a third at 2.
    /// The buffer reserves `slots_max * (message_bytes_max + 16)` bytes of
    /// address space.
    slots_max: ?u32 = null,
    /// The capability a peer's `Bootstrap` gets.
    bootstrap: ?Server = null,
    /// Told on the actor when a session opens, aborts, and closes. On
    /// std.Io a session opens before its transport's handshake: one whose
    /// handshake fails, as a port scanner's does, opens, aborts
    /// `disconnected`, and closes, counted in `sessions_accepted`. On
    /// io_uring it opens once the handshake succeeds, so a failed one is
    /// neither told nor counted. It runs as a server method does, and may
    /// call what a method may: make and drop capabilities, and send calls,
    /// which go once it returns. Waiting
    /// for the vat, in `sync`, `metrics`, `session_usage`, or on a promise,
    /// panics, as only the actor running the hook could end the wait.
    on_session: ?SessionHook = null,
};

/// Which side of a session sent its `Abort`.
pub const Side = enum { local, remote };

/// What `Options.on_session` is told. A session that aborts closes later,
/// once its driver is done.
pub const SessionEvent = struct {
    session: u16,
    /// The `Transport.context` the session was attached with.
    context: ?*anyopaque = null,
    event: enum { open, abort, close },
    side: Side = .local,
    /// The `Abort`'s exception, on `abort`.
    reason: ?Failure = null,
};

pub const SessionHook = struct {
    context: *anyopaque,
    call: *const fn (context: *anyopaque, event: SessionEvent) void,
};

/// What `Vat.metrics` reports. Counters run over the vat's life; the rest
/// is as of the snapshot.
pub const Metrics = struct {
    sessions_accepted: u64 = 0,
    /// Sessions `attach_or_refuse` refused, every one being taken.
    sessions_refused: u64 = 0,
    /// Sessions that ended with an `Abort`, by the side that sent it and
    /// its kind: see `aborted`.
    aborts: [2][4]u64 = @splat(@splat(0)),
    /// Calls of peers answered `overloaded`.
    calls_overloaded: u64 = 0,
    slots_in_use: u32 = 0,
    sessions_open: u32 = 0,
    /// This vat's calls to peers that have not returned.
    questions_in_flight: u32 = 0,
    /// Peers' calls that have not returned.
    answers_in_flight: u32 = 0,
    /// Peers' calls returned that wait for their `Finish`.
    answers_held: u32 = 0,
    /// Bytes queued for peers and not yet written, over all sessions.
    queued_bytes: u64 = 0,
    /// Messages queued for peers and not yet written, over all sessions.
    queued_messages: u64 = 0,
    /// Bytes queued for the session with the most bytes queued.
    busiest_queued_bytes: u64 = 0,
    /// Messages queued for the session with the most bytes queued.
    busiest_queued_messages: u64 = 0,

    /// Sessions aborted by `side` with an exception of `kind`: one the
    /// protocol does not name counts as `failed`.
    pub fn aborted(m: *const Metrics, side: Side, kind: wire.Exception.Type) u64 {
        return m.aborts[@backingInt(side)][kind_index(kind)];
    }

    fn count_abort(m: *Metrics, side: Side, kind: wire.Exception.Type) void {
        m.aborts[@backingInt(side)][kind_index(kind)] += 1;
    }

    fn kind_index(kind: wire.Exception.Type) usize {
        return switch (kind) {
            .failed, .overloaded, .disconnected, .unimplemented => @backingInt(kind),
            _ => 0,
        };
    }
};

/// What `Vat.session_usage` reports: frames read from the peer and queued
/// for it over the session's life, and those queued and not yet written.
pub const SessionUsage = struct {
    bytes_in: u64 = 0,
    messages_in: u64 = 0,
    bytes_out: u64 = 0,
    messages_out: u64 = 0,
    queued_bytes: u64 = 0,
    queued_messages: u64 = 0,
};

/// Hashes ids with a secret seed: with a known one, a peer could pick ids
/// that share a slot and make each lookup walk all of them.
const AnswerContext = struct {
    seed: u64,
    pub fn hash(c: AnswerContext, key: u64) u32 {
        return @truncate(std.hash.Wyhash.hash(c.seed, std.mem.asBytes(&key)));
    }
    pub fn eql(_: AnswerContext, a: u64, b: u64, _: usize) bool {
        return a == b;
    }
};

/// An answer's key in `Vat.answers`: its session and the peer's question id.
fn answer_key(session: u16, id: u32) u64 {
    return @as(u64, session) << 32 | id;
}

/// Hashes `u32` ids the same way.
const IdContext = struct {
    seed: u64,
    pub fn hash(c: IdContext, id: u32) u32 {
        return @truncate(std.hash.Wyhash.hash(c.seed, std.mem.asBytes(&id)));
    }
    pub fn eql(_: IdContext, a: u32, b: u32, _: usize) bool {
        return a == b;
    }
};

/// Segments in one received message.
pub const segments_per_frame_max = 32;
/// The longest transform path of a pipelined call.
pub const pipeline_ops_max = 8;
/// Redeliveries that run one inside another before more calls wait in
/// `ready`: it bounds the actor's stack.
const redelivering_max = 16;
/// Bytes of an exception's reason that a vat keeps.
pub const reason_bytes_max = 120;
/// Bytes of the largest record's frame: a `Return` with an exception, or a
/// `Disembargo` or `Resolve` with the longest pipeline path. A test builds
/// each of them.
pub const record_bytes_max = 512;
const word_bytes = 8;
const none: u32 = std.math.maxInt(u32);
/// Slots the actor keeps free for itself: see `Vat.slots_cache`.
const slots_cache_max = 16;
const no_owner: u16 = std.math.maxInt(u16);
/// The owner of a node a closed session's messages made.
const orphan_owner: u16 = no_owner - 1;
const refs_queued: u32 = 1 << 31;
const refs_count_mask: u32 = refs_queued - 1;
const refs_free: u32 = std.math.maxInt(u32);
/// How long a task waiting for a result spins before it sleeps, longer
/// than a round trip on a local connection, and the average wait past which
/// it does not spin at all: a spin that ends before the result lands pays
/// for the core and for the sleep, as at one call a millisecond. Waits
/// that average less than the spin end in it, so it stays on under load.
const spin_ns_max = 100 * std.time.ns_per_us;
/// Spins between looks at the clock.
const spin_check_count = 64;

comptime {
    assert(reason_bytes_max + 128 < record_bytes_max);
    assert(pipeline_ops_max <= std.math.maxInt(u8));
}

pub const Handle = struct { index: u32 = none, generation: u32 = 0 };

pub const Ops = struct {
    count: u8 = 0,
    items: [pipeline_ops_max]u16 = undefined,

    pub fn push(self: *Ops, index: u16) void {
        // `read_ops` refuses a peer's longer path, and `Pipeline.field` a
        // local one.
        assert(self.count < pipeline_ops_max);
        self.items[self.count] = index;
        self.count += 1;
    }

    pub fn eql(self: *const Ops, other: Ops) bool {
        return std.mem.eql(u16, self.slice(), other.slice());
    }

    pub fn slice(self: *const Ops) []const u16 {
        return self.items[0..self.count];
    }
};

/// An exception: its type and the start of its reason.
pub const Failure = struct {
    kind: wire.Exception.Type = .failed,
    reason_len: u8 = 0,
    reason_bytes: [reason_bytes_max]u8 = undefined,

    pub fn init(kind: wire.Exception.Type, text: []const u8) Failure {
        var f: Failure = .{ .kind = kind };
        var len = @min(text.len, reason_bytes_max);
        // The reason is Text, UTF-8: the cut lands between characters.
        if (len < text.len) {
            while (len > 0 and text[len] & 0xc0 == 0x80) len -= 1;
        }
        f.reason_len = @intCast(len);
        @memcpy(f.reason_bytes[0..len], text[0..len]);
        return f;
    }

    pub fn reason(self: *const Failure) []const u8 {
        return self.reason_bytes[0..self.reason_len];
    }

    pub fn to_error(self: *const Failure) Error {
        return switch (self.kind) {
            .overloaded => error.Overloaded,
            .disconnected => error.Disconnected,
            .unimplemented => error.Unimplemented,
            else => error.Failed,
        };
    }

    /// The exception a server method's error becomes, for a task that
    /// ends a deferred call with `Deferred.fail`.
    pub fn from_error(err: anyerror) Failure {
        return switch (err) {
            error.Overloaded => .init(.overloaded, "overloaded"),
            error.Disconnected => .init(.disconnected, "disconnected"),
            error.Unimplemented => .init(.unimplemented, "method not implemented"),
            error.NullCapability => .init(.failed, "called a null capability"),
            else => .init(.failed, @errorName(err)),
        };
    }
};

/// A capability as a message names it: `CapDescriptor`, decided when the
/// message is queued, so writing it later needs no tables.
pub const Descriptor = union(enum) {
    none,
    sender_hosted: u32,
    sender_promise: u32,
    receiver_hosted: u32,
    receiver_answer: struct { question: u32, ops: Ops },

    fn write(d: Descriptor, b: wire.CapDescriptor.Builder) layout.Error!void {
        switch (d) {
            .none => b.set_none(),
            .sender_hosted => |id| b.set_sender_hosted(id),
            .sender_promise => |id| b.set_sender_promise(id),
            .receiver_hosted => |id| b.set_receiver_hosted(id),
            .receiver_answer => |ra| try write_promised(
                try b.init_receiver_answer(),
                ra.question,
                ra.ops,
            ),
        }
    }

    /// Words `write` builds.
    fn words(d: Descriptor) u32 {
        const extra = if (d == .receiver_answer) promised_words(d.receiver_answer.ops) else 0;
        return struct_words(wire.CapDescriptor) + extra;
    }

    /// The export a descriptor this vat wrote added to, if any.
    fn export_id(d: Descriptor) ?u32 {
        return switch (d) {
            .sender_hosted, .sender_promise => |id| id,
            else => null,
        };
    }
};

/// An exception a record carries: its kind, and its reason's place in the
/// session's `reasons`, or `reason_none` when none was free, which sends
/// the kind's name instead.
pub const RecordFailure = struct {
    kind: wire.Exception.Type,
    reason: u16 = reason_none,

    fn write(
        f: RecordFailure,
        e: wire.Exception.Builder,
        reasons: []const Failure,
    ) layout.Error!void {
        e.set_type(f.kind);
        try e.set_reason(f.text(reasons));
    }

    fn text(f: RecordFailure, reasons: []const Failure) []const u8 {
        return if (f.reason == reason_none) @tagName(f.kind) else reasons[f.reason].reason();
    }

    /// Words `write` builds: the exception, and its reason with a NUL.
    fn words(f: RecordFailure, reasons: []const Failure) u32 {
        const bytes: u32 = @intCast(f.text(reasons).len + 1);
        return struct_words(wire.Exception) + (bytes + word_bytes - 1) / word_bytes;
    }
};

/// Words a struct of type `T` takes in a message.
fn struct_words(comptime T: type) u32 {
    return T.data_words + T.ptr_count;
}

/// Words `write_promised` builds for a path of `ops`: the answer, and its
/// transform, a list of structs behind a tag word.
fn promised_words(ops: Ops) u32 {
    return struct_words(wire.PromisedAnswer) + 1 + ops.count * struct_words(wire.PromisedAnswer.Op);
}

pub const reason_none = std.math.maxInt(u16);

/// A message with no payload, as plain values: the writer builds its frame.
/// Records hold no references, so dropping one unwritten frees nothing but
/// its reason, if it has one.
pub const Record = union(enum) {
    bootstrap: u32,
    finish: struct { question: u32, release: bool },
    @"return": struct {
        id: u32,
        result: union(enum) {
            empty,
            sent_elsewhere,
            canceled,
            failure: RecordFailure,
            /// The results are those of this vat's question to the peer.
            take_from_other: u32,
        },
        no_finish_needed: bool = false,
        /// The call was refused before its params' capabilities were read:
        /// the caller drops them itself, as no `Release` for them comes.
        release_param_caps: bool = false,
    },
    release: struct { id: u32, count: u32 },
    resolve: struct { id: u32, to: union(enum) { cap: Descriptor, failure: RecordFailure } },
    disembargo: struct {
        target: WireTarget,
        context: union(enum) { sender_loopback: u32, receiver_loopback: u32 },
    },
    abort: RecordFailure,

    /// Bytes of the frame `build` makes, from the schema's struct sizes,
    /// without building it: its segment table, root pointer, `Message`,
    /// and what that holds. A test checks each kind against `build`.
    pub fn frame_bytes(record: *const Record, reasons: []const Failure) u32 {
        const body: u32 = switch (record.*) {
            .bootstrap => struct_words(wire.Bootstrap),
            .finish => struct_words(wire.Finish),
            .@"return" => |r| struct_words(wire.Return) + switch (r.result) {
                .empty => struct_words(wire.Payload),
                .sent_elsewhere, .canceled, .take_from_other => 0,
                .failure => |f| f.words(reasons),
            },
            .release => struct_words(wire.Release),
            .resolve => |r| struct_words(wire.Resolve) + switch (r.to) {
                .cap => |d| d.words(),
                .failure => |f| f.words(reasons),
            },
            .disembargo => |d| struct_words(wire.Disembargo) + struct_words(wire.MessageTarget) +
                if (d.target == .promised) promised_words(d.target.promised.ops) else 0,
            .abort => |f| f.words(reasons),
        };
        return (2 + struct_words(wire.Message) + body) * word_bytes;
    }

    fn failure(record: *const Record) ?RecordFailure {
        return switch (record.*) {
            .@"return" => |r| if (r.result == .failure) r.result.failure else null,
            .resolve => |r| if (r.to == .failure) r.to.failure else null,
            .abort => |f| f,
            else => null,
        };
    }

    fn build(
        record: *const Record,
        reasons: []const Failure,
        m: wire.Message.Builder,
    ) layout.Error!void {
        switch (record.*) {
            .bootstrap => |q| (try m.init_bootstrap()).set_question_id(q),
            .finish => |f| {
                const finish = try m.init_finish();
                finish.set_question_id(f.question);
                finish.set_release_result_caps(f.release);
                finish.set_require_early_cancellation_workaround(false);
            },
            .@"return" => |r| {
                const ret = try m.init_return();
                ret.set_answer_id(r.id);
                ret.set_release_param_caps(r.release_param_caps);
                ret.set_no_finish_needed(r.no_finish_needed);
                switch (r.result) {
                    .empty => _ = try ret.init_results(),
                    .sent_elsewhere => ret.set_results_sent_elsewhere(),
                    .canceled => ret.set_canceled(),
                    .failure => |f| try f.write(try ret.init_exception(), reasons),
                    .take_from_other => |q| ret.set_take_from_other_question(q),
                }
            },
            .release => |r| {
                const release = try m.init_release();
                release.set_id(r.id);
                release.set_reference_count(r.count);
            },
            .resolve => |r| {
                const resolve = try m.init_resolve();
                resolve.set_promise_id(r.id);
                switch (r.to) {
                    .cap => |d| try d.write(try resolve.init_cap()),
                    .failure => |f| try f.write(try resolve.init_exception(), reasons),
                }
            },
            .disembargo => |d| {
                const b = try m.init_disembargo();
                try write_target(try b.init_target(), d.target);
                const ctx = b.init_context();
                switch (d.context) {
                    .sender_loopback => |id| ctx.set_sender_loopback(id),
                    .receiver_loopback => |id| ctx.set_receiver_loopback(id),
                }
            },
            .abort => |f| try f.write(try m.init_abort(), reasons),
        }
    }
};

/// What the actor queues for a session's driver: a message built in a slot,
/// or a record. The outbox carries it as a four-byte handle.
pub const Entry = union(enum) {
    slot: u32,
    record: Record,
};

/// Room for a driver to build one record's frame.
pub const RecordBuffer = struct {
    frame: [record_bytes_max]u8 align(word_bytes) = undefined,
};

/// Free slot indexes, handed out most recently freed first: the few slots
/// in use stay in cache however large the pool, where a FIFO would cycle
/// every message through all of them. Any task.
///
/// Lock-free: the caller tasks, the reader and the actor take and free
/// slots on every call, and a mutex here made them queue in the kernel.
/// Only a take that finds the stack empty locks, to wait.
pub const SlotStack = struct {
    /// The top slot, and in the high half a count of changes, so a take
    /// that read a top since taken and freed again fails its swap.
    head: std.atomic.Value(u64) = .init(none),
    /// The slot below each free slot.
    below: []u32,
    /// Tasks waiting in `take_or`: a put locks to wake one only then.
    waiters: std.atomic.Value(u32) = .init(0),
    /// Set by the vat's shutdown, under `mutex`: nothing frees a slot to a
    /// task after it.
    closed: bool = false,
    mutex: Io.Mutex = .init,
    /// Tasks waiting in `take_or`, oldest first, under `mutex`: a freed
    /// slot wakes the first, and a session's own slot only its reader.
    readers_head: ?*Reader = null,
    readers_tail: ?*Reader = null,

    /// A task waiting in `take_or`, on a condition of its own.
    pub const Reader = struct {
        cond: Io.Condition = .init,
        prev: ?*Reader = null,
        next: ?*Reader = null,
        queued: bool = false,
    };

    fn reader_enqueue(stack: *SlotStack, r: *Reader) void {
        assert(!r.queued);
        r.queued = true;
        r.prev = stack.readers_tail;
        r.next = null;
        if (stack.readers_tail) |t| t.next = r else stack.readers_head = r;
        stack.readers_tail = r;
    }

    fn reader_remove(stack: *SlotStack, r: *Reader) void {
        if (!r.queued) return;
        assert(if (r.prev) |p| p.next == r else stack.readers_head == r);
        assert(if (r.next) |n| n.prev == r else stack.readers_tail == r);
        r.queued = false;
        if (r.prev) |p| p.next = r.next else stack.readers_head = r.next;
        if (r.next) |n| n.prev = r.prev else stack.readers_tail = r.prev;
        r.prev = null;
        r.next = null;
    }

    /// Wakes the first waiting reader, which queues again if it finds none.
    fn reader_wake_first(stack: *SlotStack, io: Io) void {
        const r = stack.readers_head orelse return;
        stack.reader_remove(r);
        r.cond.signal(io);
    }

    /// Waits for a free slot. Fails `Closed` once the vat shut down.
    pub fn take(stack: *SlotStack, io: Io) (Io.Cancelable || error{Closed})!u32 {
        if (stack.try_take()) |index| return index;
        var r: Reader = .{};
        return try stack.take_or(io, null, null, &r) orelse error.Closed;
    }

    /// Waits for `reserve` to hold a slot, which this then takes, or for a
    /// free slot. Returns null once `ended` is set or the vat shut down.
    pub fn take_or(
        stack: *SlotStack,
        io: Io,
        reserve: ?*std.atomic.Value(u32),
        ended: ?*const std.atomic.Value(bool),
        r: *Reader,
    ) Io.Cancelable!?u32 {
        try stack.mutex.lock(io);
        defer stack.mutex.unlock(io);
        // Counted before the second look, so a put that pushes after that
        // look, or a `wake` after the store of `reserve`, sees the count
        // and signals.
        _ = stack.waiters.fetchAdd(1, .seq_cst);
        defer _ = stack.waiters.fetchSub(1, .monotonic);
        defer stack.reader_remove(r);
        // A reader woken for a slot may leave with its own instead, or end:
        // the next one gets the wake.
        defer if (stack.any()) stack.reader_wake_first(io);
        while (true) {
            if (reserve) |own| {
                const index = own.swap(none, .seq_cst);
                if (index != none) return index;
            }
            if (stack.try_take()) |i| return i;
            if (ended) |e| if (e.load(.seq_cst)) return null;
            if (stack.closed) return null;
            if (!r.queued) stack.reader_enqueue(r);
            try r.cond.wait(io, &stack.mutex);
        }
    }

    /// Wakes reader `r`, which waits on its reserve or for its session to
    /// end.
    pub inline fn wake(stack: *SlotStack, io: Io, r: *Reader) void {
        if (stack.waiters.load(.seq_cst) == 0) return;
        stack.wake_slow(io, r);
    }

    fn wake_slow(stack: *SlotStack, io: Io, r: *Reader) void {
        stack.mutex.lockUncancelable(io);
        defer stack.mutex.unlock(io);
        // Off the queue, so a freed slot never wakes it instead of another.
        stack.reader_remove(r);
        r.cond.signal(io);
    }

    pub fn put(stack: *SlotStack, io: Io, index: u32) void {
        assert(index < stack.below.len);
        var head = stack.head.load(.monotonic);
        while (true) {
            assert(@as(u32, @truncate(head)) != index);
            @atomicStore(u32, &stack.below[index], @truncate(head), .monotonic);
            const next = (head & 0xffff_ffff_0000_0000) +% (1 << 32) | index;
            head = stack.head.cmpxchgWeak(head, next, .seq_cst, .monotonic) orelse break;
        }
        if (stack.waiters.load(.seq_cst) == 0) return;
        stack.mutex.lockUncancelable(io);
        defer stack.mutex.unlock(io);
        stack.reader_wake_first(io);
    }

    /// Frees `indexes` at once, the last on top, with one swap.
    pub fn put_all(stack: *SlotStack, io: Io, indexes: []const u32) void {
        assert(indexes.len > 0);
        for (indexes[1..], 0..) |index, i| {
            assert(index < stack.below.len);
            @atomicStore(u32, &stack.below[index], indexes[i], .monotonic);
        }
        const bottom = indexes[0];
        const top = indexes[indexes.len - 1];
        var head = stack.head.load(.monotonic);
        while (true) {
            @atomicStore(u32, &stack.below[bottom], @truncate(head), .monotonic);
            const next = (head & 0xffff_ffff_0000_0000) +% (1 << 32) | top;
            head = stack.head.cmpxchgWeak(head, next, .seq_cst, .monotonic) orelse break;
        }
        if (stack.waiters.load(.seq_cst) == 0) return;
        stack.mutex.lockUncancelable(io);
        defer stack.mutex.unlock(io);
        for (indexes) |_| stack.reader_wake_first(io);
    }

    /// Wakes every waiting task: a `take` fails `Closed`, and a `take_or`
    /// returns null.
    pub fn close(stack: *SlotStack, io: Io) void {
        stack.mutex.lockUncancelable(io);
        defer stack.mutex.unlock(io);
        stack.closed = true;
        while (stack.readers_head != null) stack.reader_wake_first(io);
    }

    /// Whether a slot is free now: a hint, as a task may take or put one.
    fn any(stack: *const SlotStack) bool {
        return @as(u32, @truncate(stack.head.load(.acquire))) != none;
    }

    /// A free slot if one is free now.
    pub fn try_take(stack: *SlotStack) ?u32 {
        var head = stack.head.load(.seq_cst);
        while (true) {
            const top: u32 = @truncate(head);
            if (top == none) return null;
            // Stale if another task took `top` meanwhile; the swap then
            // fails, as the count changed.
            const below = @atomicLoad(u32, &stack.below[top], .monotonic);
            const next = (head & 0xffff_ffff_0000_0000) +% (1 << 32) | below;
            head = stack.head.cmpxchgWeak(head, next, .seq_cst, .seq_cst) orelse return top;
        }
    }
};

/// An intrusive FIFO of indexes, each linked through its own entry: see
/// `next_of`, `waiting_next_of`, and `PromiseStream.next`.
const List = struct {
    head: u32 = none,
    tail: u32 = none,

    fn is_empty(self: List) bool {
        return self.head == none;
    }
};

/// A node's streaming state, as `rpc.c++` and `capability.c++` keep it.
/// Actor only.
const NodeStream = struct {
    /// Stream calls sent through it that have not returned: their bytes,
    /// their count, and the largest. They make its window: see
    /// `stream_room`.
    bytes: u32 = 0,
    calls: u32 = 0,
    bytes_max: u32 = 0,
    /// The promises of stream calls whose senders wait for room, oldest
    /// first, linked through `PromiseStream.next`.
    blocked: List = .{},
    /// A failed stream call's promise, held for its failure: every later
    /// stream call through the node fails with it, and for a local server
    /// every later call.
    failed: u32 = none,
    /// A local server runs a stream call: later calls wait in `queued`.
    busy: bool = false,
    /// Its local server's stream call ended, and the calls that waited go
    /// once the command is handled: the next in `Vat.servers_due`. The
    /// node stays `busy` until then.
    due_next: u32 = none,
};

/// A promise's part in streaming.
const PromiseStream = struct {
    /// A task waits in `send_stream` on the promise's `ready`.
    sender: bool = false,
    /// Why `ready` was set, written once before it is: the window let the
    /// sender go on, the call is done, or an earlier stream call through
    /// the same node failed with `reject`.
    outcome: enum { pending, released, done, rejected } = .pending,
    reject: wire.Exception.Type = .failed,
    /// What the call counts against until it ends: the window of the node
    /// it left through, or the local server it runs on.
    role: enum { none, window, server } = .none,
    node: Handle = .{},
    bytes: u32 = 0,
    /// The next promise in its node's `blocked` list, which holds a
    /// window's call while its `outcome` is `pending`.
    next: u32 = none,
};

/// Bytes of stream calls in flight through one node before their senders
/// wait: `RpcFlowController::DEFAULT_WINDOW_SIZE` in C++, the window its
/// two-party network uses when the socket's send buffer size is unknown.
pub const stream_window_bytes = 64 * 1024;

/// A message buffer: a frame read from a peer, or a message being built.
pub const Slot = struct {
    /// The whole buffer. A frame read from a peer starts at 0. A built
    /// message's one segment starts at `header_room`, after its segment
    /// table.
    bytes: []align(word_bytes) u8,
    state: enum(u8) { free, frame, building } = .free,
    caps: layout.CapTable,
    segments: [][]const u8,
    reader: layout.MessageReader = undefined,
    builder: layout.BuilderArena = undefined,
    /// References held by the actor: promises, answers, and queued calls.
    refs: u32 = 0,
    /// Whether a driver still uses the slot's buffer: it is writing the
    /// frame, or the start of the next frame read with it is still there.
    /// The driver returns it with `.written`.
    writing: bool = false,
    next: u32 = none,
    /// The entry before it in a list of `next_of` entries.
    prev: u32 = none,
    /// For a call: its target and the promise that gets its result.
    target: Client = .{},
    promise: Handle = .{},
    /// For a call waiting for a question: where it goes on the wire.
    wire_target: WireTarget = .{ .imported = 0 },
    /// Whether `reader` is set. Once it is, only copies of it are read, so
    /// tasks reading results never race the actor.
    reader_ready: bool = false,
    /// For a call or a return being built: the word of its params' or
    /// results' pointer, in the builder's one segment.
    content_word: u32 = 0,
    /// The session whose outbox holds the slot until `.written`, or none.
    out_session: u16 = no_owner,
    /// It is a `Return` in `out_session`'s outbox: see `returns_unwritten`.
    out_return: bool = false,
    /// The session whose own read slot it is, or none: see `reserve_move`.
    reserve_of: u16 = no_owner,
};

/// Something that waits for a capability to resolve, routed like a call:
/// it stops where a call would run or leave this vat. It waits in the same
/// lists as calls, past the slots' indexes, but holds no message slot, so
/// probes waiting on a peer's promise never take one a reader needs.
const Probe = struct {
    /// Changes as each probe finishes, so a late cancel finds no other.
    generation: u32 = 0,
    target: Client = .{},
    /// What finishing it does.
    then: union(enum) {
        free,
        /// Wakes a `local_server` task waiting on its stack.
        wake: *Waiter,
        /// Reflects a peer's `Disembargo` once the capability resolves,
        /// behind the calls made to it before, as `rpc.c++` does.
        /// Its session's other reflections are linked through `prev` and
        /// `next`, from `Session.reflecting`.
        reflect: struct { session: u16, id: u32, prev: u32 = none, next: u32 = none },
    } = .free,
    next: u32 = none,
    prev: u32 = none,
    /// The list it waits in, for a cancel to take it out.
    queue: ?*List = null,

    const Waiter = struct {
        server: ?Server = null,
        event: Io.Event = .unset,
    };
};

pub const WireTarget = union(enum) {
    imported: u32,
    promised: struct { question: u32, ops: Ops },
};

/// A node of the capability graph. Tasks hold references to it; only the
/// actor changes it or frees it.
const ClientEntry = struct {
    generation: u32 = 0,
    /// References in the low bits, and `refs_queued`: the node waits in
    /// `dropped`, where a task put it after releasing its last reference;
    /// the actor frees it there if none came back. A free node holds
    /// `refs_free`. One atomic, so a task that queues the node and the
    /// actor that frees it each change it from exactly zero, and only one
    /// of them can.
    refs: std.atomic.Value(u32) = .init(refs_free),
    kind: Kind = .free,
    /// Sessions whose `exports` hold the node, and the first of them, linked
    /// through their `Export`s.
    exported: u16 = 0,
    exporters: u16 = no_owner,
    /// The session whose message made it, which it counts against: see
    /// `nodes_per_session`. `orphan_owner` once that session closed. Its
    /// other nodes are linked through `owned_prev` and `owned_next`, from
    /// `Session.owned`.
    owner: u16 = no_owner,
    owned_prev: u32 = none,
    owned_next: u32 = none,
    /// Whether a call went out through this client while it was a promise,
    /// which makes its resolution wait for an embargo.
    received_call: bool = false,
    /// A server method posted this promise's resolution to `later`: see
    /// `promise_resolve`. Actor only.
    resolve_posted: bool = false,
    /// Calls to it wait until the peer on `session` reflects the
    /// `Disembargo` named by this node's index. A node resolves once, so it
    /// waits for one embargo at most.
    embargo: ?struct {
        session: u16,
        /// The promise kept so the disembargo can name its question.
        promise: u32,
        forwarded: bool = false,
        /// The session's other embargoed nodes, from `Session.embargoed`.
        prev: u32 = none,
        next: u32 = none,
    } = null,
    /// Calls held until the embargo lifts, or until a local server's
    /// stream call ends.
    queued: List = .{},
    stream: NodeStream = .{},
    /// For a pipeline: its neighbors among the pipelines on its promise,
    /// which resolve together when the promise completes. Actor only.
    pipeline_prev: u32 = none,
    pipeline_next: u32 = none,

    const Kind = union(enum) {
        free,
        broken: Failure,
        local: Server,
        import: Import,
        /// A capability in a promise's results, once they come.
        pipeline: struct { promise: u32, ops: Ops },
        /// A resolved promise. Holds a reference to its resolution.
        forward: u32,
        /// A promise this vat's own code resolves: see `promise_client`. Calls
        /// to it wait on `queued`.
        promise,
    };
};

const PromiseEntry = struct {
    generation: u32 = 0,
    refs: std.atomic.Value(u32) = .init(0),
    /// Written by a task that takes the entry from the free list, while
    /// the actor may scan it: see `promise_init`.
    state: enum(u8) { free, pending, done } = .free,
    event: Io.Event = .unset,
    /// A slot holding a `Return` with the results. Null for empty results.
    result: u32 = none,
    failed: bool = false,
    failure: Failure = .{},
    /// Where the call went: to a local server, or to a peer as a question,
    /// whose id is this entry's index. A question keeps the entry until its
    /// `Return` arrives, even after every reference is gone.
    route: union(enum) {
        none,
        local,
        question: Question,
    } = .none,
    /// A peer waiting for this result: an answer.
    answer: ?struct {
        session: u16,
        id: u32,
        sent_elsewhere: bool,
        /// The peer sent `Finish` before the result: it gets `Return`
        /// with `canceled`, and the id stays taken until then.
        finished: bool = false,
        /// The peer has the results from the tail call this vat sent it:
        /// see `redirect_answer`. It gets no other `Return`.
        redirected: bool = false,
        /// A `takeFromOtherQuestion` named this answer.
        taken: bool = false,
        /// The session's other answers: see `Session.answers_head`.
        prev: u32 = none,
        next: u32 = none,
    } = null,
    /// The params of a call a local server is running, or of a question
    /// whose params hold capabilities, until its `Return`: see
    /// `question_params_done`.
    params: u32 = none,
    /// Until the result comes, a slot whose results hold the capabilities
    /// pipelines resolve to: see `pipeline_start`.
    pipeline: u32 = none,
    /// Whether the result slot went to the peer as a `Return`, so its cap
    /// table names exports that a `Finish` may release.
    returned: bool = false,
    /// The reader `RawPromise.wait` gives its response: here, it stays in
    /// place while the response moves. Only the waiting task touches it.
    reader: layout.MessageReader = undefined,
    canceled: bool = false,
    /// While a task holds the call deferred and may still end it, the
    /// call's `held_tag`, else 0. The task, a shutdown, and the failure of
    /// the method that deferred it each take it under `Vat.deferred_lock`
    /// (the task puts it back when the inbox is full), and only the one that
    /// took it ends the call: a stale handle, of an earlier call in this
    /// entry, never can.
    deferred_held: std.atomic.Value(u64) = .init(0),
    /// Calls on this promise's pipeline waiting for a local result.
    queued: List = .{},
    /// While its call waits in a list, unsent: that list, and the call's
    /// slot.
    queue: ?*List = null,
    call: u32 = none,
    /// The first of the pipeline clients on this promise: see
    /// `ClientEntry.pipeline_next`.
    pipelines: u32 = none,
    /// The promise whose result this one takes: the tail call its method
    /// ended with, or the answer a peer's `takeFromOtherQuestion` named.
    /// Holds a reference to it.
    tail: u32 = none,
    /// The promise whose `tail` this one is.
    tail_of: u32 = none,
    /// Set for a stream call's sender: see `PromiseStream.outcome`.
    ready: Io.Event = .unset,
    stream: PromiseStream = .{},
};

const Question = struct {
    session: u16,
    returned: bool = false,
    /// No `Finish` is due: this vat sent it, or the `Return` said none is
    /// needed.
    finished: bool = false,
    /// A tail call sent with `sendResultsTo.yourself`: its `Return` carries
    /// no results, and pipelined calls go on to the peer after it.
    redirected: bool = false,
    /// Whether calls went out on its results that no embargo covers yet,
    /// and the node of the embargo that covers them meanwhile: see
    /// `embargo_forwarded`.
    pipelined: bool = false,
    embargo: u32 = none,
    embargo_ops: Ops = .{},
    /// The session's other questions: see `Session.questions_head`.
    prev: u32 = none,
    next: u32 = none,

    /// Whether the peer is done with the id: it sent the `Return`, and
    /// needs no `Finish` or has it.
    fn settled(q: Question) bool {
        return q.returned and q.finished;
    }
};

/// A capability the peer hosts, which the node calls.
const Import = struct {
    session: u16,
    /// The peer's export id.
    id: u32,
    /// Times the peer sent this capability, which a `Release` returns.
    remote_refs: u32,
    /// Whether the peer sent it as a promise, which resolves later.
    promise: bool,
};

/// A node exported on one session. Its export id is the node's index.
const Export = struct {
    /// References the peer holds; the export holds one on the node while
    /// it has any.
    refs: u32 = 0,
    promise: bool = false,
    resolved: bool = false,
    /// The other sessions exporting the node: see `ClientEntry.exporters`.
    prev: u16 = no_owner,
    next: u16 = no_owner,
};

const Session = struct {
    state: enum { free, open, closed } = .free,
    /// See `SessionEvent.context`.
    context: ?*anyopaque = null,
    /// The first of the nodes its messages made (`ClientEntry.owner`), of
    /// those waiting for its peer to reflect a disembargo
    /// (`ClientEntry.embargo`), and of the probes reflecting its peer's
    /// (`Probe.then`), so its end visits only those.
    owned: u32 = none,
    embargoed: u32 = none,
    reflecting: u32 = none,
    /// Questions the peer has not settled: see `Question.settled`.
    questions: u16 = 0,
    /// Calls waiting for a free question, in order, and the records that
    /// must not overtake them: see `queue_record_ordered`. A node below
    /// `slots.len` is a call's slot, linked through `Slot.next`; from there
    /// on, it is `records[node - slots.len]`, linked through `waiting_next`.
    waiting: List = .{},
    waiting_next: []u32,
    /// Records in `waiting`. None carries a reason.
    waiting_records_count: u32 = 0,
    /// A question settled: the calls waiting for one go out once the
    /// command is handled, see `send_due`.
    waiting_due: bool = false,
    /// The peer's questions this vat answers, in `Vat.answers` until their
    /// `Finish`: `calls_max` of its own, and more from the vat's shared
    /// ones (see `answers_shared_max`). Their promises, linked through
    /// `answer.next` and `answer.prev`.
    answers_count: u32 = 0,
    answers_head: u32 = none,
    /// Its questions' promises, linked through `Question.next` and
    /// `Question.prev`, so that closing it visits only them.
    questions_head: u32 = none,
    /// Answers not returned yet: at most `calls_max`, as `rpc.c++` counts
    /// a call against its flow limit until it returns.
    answers_pending: u32 = 0,
    /// The node of each capability the peer exported to this vat, by the
    /// peer's export id.
    imports: std.ArrayHashMapUnmanaged(u32, u32, IdContext, false) = .empty,
    /// What the peer holds of each node exported to it, by node index,
    /// which is the export id.
    exports: std.AutoArrayHashMapUnmanaged(u32, Export) = .empty,
    /// Nodes waiting for an embargo on the peer.
    embargoes: u32 = 0,
    /// Of those, the ones on answers another peer had this vat forward:
    /// see `embargo_forwarded`. They have a share of their own, so that
    /// peer cannot fill this one's.
    embargoes_forwarded: u16 = 0,
    /// The peer's disembargoes waiting to be reflected: see `Probe`.
    reflections: u32 = 0,
    /// Nodes its messages made: see `nodes_per_session`.
    nodes: u32 = 0,
    /// Slots queued in `outbox` and not yet written: see `slots_unwritten_max`.
    slots_unwritten: u32 = 0,
    /// `Return`s queued in `outbox` and not yet written, slots or records:
    /// the calls they end still count toward `calls_max`, so the replies a
    /// slow reader leaves hold a bounded share of slots.
    returns_unwritten: u32 = 0,
    /// What the driver writes, in order, as handles: a slot's index, or
    /// `slots.len` plus a record's place in `records`. A handle is four
    /// bytes, where an `Entry` is up to 52, and the queue copies each
    /// under the lock the driver's writer contends for. It holds every
    /// slot once and every record in use: see `outbox_count`.
    outbox: Io.Queue(u32),
    outbox_buffer: []u32,
    /// Records waiting or named by the outbox, from one pool: one in the
    /// outbox is in use from its put until its driver is done with it
    /// (`records_written`), and at most `records_limit` and an `Abort` are
    /// in use at once. The free ones' places, as a stack.
    records: []Record,
    records_free: []u32,
    records_free_count: u32 = 0,
    /// The places of the records put in the outbox, in order: the driver
    /// is done with them in that order.
    records_order: []u32,
    /// Records put in the outbox; of those, the ones its driver is done
    /// with, and the ones the actor took back. All wrap. The driver adds to
    /// `records_done` once a batch, on a line of its own, as the actor
    /// writes the rest.
    records_put: u32 = 0,
    records_reclaimed: u32 = 0,
    records_done: std.atomic.Value(u32) align(std.atomic.cache_line) = .init(0),
    /// The reasons of records' exceptions, each in use as long as its
    /// record: see `RecordFailure`. The free ones' places, as a stack.
    reasons: []Failure,
    reasons_free: []u16,
    reasons_free_count: u32 = 0,
    /// Why the session aborts once the actor finishes what it is doing:
    /// a record found no room, or the peer broke the protocol where the
    /// actor could not stop.
    abort: ?Failure = null,
    /// Frames held back, oldest first, linked through `Slot.next`: a call
    /// that came while the peer had `calls_max` calls in flight, a frame
    /// read while its replies held its reader (`writes_held`), or a
    /// message to echo as unimplemented with no slot free
    /// (`parked_for_slot`), and the frames read after it. The driver reads
    /// nothing more meanwhile, as C++'s `RpcSystem::setFlowLimit` stops
    /// reading. Actor only.
    parked: List = .{},
    /// Holds the std.Io reader back: see `ReadGate`.
    gate: ReadGate = .{},
    /// Frames the std.Io reader may read ahead, under the vat's
    /// `window_max`: see `writes_changed`.
    window: std.atomic.Value(u32) = .init(std.math.maxInt(u32)),
    /// The index of the session's own read slot while it is free, else
    /// none: see `read_slot_try` and `reserve_move`. It stays the session's
    /// while held, past a close, so a later session here gets it back once
    /// it is freed.
    reserve: std.atomic.Value(u32) = .init(none),
    /// See `Vat.session_usage`. Actor only.
    usage: SessionUsage = .{},
    /// The peer hung up while its reader waited for a slot: the reader
    /// waits no more. See `slot_wait_end`.
    slot_wait_ended: std.atomic.Value(bool) = .init(false),
    /// Its reader while it waits for a slot: see `SlotStack.take_or`.
    slot_reader: SlotStack.Reader = .{},
    /// The peer hung up, as a held-back driver saw: see `Vat.hung_up`.
    peer_hung_up: bool = false,
    /// The driver reads no more: see `Vat.input_ended`.
    input_ended: bool = false,
    /// The peer's calls answered `overloaded` most recently, oldest
    /// overwritten first: see `reject_overloaded`.
    refused: [refused_max]Refused = @splat(.{}),
    refused_next: u8 = 0,
    /// Entries of `refused` that name a call.
    refused_count: u8 = 0,
    /// The first parked frame waits for a free slot, not an answer: see
    /// `send_unimplemented`.
    parked_for_slot: bool = false,
    /// `unpark` delivers the parked frames, which `parked` no longer
    /// holds: the reader stays held until it is done. Actor only.
    unparking: bool = false,
    /// The stream, which `shutdown` hangs up: a reader, a writer, or a
    /// handshake blocked on the peer would not end otherwise. The std.Io
    /// driver keeps it while the session is taken; io_uring, during the
    /// transport's handshake.
    stream: ?Io.net.Stream = null,
    /// Orders `shutdown`'s hang-up before the driver closes `stream`.
    stream_lock: Io.Mutex = .init,
};

/// Holds a std.Io reader back while its session has a call parked, and
/// while it has read `window_max` frames the actor has not taken yet,
/// so a parked session holds at most that many slots. A reader that waited
/// for the actor goes on once the actor took half of those, so it waits
/// once per half, not once per frame. Each side writes its own cache line,
/// the reader looks at the actor's count only when its last look leaves no
/// room, and the actor looks for a waiting reader only each half: a reader
/// waits with at least a whole one ahead, so a look at the end of a half
/// it is in finds it.
const ReadGate = struct {
    /// Reader: frames it posted, and the actor's count at its last look.
    posted: std.atomic.Value(u32) align(std.atomic.cache_line) = .init(0),
    taken_seen: u32 = 0,
    /// Actor: frames it took, and those left in the half.
    taken: std.atomic.Value(u32) align(std.atomic.cache_line) = .init(0),
    half_left: u32 = 0,
    paused: std.atomic.Value(bool) align(std.atomic.cache_line) = .init(false),
    waiting: std.atomic.Value(bool) = .init(false),
    mutex: Io.Mutex = .init,
    moved: Io.Condition = .init,

    /// Reader: waits until it may read another frame, and returns true. A
    /// reader that is not `watched` returns false instead once paused, to
    /// watch its connection while it waits. It may read ahead `cap` frames,
    /// or fewer while `window` is smaller, both of which it looks at again
    /// on each wake: the actor wakes it when the window changes.
    fn wait(
        gate: *ReadGate,
        io: Io,
        cap: *const std.atomic.Value(u32),
        window: *const std.atomic.Value(u32),
        watched: bool,
    ) Io.Cancelable!bool {
        const max = @min(cap.load(.monotonic), window.load(.monotonic));
        if (!gate.paused.load(.acquire)) {
            const posted = gate.posted.load(.monotonic);
            if (posted -% gate.taken_seen < max) return true;
            gate.taken_seen = gate.taken.load(.acquire);
            if (posted -% gate.taken_seen < max) return true;
        }
        try gate.mutex.lock(io);
        defer gate.mutex.unlock(io);
        // Set before the look below, so an actor that moves the gate after
        // that look sees it and signals.
        gate.waiting.store(true, .seq_cst);
        defer gate.waiting.store(false, .monotonic);
        while (gate.blocked(@min(cap.load(.seq_cst), window.load(.seq_cst)) / 2)) {
            if (!watched and gate.paused.load(.seq_cst)) return false;
            try gate.moved.wait(io, &gate.mutex);
        }
        return true;
    }

    /// Reader: about to post a frame, or it failed to (`count` -1).
    fn post(gate: *ReadGate, count: i2) void {
        const posted = gate.posted.load(.monotonic);
        gate.posted.store(if (count > 0) posted +% 1 else posted -% 1, .release);
    }

    /// Actor: took a frame. At the end of each half of `max`, wakes a
    /// reader waiting for room.
    fn take(gate: *ReadGate, io: Io, max: u32) void {
        const taken = gate.taken.load(.monotonic) +% 1;
        // `max` shrinks as sessions open: a half counted against a larger
        // one could outlast the frames a waiting reader read.
        gate.half_left = @min(gate.half_left, @max(1, max / 2));
        if (gate.half_left > 1) {
            gate.half_left -= 1;
            return gate.taken.store(taken, .release);
        }
        gate.half_left = @max(1, max / 2);
        gate.taken.store(taken, .seq_cst);
        gate.wake(io, max);
    }

    /// Actor. A reader waiting for the actor wakes, to watch its connection.
    fn pause(gate: *ReadGate, io: Io) void {
        gate.paused.store(true, .seq_cst);
        if (!gate.waiting.load(.seq_cst)) return;
        gate.mutex.lockUncancelable(io);
        defer gate.mutex.unlock(io);
        gate.moved.signal(io);
    }

    /// Actor.
    fn @"resume"(gate: *ReadGate, io: Io, max: u32) void {
        gate.paused.store(false, .seq_cst);
        gate.wake(io, max);
    }

    fn wake(gate: *ReadGate, io: Io, max: u32) void {
        if (!gate.waiting.load(.seq_cst) or gate.blocked(max / 2)) return;
        gate.mutex.lockUncancelable(io);
        defer gate.mutex.unlock(io);
        gate.moved.signal(io);
    }

    fn blocked(gate: *ReadGate, ahead_max: u32) bool {
        if (gate.paused.load(.seq_cst)) return true;
        return gate.posted.load(.seq_cst) -% gate.taken.load(.seq_cst) > ahead_max;
    }
};

/// Sessions to visit, each once, oldest first. Actor only.
const SessionSet = struct {
    /// A ring, oldest first.
    items: []u16,
    listed: []bool,
    head: u32 = 0,
    count: u32 = 0,

    fn init(a: Allocator, n: u16) Allocator.Error!SessionSet {
        const listed = try a.alloc(bool, n);
        @memset(listed, false);
        return .{ .items = try a.alloc(u16, n), .listed = listed };
    }

    fn add(set: *SessionSet, session: u16) void {
        if (set.listed[session]) return;
        assert(set.count < set.items.len);
        set.listed[session] = true;
        const at = set.head + set.count;
        set.items[if (at >= set.items.len) at - set.items.len else at] = session;
        set.count += 1;
    }

    fn pop(set: *SessionSet) ?u16 {
        if (set.count == 0) return null;
        set.count -= 1;
        const session = set.items[set.head];
        set.head += 1;
        if (set.head == set.items.len) set.head = 0;
        assert(set.listed[session]);
        set.listed[session] = false;
        return session;
    }
};

pub const Command = union(enum) {
    /// A call built in a slot, with its target and promise set.
    call: u32,
    /// A bootstrap, by the pipeline client on its result, to link.
    bootstrap: struct { session: u16, client: Client },
    /// A pipeline client a task made, to link: see `pipeline_link`.
    link: Client,
    drop_promise: Handle,
    /// Clients lost their last reference: see `dropped`.
    dropped,
    /// An unsent request.
    discard: u32,
    /// A deferred call finished with the results in `result`. Its failure,
    /// if any, is in its promise. Carries the handle's reference to the
    /// params.
    deferred_return: struct { promise: Handle, result: u32, failed: bool, params: u32 },
    /// A deferred call ended with the call built in `slot`: see `tail_start`.
    /// Carries the handle's reference to the params.
    tail: struct { promise: Handle, slot: u32, params: u32 },
    /// A handle's reference to the params of a call that ended without it.
    params_end: u32,
    /// A deferred call's pipeline, built in `slot`: see `pipeline_start`.
    pipeline: struct { promise: Handle, slot: u32 },
    frame: struct { session: u16, slot: u32 },
    written: u32,
    /// A driver wrote `count` of the session's `Return` records.
    returns_written: struct { session: u16, count: u32 },
    /// A driver took the session from the free list, to attach with
    /// `context`: see `Transport.context`.
    open: struct { session: u16, context: ?*anyopaque = null },
    /// The connection failed or ended. The driver stops writing.
    disconnected: u16,
    /// A driver held back from reading saw the peer hang up, and may still
    /// have frames to read: see `hung_up`.
    hung_up: u16,
    /// The driver reads no more from the peer: its stream ended or failed.
    /// See `input_ended`.
    read_ended: u16,
    /// The peer sent a frame the vat refuses to read: see `frame_bytes`.
    /// The driver reads no more, and stops writing once the `Abort` is out.
    refused: u16,
    /// The peer sent a WebSocket text message, which C++'s
    /// `WebSocketMessageStream` fails on: as `refused`.
    refused_text: u16,
    /// The driver is done with the session: every slot it wrote is back.
    closed: u16,
    /// Stop: closes every outbox, so writers end, and then the inbox.
    shutdown,
    /// Fill in the usage and wake its task: see `sync`.
    sync: *Sync,
    /// Fill in the metrics and wake its task: see `metrics`.
    metrics: *Snapshot(Metrics),
    /// Fill in a session's usage and wake its task: see `session_usage`.
    session_usage: *Snapshot(SessionUsage),
    /// A promise made by `promise_client` resolves to `to`. Carries a
    /// reference to each.
    resolve: struct { node: Client, to: Client },
    /// A probe set up by `local_server`.
    probe: u32,
    /// Its task was canceled: finish the probe if it still waits.
    probe_cancel: Handle,
};

/// What a vat's tables hold at one moment, for tests and monitoring.
pub const Usage = struct {
    sessions: u32 = 0,
    clients: u32 = 0,
    promises: u32 = 0,
    slots: u32 = 0,
    probes: u32 = 0,
    /// Frames queued for peers and frames handled from them, over the
    /// vat's life: a peer whose counts match has nothing in flight.
    frames_sent: u64 = 0,
    frames_received: u64 = 0,
    /// Calls whose methods deferred their return and have not finished:
    /// tasks that will post to the vat later, which no barrier can order.
    deferred: u32 = 0,
    /// Deferred handles not yet ended, each holding its call's params,
    /// even once the call ended: see `rpc.Call.defer_return`.
    handles: u32 = 0,
    /// Frames held back, counted in `frames_received`: see
    /// `Session.parked`.
    parked: u32 = 0,
};

const Sync = struct {
    usage: Usage = .{},
    event: Io.Event = .unset,
};

fn Snapshot(comptime T: type) type {
    return struct {
        session: u16 = 0,
        value: T = .{},
        event: Io.Event = .unset,
    };
}

allocator: Allocator,
io: Io,
options: Options,
/// Hashes the ids a peer chooses, keyed so it cannot choose colliding ones.
ids: IdContext = .{ .seed = 0 },
/// Every session's answers, by `answer_key`: see `Session.answers_count`.
answers: std.ArrayHashMapUnmanaged(u64, u32, AnswerContext, false) = .empty,
/// Slots, each for one whole message.
slots: []Slot,
slots_free: SlotStack,
/// Slots the actor freed, which it takes back first: on a server most
/// slots then never leave the actor's core. Spilled to `slots_free` when
/// full, which can happen in the middle of a batch, and after each batch of
/// commands, so a task waiting for a slot waits no longer than the batch.
/// Actor only.
slots_cache: [slots_cache_max]u32 = undefined,
slots_cached: u32 = 0,
/// Promises the actor freed and keeps for itself, as `slots_cache`.
promises_cache: [slots_cache_max]u32 = undefined,
promises_cached: u32 = 0,
/// Probes, named in lists by `slots.len` plus their index.
probes: []Probe,
probe_free: Io.Queue(u32),
/// Probes `local_server` holds: see `probes_count`.
probes_local: std.atomic.Value(u32) = .init(0),
bytes_buffer: []align(std.heap.page_size_min) u8,
clients: []ClientEntry,
client_free: Io.Queue(u32),
promises: []PromiseEntry,
promise_free: Io.Queue(u32),
sessions: []Session,
session_free: Io.Queue(u16),
inbox: Io.Queue(Command),
/// Commands that server methods and release hooks posted, in order: they
/// run on the actor, which alone empties the inbox. Applied after the
/// command the actor is on. Actor only.
later: []Command = &.{},
later_head: u32 = 0,
later_count: u32 = 0,
/// Whether `apply_later` runs: commands it applies post for the next
/// one, not for nested ones.
later_applying: bool = false,
/// Orders a task ending a deferred call before or after a shutdown or the
/// failure of the method that deferred it: see `PromiseEntry.deferred_held`.
deferred_lock: Io.Mutex = .init,
/// Clients whose last reference is gone. Each client is in it at most once,
/// so it holds them all and putting never waits: releasing a client is safe
/// on the actor, which could deadlock waiting for room in its own inbox.
dropped: Io.Queue(u32),
/// Called after `post`, for drivers that must wake their loop.
wake: ?struct { ctx: *anyopaque, function: *const fn (ctx: *anyopaque) void } = null,
/// The bootstrap capability's client, made on first use and held by the vat.
bootstrap_client: u32 = none,
/// A task waiting for a result spins before it sleeps only while fewer
/// than this many others wait, spinning or asleep, so at most this many
/// spin. Set by a driver whose actor runs on a thread of its own: one
/// fewer than the cores, which the actor needs too. More spinners would
/// take the cores the actor and the woken tasks need.
spinners_max: u32 = 0,
/// Tasks waiting for a result, spinning or asleep.
waiters: std.atomic.Value(u32) = .init(0),
/// Recent waits for results that were not done yet, in nanoseconds: a
/// moving average that tasks update without ordering, as a hint.
wait_ns: std.atomic.Value(u32) = .init(0),
/// Promises completed this turn whose waiters wake at its end, together:
/// a woken task then finds the rest of the batch done instead of sleeping
/// again for each result.
wakes: []Handle = &.{},
wakes_count: u32 = 0,
/// Sessions with an abort waiting: see `Session.abort`.
aborts: SessionSet = undefined,
/// Tail calls to deliver once the actor finishes what it is doing, linked
/// through their slots, so a chain of tail calls to local servers runs
/// one at a time instead of each inside the last: see `tail_start`.
tails: List = .{},
/// Calls to deliver once the redeliveries running return: see
/// `redeliver_list`.
ready: List = .{},
/// Nodes whose local server's stream call ended, linked through
/// `NodeStream.due_next`: see `servers_redeliver`.
servers_due: u32 = none,
/// Redeliveries running, one inside another.
redelivering: u32 = 0,
/// Peers' disembargoes waiting to be reflected: see `reflections_max`.
reflections: u32 = 0,
/// Frames queued for every peer, and frames handled from them.
frames_sent: u64 = 0,
frames_received: u64 = 0,
/// The counters `metrics` reports. Actor only.
counted: Metrics = .{},
/// Sessions `session_try_take` refused. Any task.
sessions_refused: std.atomic.Value(u64) = .init(0),
/// Deferred calls not finished yet: see `Usage.deferred`.
deferred: u32 = 0,
/// Answers sessions keep beyond `calls_max` each: see `answers_shared_max`.
answers_shared: u32 = 0,
/// Sessions with parked frames that may go on: an answer ended, a reply
/// was written, or a slot freed. See `unpark`.
unparks: SessionSet = undefined,
/// Sessions with `waiting_due` set: see `send_due`.
due: SessionSet = undefined,
/// Sessions whose first parked frame waits for a free slot, oldest first:
/// retried after each command's turns while a slot is free. Some may wait
/// no more.
slot_parked: SessionSet = undefined,
/// Sessions a driver on the actor must look at again: see `touch`. Only
/// the io_uring driver turns it on and takes from it.
touched: SessionSet = undefined,
touch_enabled: bool = false,
/// Slots not free: built in, by any task, or read into, until the actor
/// frees them. For `metrics`.
slots_used: std.atomic.Value(u32) = .init(0),
/// `unwritten_cap`, fixed once the slots are made.
unwritten_limit: u32 = 0,
/// The frames a std.Io reader reads ahead: `live_window`, which the actor
/// stores as sessions open and close.
window_max: std.atomic.Value(u32) = .init(0),
/// Slots left past the sessions' read slots, with `slots_max` set, for
/// results and frames read ahead: see `live_window`.
read_slots: ?u32 = null,
/// Sessions open, from `open_session` to `free_session`. Actor only.
live: u32 = 0,
/// Slots freed on the actor, let go by the frame a driver holds one for,
/// or given back by the io_uring driver, over the vat's life: a driver
/// retries the connections that found none once it changes. Wraps.
slots_freed: u32 = 0,
/// The vat got `shutdown`: calls to local servers and promises fail.
/// Atomic where `stream_keep` reads it, from an attaching task.
stopping: bool = false,
/// The inbox closed: tasks fail at once instead of taking entries that
/// nothing would free any more.
closed: std.atomic.Value(bool) = .init(false),
/// Deferred handles not yet ended, which may still read their params:
/// `deinit` keeps the slots then. Any task.
handles: std.atomic.Value(u32) = .init(0),
/// Nodes peers' messages made, in open sessions or orphaned by closed
/// ones: at most `sessions_max` shares, so orphans kept alive by local
/// code never take the local share.
peer_nodes: u32 = 0,
/// Why the peer being handled broke the protocol.
violation: []const u8 = "",
arena: std.heap.ArenaAllocator,
/// Bytes of the tables `init` allocated, message buffers aside: what a
/// host pays per vat beyond `slots_max * (message_bytes_max + 16)`. The arena
/// reserves more address space ahead, which takes no memory until used.
table_bytes: usize = 0,

/// Slots for whole messages: for each session, two per call out (the call,
/// and the results), the frames a parked session holds (see
/// `read_ahead_max`), and two spares; for the answers of the whole vat,
/// three per answer in flight (the params, a pipeline the server sets, and
/// the results) and one per other answer kept for its `Finish` (the
/// results), the shared ones; and one per call for local calls.
pub fn slots_count(o: Options) u32 {
    if (o.slots_max) |count| return count;
    const n: u64 = o.sessions_max;
    const c: u64 = o.calls_max;
    return index_count(n * (5 * c + read_ahead_max(o) + 2) + answers_shared_max(o) + c);
}

/// The fewest slots `init` allows: a read slot for each session, and two
/// for each call, so that half of them, a session's share past which its
/// reader is held (see `unwritten_cap`), still holds all its calls in
/// flight and one reply. With less, a peer whose calls wait on its own
/// replies to the vat's calls would hold its reader before it read them.
pub fn slots_min(o: Options) u32 {
    return o.sessions_max + 2 * @as(u32, o.calls_max);
}

/// Frames a driver hands the actor ahead of its replies: io_uring's budget
/// for each turn, and the most a std.Io reader reads ahead, which reads
/// fewer with `slots_max` set and many sessions open.
pub fn read_ahead_max(o: Options) u32 {
    return o.calls_max;
}

/// Frames a std.Io reader reads ahead, each in a slot of its own: with
/// `slots_max` set, what is left for each session open once every session
/// holds its read slot and each open one `calls_max` results, so frames
/// read ahead do not take the slots results need, as io_uring's frames,
/// read in place, do not. At least 2, and `read_ahead_max` at most.
fn live_window(vat: *const Vat) u32 {
    const o = vat.options;
    const slots = vat.read_slots orelse return read_ahead_max(o);
    const open: u64 = @max(1, vat.live);
    const left = (slots -| open * o.calls_max) / open;
    return @intCast(@min(read_ahead_max(o), @max(2, left)));
}

/// Sessions opened or closed: the window each reads ahead moves. A reader
/// whose window grew wakes once the actor took half of what it read.
fn live_moved(vat: *Vat) void {
    vat.window_max.store(vat.live_window(), .seq_cst);
}

/// Answers the vat keeps over all sessions, in flight or returned and
/// waiting for their `Finish`: `calls_max` reserved for each session, and
/// `answers_shared_max` more.
pub fn answers_max(o: Options) u32 {
    return index_count(@as(u64, o.sessions_max) * o.calls_max + answers_shared_max(o));
}

/// Answers a session keeps beyond its `calls_max`, taken from a pool all
/// sessions share, as a client that holds many responses at once needs.
/// One peer can take at most this pool, never another session's own
/// `calls_max`, so its calls in flight are never refused for another peer.
/// A call that finds neither is answered `overloaded`: holding it back
/// would wait for `Finish`es that come after it.
pub fn answers_shared_max(o: Options) u32 {
    return o.answers_shared_max orelse index_count(@as(u64, o.sessions_max) * o.calls_max);
}

/// Answers one session may keep: its own, and the shared pool up to its
/// share of slots. Each answer holds a slot, for its results or its params,
/// and a running call may hold both; with its `read_ahead_max` frames and
/// two more, a session holds at most 7C + 2 slots, so no peer takes the
/// slots other sessions read and answer with. With `slots_max` set, a
/// session keeps at most half the shared slots' worth, as `unwritten_cap`
/// holds its replies: at least its `calls_max`, as `slots_min` leaves
/// `2 * calls_max` shared slots.
pub fn answers_per_session_max(o: Options) u32 {
    var share = 5 * @as(u64, o.calls_max);
    if (o.slots_max) |count| share = @min(share, (count - o.sessions_max) / 2);
    return index_count(@min(share, @as(u64, o.calls_max) + answers_shared_max(o)));
}

/// Nodes a session's messages may make: imports, and pipelines and broken
/// capabilities the peer names. More fail the message that needs them.
fn nodes_per_session(o: Options) u32 {
    return @as(u32, o.caps_max) + 2 * @as(u32, o.calls_max);
}

/// Nodes of the whole vat: each session's share, and one more for local
/// use.
fn clients_count(o: Options) u32 {
    return index_count((@as(u64, o.sessions_max) + 1) * nodes_per_session(o));
}

/// Promises of the whole vat: one per question on each session, one per
/// answer of `answers_max`, and two per call for local calls.
fn promises_count(o: Options) u32 {
    const c: u64 = o.calls_max;
    return index_count(@as(u64, o.sessions_max) * c + answers_max(o) + 2 * c);
}

/// Probes `local_server` may hold at once. More are overloaded.
fn probes_local_max(o: Options) u32 {
    return index_count((@as(u64, o.sessions_max) + 1) * o.calls_max);
}

/// A peer's disembargoes waiting to be reflected, over all sessions. Each
/// waits behind an embargo on an answer this vat forwarded to a far peer,
/// which has `calls_max` such embargoes: one peer's paths may wait behind
/// every other peer's. One peer may take all but `calls_max` of them, so
/// the others keep a share.
fn reflections_max(o: Options) u32 {
    return index_count(@as(u64, o.sessions_max) * o.calls_max);
}

fn reflections_per_session_max(o: Options) u32 {
    return @max(o.calls_max, reflections_max(o) - o.calls_max);
}

/// Probes of the whole vat: the local ones, and `reflections_max`.
fn probes_count(o: Options) u32 {
    return index_count(@as(u64, probes_local_max(o)) + reflections_max(o));
}

/// A count of entries named by `u32` indexes, which keep `none` free, or
/// `none` when there would be too many: see `options_fit`.
fn index_count(count: u64) u32 {
    return if (count < none) @intCast(count) else none;
}

/// Whether every table the options size has fewer entries than `none`,
/// and a slot fewer bytes.
/// Each count is at most the largest sums here, which `init` sizes.
fn options_fit(o: Options) bool {
    const slots: u64 = slots_count(o);
    const promises: u64 = promises_count(o);
    const clients: u64 = clients_count(o);
    const records: u64 = records_limit(o);
    const largest = [_]u64{
        @as(u64, o.message_bytes_max) + echo_room,
        answers_per_session_max(o),
        slots + 2 * @as(u64, probes_count(o)),
        slots + records + 1,
        std.math.ceilPowerOfTwoAssert(u64, records + 1), // `records_order`
        slots + 2 * promises + 2 * clients,
    };
    for (largest) |count| if (count >= none) return false;
    return true;
}

/// Records a session may have unwritten, beyond its slots, from a peer
/// that reads: a return per call in flight (`calls_max`, as `answers_full`
/// counts each until its `Return` is written), a finish
/// per call out, a release per import and a resolve per export, a
/// disembargo per embargo of either share, a reflection of each disembargo
/// of a peer with as many embargoes as this vat, a release per capability
/// refused for a full import table in the calls and returns not yet
/// written (`calls_max` each way), and a few more. Records past these come
/// from a peer that sends faster than it reads, which aborts.
fn records_per_session(o: Options) u32 {
    const c: u64 = o.calls_max;
    const refused = 2 * c * o.caps_per_message_max;
    return index_count(5 * c + 2 * @as(u64, o.caps_max) + nodes_per_session(o) + 4 + refused);
}

/// Reasons a session's records may carry at once: a `Return` per call in
/// flight, a `Resolve` per capability exported to it, and an `Abort`. A
/// record that finds none free sends its exception's kind as the reason.
/// Indexed in u16, below `reason_none`.
fn reasons_per_session(o: Options) u32 {
    return @min(reason_none, @as(u32, o.calls_max) + o.caps_max + 1);
}

/// Most handles a driver takes from an outbox before it is done with them.
pub const write_batch_max = 64;

/// Records a session may have in use or waiting: `records_per_session`,
/// and those its driver took and is not done with. Records are admitted
/// only below it, and an `Abort` needs no room.
fn records_limit(o: Options) u32 {
    return index_count(@as(u64, records_per_session(o)) + write_batch_max);
}

/// Handles a session's outbox can hold: the slots it may leave unwritten
/// (`send_slot` aborts past them, and a slot counts until `.written`, after
/// the driver took its handle), every record in use, and an `Abort`.
fn outbox_count(vat: *const Vat) u32 {
    const o = vat.options;
    return index_count(@as(u64, slots_unwritten_max(o)) + records_limit(o) + 1);
}

/// Bytes of the segment table before a built message's one segment.
const header_room = 8;

/// Bytes of each slot past `message_bytes_max`: an `unimplemented` echo
/// wraps the frame it carries in a root and a `Message`, 16 bytes more.
const echo_room = 16;

fn slot_size(o: Options) u32 {
    return o.message_bytes_max + echo_room;
}

/// The first rule of `Options` that `o` breaks, or null: `init` panics
/// with it, save for options whose tables or slots `u32` cannot size, for
/// which it fails `OutOfMemory`. A program that reads its limits from a config file
/// can check them first.
pub fn options_error(o: Options) ?[]const u8 {
    if (o.message_bytes_max < 16 * 1024 or o.message_bytes_max % word_bytes != 0) {
        return "message_bytes_max must be at least 16 KiB and a multiple of 8";
    }
    if (o.sessions_max == 0 or o.sessions_max >= orphan_owner) return "sessions_max out of range";
    if (o.calls_max == 0) return "calls_max must be positive";
    if (o.caps_max == 0) return "caps_max must be positive";
    // A bootstrap's results carry one.
    if (o.caps_per_message_max == 0) return "caps_per_message_max must be positive";
    if (slots_count(o) < slots_min(o)) return "slots_max is below slots_min(options)";
    if (!options_fit(o)) return too_large;
    return null;
}

const too_large = "the options need tables or slots past u32 sizes";

/// Initializes the vat in place. Everything it will use is allocated here,
/// from `gpa`, and freed by `deinit`; nothing is allocated later. Fails
/// with `OutOfMemory` for options whose tables or slots `u32` cannot size.
pub fn init(vat: *Vat, gpa: Allocator, io: Io, options: Options) Allocator.Error!void {
    // Checked in every build mode: a vat with `calls_max = 0` would accept
    // calls it can never answer.
    if (options_error(options)) |rule| {
        if (rule.ptr == too_large.ptr) return error.OutOfMemory;
        std.debug.panic("rpc.Options out of range: {s}", .{rule});
    }
    vat.* = .{
        .allocator = gpa,
        .io = io,
        .options = options,
        .arena = .init(gpa),
        .slots = &.{},
        .slots_free = undefined,
        .probes = &.{},
        .probe_free = undefined,
        .bytes_buffer = &.{},
        .clients = &.{},
        .client_free = undefined,
        .promises = &.{},
        .promise_free = undefined,
        .sessions = &.{},
        .session_free = undefined,
        .inbox = undefined,
        .dropped = undefined,
    };
    comptime assert(@sizeOf(Record) <= 48);
    io.random(std.mem.asBytes(&vat.ids.seed));
    errdefer vat.arena.deinit();
    var counter: TableCounter = .{ .child = vat.arena.allocator() };
    defer vat.table_bytes = counter.bytes;
    const a = counter.allocator();
    try vat.init_slots(a);
    vat.unwritten_limit = vat.unwritten_cap();
    if (options.slots_max) |count| vat.read_slots = count - options.sessions_max;
    vat.window_max.store(vat.live_window(), .monotonic);
    errdefer buffer_free(vat.bytes_buffer);
    const clients_max = clients_count(options);
    const promises_max = promises_count(options);
    vat.clients = try a.alloc(ClientEntry, clients_max);
    @memset(vat.clients, .{});
    vat.client_free = try free_list(u32, a, io, 0, clients_max);
    vat.promises = try a.alloc(PromiseEntry, promises_max);
    @memset(vat.promises, .{});
    vat.promise_free = try free_list(u32, a, io, 0, promises_max);
    vat.wakes = try a.alloc(Handle, promises_max);
    const probes_max = probes_count(options);
    assert(vat.slots.len + probes_max < none);
    vat.probes = try a.alloc(Probe, probes_max);
    @memset(vat.probes, .{});
    vat.probe_free = try free_list(u32, a, io, 0, probes_max);
    // Room for a command per slot, a call, a frame, or a write, and for
    // each probe's start and cancel.
    vat.inbox = .init(try a.alloc(Command, vat.slots.len + 2 * probes_max));
    // What a method or hook posts names a slot (a call, discard, tail,
    // pipeline, or params_end), a promise it drops or ends, or a client it resolves or
    // links, at most twice each.
    vat.later = try a.alloc(Command, index_count(@as(u64, vat.slots.len) +
        2 * @as(u64, promises_max) + 2 * @as(u64, clients_max)));
    vat.dropped = .init(try a.alloc(u32, clients_max));
    try vat.answers.ensureTotalCapacityContext(a, answers_max(options), vat.answer_ids());
    vat.sessions = try a.alloc(Session, options.sessions_max);
    for (vat.sessions, 0..) |*s, i| {
        try vat.init_session(a, s);
        const reserve: u32 = @intCast(vat.slots.len - options.sessions_max + i);
        s.reserve.store(reserve, .monotonic);
        vat.slots[reserve].reserve_of = @intCast(i);
    }
    vat.session_free = try free_list(u16, a, io, 0, options.sessions_max);
    vat.touched = try .init(a, options.sessions_max);
    vat.unparks = try .init(a, options.sessions_max);
    vat.slot_parked = try .init(a, options.sessions_max);
    vat.aborts = try .init(a, options.sessions_max);
    vat.due = try .init(a, options.sessions_max);
}

/// Counts what `init` takes from the arena: see `table_bytes`.
const TableCounter = struct {
    child: Allocator,
    bytes: usize = 0,

    fn allocator(c: *TableCounter) Allocator {
        return .{ .ptr = c, .vtable = &.{
            .alloc = alloc,
            .resize = Allocator.noResize,
            .remap = Allocator.noRemap,
            .free = Allocator.noFree,
        } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const c: *TableCounter = @ptrCast(@alignCast(ctx));
        c.bytes += len;
        return c.child.rawAlloc(len, alignment, ra);
    }
};

pub fn deinit(vat: *Vat) void {
    // A handle never ended may still read its params, in the slots: they
    // stay, a leak, as the contract of `defer_return` is broken.
    if (vat.handles.load(.acquire) > 0) return;
    buffer_free(vat.bytes_buffer);
    vat.arena.deinit();
    vat.* = undefined;
}

/// A queue holding `first..first + count`, for a free list.
fn free_list(comptime T: type, a: Allocator, io: Io, first: u32, count: u32) !Io.Queue(T) {
    var q: Io.Queue(T) = .init(try a.alloc(T, count));
    for (0..count) |i| q.putOneUncancelable(io, @intCast(first + i)) catch unreachable;
    return q;
}

fn init_slots(vat: *Vat, a: Allocator) Allocator.Error!void {
    const o = vat.options;
    const count = slots_count(o);
    vat.bytes_buffer = try buffer_alloc(@as(usize, count) * slot_size(o));
    errdefer buffer_free(vat.bytes_buffer);
    vat.slots = try a.alloc(Slot, count);
    const segments_buffer = try a.alloc([]const u8, @as(usize, count) * segments_per_frame_max);
    const caps_buffer = try a.alloc(Client, @as(usize, count) * o.caps_per_message_max);
    for (vat.slots, 0..) |*slot, i| {
        const message = slot_size(o);
        const caps = o.caps_per_message_max;
        const segments = segments_per_frame_max;
        slot.* = .{
            .bytes = @alignCast(vat.bytes_buffer[i * message ..][0..message]),
            .caps = .{ .clients = caps_buffer[i * caps ..][0..caps], .vat = vat },
            .segments = segments_buffer[i * segments ..][0..segments],
        };
    }
    vat.slots_free = .{ .below = try a.alloc(u32, count) };
    // Taken from the top, so slot 0 first. The last `sessions_max` are the
    // sessions' first read slots: see `read_slot_try`.
    var i = count - o.sessions_max;
    while (i > 0) {
        i -= 1;
        vat.slots_free.put(vat.io, i);
    }
}

/// Reserves the slots' buffer, whose pages become resident only as
/// messages use them. On Linux it is mapped with `MAP_NORESERVE`, so the
/// default heuristic overcommit does not count it until it is touched;
/// strict overcommit (`vm.overcommit_memory=2`) counts all of it. Raw, not
/// from `gpa`: a safe build would fill every byte with `undefined`.
fn buffer_alloc(len: usize) Allocator.Error![]align(std.heap.page_size_min) u8 {
    if (builtin.os.tag == .linux) {
        const prot: std.posix.PROT = .{ .READ = true, .WRITE = true };
        const flags: std.posix.MAP = .{ .TYPE = .PRIVATE, .ANONYMOUS = true, .NORESERVE = true };
        return std.posix.mmap(null, len, prot, flags, -1, 0) catch error.OutOfMemory;
    }
    const page: std.mem.Alignment = .fromByteUnits(std.heap.page_size_min);
    const raw = std.heap.page_allocator.rawAlloc(len, page, @returnAddress()) orelse
        return error.OutOfMemory;
    return @alignCast(raw[0..len]);
}

fn buffer_free(buffer: []align(std.heap.page_size_min) u8) void {
    if (buffer.len == 0) return;
    if (builtin.os.tag == .linux) return std.posix.munmap(buffer);
    const page: std.mem.Alignment = .fromByteUnits(std.heap.page_size_min);
    std.heap.page_allocator.rawFree(buffer, page, @returnAddress());
}

fn init_session(vat: *Vat, a: Allocator, s: *Session) Allocator.Error!void {
    const o = vat.options;
    const records = records_limit(o) + 1;
    s.* = .{
        .waiting_next = try a.alloc(u32, records),
        .outbox = undefined,
        .outbox_buffer = try a.alloc(u32, vat.outbox_count()),
        .records = try a.alloc(Record, records),
        .records_free = try a.alloc(u32, records),
        // A power of two, so the wrapping counters index it in order.
        .records_order = try a.alloc(u32, std.math.ceilPowerOfTwoAssert(u32, records)),
        .reasons = try a.alloc(Failure, reasons_per_session(o)),
        .reasons_free = try a.alloc(u16, reasons_per_session(o)),
    };
    try s.imports.ensureTotalCapacityContext(a, o.caps_max, vat.ids);
    try s.exports.ensureTotalCapacity(a, o.caps_max);
    reset_session(s);
}

/// Empties a session's tables.
fn reset_session(s: *Session) void {
    assert(!s.unparking);
    assert(s.answers_count == 0 and s.answers_head == none);
    assert(s.questions_head == none);
    s.answers_pending = 0;
    s.window.store(std.math.maxInt(u32), .monotonic);
    assert(s.owned == none and s.embargoed == none and s.reflecting == none);
    s.imports.clearRetainingCapacity();
    s.exports.clearRetainingCapacity();
    s.embargoes = 0;
    s.embargoes_forwarded = 0;
    s.nodes = 0;
    assert(s.waiting.is_empty());
    assert(s.waiting_records_count == 0);
    s.waiting_due = false;
    for (s.records_free, 0..) |*at, i| at.* = @intCast(i);
    s.records_free_count = @intCast(s.records_free.len);
    for (s.reasons_free, 0..) |*at, i| at.* = @intCast(i);
    s.reasons_free_count = @intCast(s.reasons_free.len);
    s.questions = 0;
    s.outbox = .init(s.outbox_buffer);
    s.records_put = 0;
    s.records_reclaimed = 0;
    s.records_done.store(0, .monotonic);
    // Its driver returned every slot and record it was given.
    assert(s.slots_unwritten == 0);
    assert(s.returns_unwritten == 0);
    s.abort = null;
    s.stream = null;
    s.peer_hung_up = false;
    s.slot_wait_ended.store(false, .monotonic);
    s.usage = .{};
    s.input_ended = false;
    s.refused = @splat(.{});
    s.refused_next = 0;
    s.refused_count = 0;
    assert(s.parked.is_empty());
    assert(!s.parked_for_slot);
    assert(!s.gate.paused.load(.monotonic));
    // Its reader is done: the actor took every frame it posted.
    s.gate.posted.store(0, .monotonic);
    s.gate.taken_seen = 0;
    s.gate.taken.store(0, .monotonic);
    s.gate.half_left = 0;
    s.state = .free;
}

// ---------------------------------------------------------------------------
// Commands

/// Hands `command` to the actor. Waits while the inbox is full.
pub fn post(vat: *Vat, io: Io, command: Command) Error!void {
    vat.inbox.putOne(io, command) catch |err| switch (err) {
        error.Closed => return error.Closed,
        error.Canceled => return error.Canceled,
    };
    if (vat.wake) |w| w.function(w.ctx);
}

/// Like `post`, for cleanup that must not be skipped.
pub fn post_uncancelable(vat: *Vat, io: Io, command: Command) void {
    if (vat.in_method()) return vat.post_in_method(command) catch {};
    vat.inbox.putOneUncancelable(io, command) catch return;
    if (vat.wake) |w| w.function(w.ctx);
}

/// Posts from a server method or release hook, which runs on the actor:
/// waiting for room in the inbox would wait for itself, so every command
/// goes to `later`. None goes to the inbox even when it has room: the
/// actor applies `later` first, so a later post would overtake it.
fn post_in_method(vat: *Vat, command: Command) error{Closed}!void {
    assert(vat.in_method());
    if (vat.closed.load(.acquire)) return error.Closed;
    assert(vat.later_count < vat.later.len);
    const len: u32 = @intCast(vat.later.len);
    vat.later[(vat.later_head + vat.later_count) % len] = command;
    vat.later_count += 1;
}

/// Applies what methods and hooks had posted to `later` when it began.
/// What they post meanwhile waits for the next call, after the inbox has
/// had a turn: a method that posts to itself would starve it. Drivers
/// call it after each batch and do not sleep while `later_count > 0`.
/// Actor only, outside any method: the commands may end the calls and
/// free the lists that a method runs inside.
pub fn apply_later(vat: *Vat) void {
    if (vat.in_method() or vat.later_applying) return;
    vat.later_applying = true;
    defer vat.later_applying = false;
    const len: u32 = @intCast(vat.later.len);
    for (0..vat.later_count) |_| {
        const command = vat.later[vat.later_head];
        vat.later_head = (vat.later_head + 1) % len;
        vat.later_count -= 1;
        vat.apply(command);
    }
}

/// Waits until the std.Io reader of `session` may read another frame, see
/// `ReadGate`, and returns true; the reader then posts it, or calls
/// `read_unpost`. A reader not `watched` gets false once the session is
/// held (see `read_allowed`), and should watch its connection for the end
/// while it waits again: nothing else would see the peer hang up.
pub fn read_wait(vat: *Vat, io: Io, session: u16, watched: bool) Io.Cancelable!bool {
    const s = &vat.sessions[session];
    const gate = &s.gate;
    if (!try gate.wait(io, &vat.window_max, &s.window, watched)) return false;
    gate.post(1);
    return true;
}

/// Frames the std.Io reader of `s` may have read ahead: see
/// `writes_changed`.
fn read_window(vat: *const Vat, s: *const Session) u32 {
    return @min(vat.window_max.load(.monotonic), s.window.load(.monotonic));
}

/// The frame `read_wait` let the reader read was not posted.
pub fn read_unpost(vat: *Vat, session: u16) void {
    vat.sessions[session].gate.post(-1);
}

/// Whether a driver that reads on the actor may read `session` now: no
/// frame of its peer is parked, and its replies do not wait to be written
/// past its share (`writes_held`). Actor only.
pub fn read_allowed(vat: *Vat, session: u16) bool {
    const s = &vat.sessions[session];
    return s.parked.is_empty() and !vat.writes_held(s);
}

/// The driver must look at `s` again: its outbox has entries or closed, or
/// its reading was held or let go. Actor only.
fn touch(vat: *Vat, s: *Session) void {
    if (vat.touch_enabled) vat.touched.add(vat.session_of(s));
}

/// A session `touch` named, for a driver on the actor to look at. Actor
/// only.
pub fn touched_pop(vat: *Vat) ?u16 {
    return vat.touched.pop();
}

fn session_of(vat: *const Vat, s: *const Session) u16 {
    return @intCast((@intFromPtr(s) - @intFromPtr(vat.sessions.ptr)) / @sizeOf(Session));
}

/// Slots of a session's replies left unwritten, with one for each of its
/// calls in flight, which may add one, past which its reader is held: its
/// own read slot and half the shared rest, so a peer that does not read
/// leaves the other half to every other session. It sends no more calls
/// meanwhile, so its replies stop growing; `slots_unwritten_max` aborts
/// only one that grows on regardless, as this vat's calls to it may.
fn unwritten_cap(vat: *const Vat) u32 {
    const shared = vat.slots.len - vat.options.sessions_max;
    return @intCast(@min(slots_unwritten_max(vat.options), 1 + shared / 2));
}

/// Whether `s`'s reader is held for its unwritten replies: see
/// `unwritten_cap`.
fn writes_held(vat: *const Vat, s: *const Session) bool {
    return s.slots_unwritten + s.answers_pending >= vat.unwritten_limit;
}

/// A session's unwritten replies or calls in flight changed. Each frame
/// its reader reads may add one, so it reads ahead only as many as the
/// room left under `unwritten_cap`, and none once that is gone: frames read
/// before it stopped wait in `parked`. Once there is room again, they go
/// first.
inline fn writes_changed(vat: *Vat, s: *Session) void {
    // A driver that reads on the actor has no window, and asks
    // `read_allowed`: only a session held, let go or parked needs a look,
    // and for a std.Io reader, one whose window moved.
    const used = s.slots_unwritten + s.answers_pending;
    if (used < vat.unwritten_limit and !s.gate.paused.load(.monotonic) and
        s.parked.is_empty() and (vat.touch_enabled or s.window.load(.monotonic) ==
        @min(vat.window_max.load(.monotonic), vat.unwritten_limit - used))) return;
    vat.writes_moved(s);
}

/// What `writes_changed` describes, for a session that may be held, let go
/// or parked.
noinline fn writes_moved(vat: *Vat, s: *Session) void {
    if (s.state != .open) return;
    const used = s.slots_unwritten + s.answers_pending;
    const cap = vat.unwritten_limit;
    if (used >= cap) {
        if (!s.gate.paused.load(.monotonic)) vat.touch(s);
        return s.gate.pause(vat.io);
    }
    const window = @min(vat.window_max.load(.monotonic), cap - used);
    const moved = s.window.load(.monotonic) != window;
    // Stored before the gate looks for a waiting reader, which sets
    // `waiting` before it looks at the window.
    if (moved) s.window.store(window, .seq_cst);
    // A reader waiting for room wakes at the end of each half of its window.
    s.gate.half_left = @min(s.gate.half_left, @max(1, window / 2));
    if (!s.parked.is_empty()) {
        vat.unparks.add(vat.session_of(s));
    } else if (s.unparking) {
        // `unpark` resumes the reader once no frame waits.
    } else if (s.gate.paused.load(.monotonic)) {
        s.gate.@"resume"(vat.io, vat.window_max.load(.monotonic));
        vat.touch(s);
    } else if (moved) {
        // A window that grew may let a waiting reader go before the end
        // of a half the actor counts.
        s.gate.wake(vat.io, window);
    }
}

/// Whether commands wait in the inbox or in `later`, or the inbox closed,
/// for a driver about to sleep. Taking the inbox's lock orders this look
/// against every post. Only the actor closes the inbox, so a close needs
/// no wake: the driver looks again instead.
pub fn inbox_pending(vat: *Vat) bool {
    if (vat.later_count > 0) return true;
    const q = &vat.inbox.type_erased;
    q.mutex.lockUncancelable(vat.io);
    defer q.mutex.unlock(vat.io);
    return q.len > 0 or q.putters.first != null or q.closed;
}

/// Applies one command. Actor only.
pub fn apply(vat: *Vat, command: Command) void {
    // Calls that waited for a question never wait for the next command.
    defer assert(vat.due.count == 0);
    defer vat.apply_later();
    defer vat.run_deferred();
    switch (command) {
        .call => |slot| vat.start_call(slot),
        .bootstrap => |b| {
            const e = &vat.clients[b.client.index];
            // Released already, and its promise went with it.
            if (e.generation != b.client.generation or e.kind != .pipeline) return;
            vat.start_bootstrap(b.session, e.kind.pipeline.promise);
            // A tail call the method made to it may have linked it.
            vat.link_posted(b.client);
        },
        .link => |c| vat.link_posted(c),
        .drop_promise => |h| {
            vat.check_promise(h);
            vat.promise_drop(h.index);
        },
        .dropped => vat.drain_dropped(),
        .discard => |slot| {
            // Only unsent messages are discarded: a request's copy that
            // outlived its send names a slot its call still holds.
            assert(vat.slots[slot].state == .building);
            assert(vat.slots[slot].promise.index == none);
            vat.slot_unref(slot);
        },
        .deferred_return => |d| {
            vat.finish_deferred(d.promise.index, d.result, d.failed);
            vat.slot_unref(d.params);
        },
        .params_end => |slot| vat.slot_unref(slot),
        .pipeline => |p| {
            // A shutdown ahead of it, or the method failing after it
            // deferred, may have ended and freed the call.
            const stale = vat.promises[p.promise.index].generation != p.promise.generation;
            if (stale) return vat.slot_unref(p.slot);
            vat.check_promise(p.promise);
            vat.pipeline_start(p.promise.index, p.slot);
        },
        .tail => |t| {
            vat.check_promise(t.promise);
            assert(vat.deferred > 0);
            vat.deferred -= 1;
            vat.tail_start(t.promise.index, t.slot);
            vat.promise_unref(t.promise.index);
            vat.slot_unref(t.params);
        },
        .frame => |f| vat.receive(f.session, f.slot),
        .written => |slot| vat.slot_written(slot),
        .returns_written => |r| vat.returns_written(r.session, r.count),
        .open => |open| vat.open_session(open.session, open.context),
        .disconnected => |session| vat.end_session(session, .init(.disconnected, "disconnected")),
        .hung_up => |session| vat.hung_up(session),
        .read_ended => |session| vat.input_ended(session),
        // As in `rpc.c++`, which fails a message over its size limit.
        .refused => |session| vat.end_session(session, .init(
            .failed,
            "message too large or with too many segments",
        )),
        .refused_text => |session| vat.end_session(session, .init(
            .failed,
            "Unexpected websocket text message; expected only binary messages.",
        )),
        .closed => |session| vat.free_session(session),
        .shutdown => vat.shutdown(),
        .sync => |barrier| vat.count_usage(barrier),
        .metrics => |barrier| vat.count_metrics(barrier),
        .session_usage => |barrier| vat.count_session_usage(barrier),
        .resolve => |r| vat.resolve_local(r.node, r.to),
        .probe => |probe| vat.deliver(@intCast(vat.slots.len + probe)),
        .probe_cancel => |h| vat.cancel_probe(h),
    }
}

/// The peer hung up while its reader was held back. When its calls fill
/// `calls_max`, they may wait on the peer, which can no longer answer: the
/// session ends now, as nothing else would end it. Otherwise its parked
/// calls go once their replies are written, and the reader reads on.
fn hung_up(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    if (s.state != .open) return;
    s.peer_hung_up = true;
    if (!vat.stall_possible(session)) return;
    vat.abort_session(session, .init(.disconnected, "disconnected"));
}

/// The driver reads no more from the peer. The session ends once its
/// parked frames are handled, as a peer that half-closes gets the replies
/// to all it sent. When the peer's calls fill `calls_max`, they may wait on
/// the peer, which can no longer answer: the session ends now, as nothing
/// else would end it.
fn input_ended(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    if (s.state != .open) return;
    s.input_ended = true;
    if (s.parked.is_empty() or vat.stall_possible(session)) {
        vat.end_session(session, .init(.disconnected, "disconnected"));
    }
}

/// The peer hung up while the std.Io reader of `session` waited for a free
/// slot. Messages of every peer may hold the slots, so the wait may never
/// end: the session ends now, and its reader stops waiting, dropping what
/// it did not read. A peer that only half-closed loses the replies to
/// those frames too. Posted first, the end comes before the reader's
/// `read_ended`. Any task.
pub fn slot_wait_end(vat: *Vat, io: Io, session: u16) void {
    vat.post_uncancelable(io, .{ .disconnected = session });
    const s = &vat.sessions[session];
    s.slot_wait_ended.store(true, .seq_cst);
    vat.slots_free.wake(io, &s.slot_reader);
}

/// Whether the peer's parked frames may wait on the peer itself: its calls
/// in flight may wait for replies parked behind them, not only for replies
/// to be written. A frame that waits for a slot may wait on every peer: a
/// peer that is gone gets no reply.
fn stall_possible(vat: *Vat, session: u16) bool {
    const s = &vat.sessions[session];
    if (s.parked.is_empty()) return false;
    if (s.parked_for_slot or s.answers_pending >= vat.options.calls_max) return true;
    // Held for its replies, it reads none of its own: they may be parked.
    return vat.writes_held(s) and s.answers_pending > 0;
}

/// Aborts an open session, and closes its outbox, so its writer ends.
fn end_session(vat: *Vat, session: u16, failure: Failure) void {
    const s = &vat.sessions[session];
    if (s.state == .open) vat.abort_session(session, failure);
    s.outbox.close(vat.io);
    vat.touch(s);
}

/// Shuts `s`'s std.Io stream down, unless its driver closed it or handed
/// it back.
fn stream_hang_up(vat: *Vat, s: *Session) void {
    s.stream_lock.lockUncancelable(vat.io);
    defer s.stream_lock.unlock(vat.io);
    if (s.stream) |stream| stream.shutdown(vat.io, .both) catch {};
}

/// The driver runs on `stream` from now: `shutdown` hangs it up, at once
/// when it already ran.
pub fn stream_keep(vat: *Vat, session: u16, stream: Io.net.Stream) void {
    const s = &vat.sessions[session];
    s.stream_lock.lockUncancelable(vat.io);
    defer s.stream_lock.unlock(vat.io);
    assert(s.stream == null);
    s.stream = stream;
    // `shutdown` sets `stopping` before it takes this lock.
    if (@atomicLoad(bool, &vat.stopping, .acquire)) stream.shutdown(vat.io, .both) catch {};
}

/// The driver is about to close the stream or hand it back.
pub fn stream_forget(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    s.stream_lock.lockUncancelable(vat.io);
    defer s.stream_lock.unlock(vat.io);
    s.stream = null;
}

/// Fails what depended on each connection, ends every writer, and closes
/// the inbox: see `Command.shutdown`.
fn shutdown(vat: *Vat) void {
    @atomicStore(bool, &vat.stopping, true, .release);
    for (vat.sessions, 0..) |*s, i| {
        // What depended on the session fails now, as when the
        // io_uring driver stops: what its reader posts later, such as
        // `read_ended`, finds the inbox closed.
        const failure: Failure = .init(.disconnected, "vat shut down");
        // A writer blocked on a peer that does not read ends only with
        // the stream, also after its session ended, and so does an
        // io_uring handshake on a session taken but not yet open.
        vat.stream_hang_up(s);
        if (s.state == .open) vat.abort_session(@intCast(i), failure);
        s.outbox.close(vat.io);
        vat.touch(s);
    }
    // Nothing would apply a resolution posted later: calls waiting
    // on a local promise fail now.
    for (vat.clients) |*e| if (e.refs.load(.acquire) != refs_free and e.kind == .promise) {
        e.kind = .{ .broken = .init(.disconnected, "vat shut down") };
        vat.redeliver(&e.queued);
    };
    vat.fail_deferred();
    // No session frees on std.Io once the inbox closed: `attach` fails
    // instead of waiting for one.
    vat.session_free.close(vat.io);
    // Nothing frees an entry to a task from now on: a task waiting for one
    // fails `Closed`, as one that asks after this does.
    vat.promises_spill();
    vat.promise_free.close(vat.io);
    vat.slots_free.close(vat.io);
}

/// A barrier: the vat's usage once its actor has applied every command
/// posted before, and freed every client released before. Any task but
/// the actor's.
pub fn sync(vat: *Vat, io: Io) Error!Usage {
    if (vat.in_method()) {
        @panic("a server method waits in sync: only the actor running it could end the wait");
    }
    var s: Sync = .{};
    try vat.post(io, .{ .sync = &s });
    // The actor writes into `s` once it applies the barrier, so a canceled
    // wait still waits for that.
    s.event.wait(io) catch |err| {
        s.event.waitUncancelable(io);
        return err;
    };
    return s.usage;
}

/// The vat's counters and gauges, read through a barrier like `sync`'s.
/// The actor walks every session and its questions.
pub fn metrics(vat: *Vat, io: Io) Error!Metrics {
    var s: Snapshot(Metrics) = .{};
    return vat.snapshot(io, Metrics, &s, .{ .metrics = &s });
}

/// What `session` has read and queued, read through a barrier like
/// `sync`'s.
pub fn session_usage(vat: *Vat, io: Io, session: u16) Error!SessionUsage {
    assert(session < vat.sessions.len);
    var s: Snapshot(SessionUsage) = .{ .session = session };
    return vat.snapshot(io, SessionUsage, &s, .{ .session_usage = &s });
}

fn snapshot(vat: *Vat, io: Io, comptime T: type, s: *Snapshot(T), command: Command) Error!T {
    if (vat.in_method()) {
        @panic("a server method waits for a snapshot: only the actor running it could end it");
    }
    try vat.post(io, command);
    // As in `sync`.
    s.event.wait(io) catch |err| {
        s.event.waitUncancelable(io);
        return err;
    };
    return s.value;
}

fn count_metrics(vat: *Vat, barrier: *Snapshot(Metrics)) void {
    const m = &barrier.value;
    m.* = vat.counted;
    m.sessions_refused = vat.sessions_refused.load(.monotonic);
    for (vat.sessions) |*s| {
        if (s.state == .open) m.sessions_open += 1;
        m.answers_in_flight += s.answers_pending;
        m.answers_held += s.answers_count - s.answers_pending;
        var at = s.questions_head;
        while (at != none) : (at = vat.promises[at].route.question.next) {
            m.questions_in_flight += @intFromBool(!vat.promises[at].route.question.returned);
        }
        records_reclaim(s);
        m.queued_bytes += s.usage.queued_bytes;
        m.queued_messages += s.usage.queued_messages;
        if (s.usage.queued_bytes > m.busiest_queued_bytes) {
            m.busiest_queued_bytes = s.usage.queued_bytes;
            m.busiest_queued_messages = s.usage.queued_messages;
        }
    }
    m.slots_in_use = vat.slots_used.load(.monotonic);
    barrier.event.set(vat.io);
}

fn count_session_usage(vat: *Vat, barrier: *Snapshot(SessionUsage)) void {
    const s = &vat.sessions[barrier.session];
    records_reclaim(s);
    barrier.value = s.usage;
    barrier.event.set(vat.io);
}

/// Tells `Options.on_session`, if set. The hook runs on the actor, as a
/// server method does.
fn session_event(vat: *Vat, event: SessionEvent) void {
    const hook = vat.options.on_session orelse return;
    const outer = method_vat;
    method_vat = vat;
    var told = event;
    told.context = vat.sessions[event.session].context;
    hook.call(hook.context, told);
    method_vat = outer;
}

fn wake_later(vat: *Vat, index: u32) void {
    // A promise reused within a turn can take a second entry.
    if (vat.wakes_count == vat.wakes.len) vat.flush_wakes();
    vat.wakes[vat.wakes_count] = vat.promise_handle(index);
    vat.wakes_count += 1;
}

/// Wakes the tasks waiting for results completed since the last call.
/// Actor only; drivers call it before they wait for more work.
pub fn flush_wakes(vat: *Vat) void {
    for (vat.wakes[0..vat.wakes_count]) |h| {
        const p = &vat.promises[h.index];
        // Freed since, so nobody waits for it.
        if (p.generation != h.generation or p.state != .done) continue;
        if (p.stream.sender) vat.stream_ready(h.index, .done);
        p.event.set(vat.io);
    }
    vat.wakes_count = 0;
}

fn count_usage(vat: *Vat, barrier: *Sync) void {
    // What the actor did before the barrier is visible after it.
    vat.flush_wakes();
    const u = &barrier.usage;
    u.frames_sent = vat.frames_sent;
    u.frames_received = vat.frames_received;
    u.deferred = vat.deferred;
    u.handles = vat.handles.load(.acquire);
    // Clients released by tasks count as free.
    vat.drain_dropped();
    var shared: u32 = 0;
    for (vat.sessions) |*s| shared += vat.answers_beyond_own(s);
    assert(shared == vat.answers_shared);
    for (vat.sessions) |*s| {
        if (s.state != .free) u.sessions += 1;
        var at = s.parked.head;
        while (at != none) : (at = vat.slots[at].next) u.parked += 1;
    }
    // Tasks take entries meanwhile: each is counted by what they write
    // atomically.
    for (vat.clients) |*e| {
        if (e.refs.load(.monotonic) != refs_free) u.clients += 1;
    }
    for (vat.promises) |*p| {
        if (@atomicLoad(@TypeOf(p.state), &p.state, .monotonic) != .free) u.promises += 1;
    }
    for (vat.slots) |*slot| {
        if (@atomicLoad(@TypeOf(slot.state), &slot.state, .monotonic) != .free) u.slots += 1;
    }
    // Tasks take probes meanwhile: the free ones are counted under the
    // lock of their list.
    const free = &vat.probe_free.type_erased;
    free.mutex.lockUncancelable(vat.io);
    u.probes = @intCast(vat.probes.len - free.len / @sizeOf(u32));
    free.mutex.unlock(vat.io);
    barrier.event.set(vat.io);
}

// ---------------------------------------------------------------------------
// Slots

/// Whether a slot is free now, in the actor's cache or to every task: a
/// hint, as a task may take or put one. Actor only.
fn slot_any(vat: *const Vat) bool {
    return vat.slots_cached > 0 or vat.slots_free.any();
}

/// A free slot if one is free now. Actor only.
pub fn slot_try_take(vat: *Vat) ?u32 {
    const index = if (vat.slots_cached > 0) blk: {
        vat.slots_cached -= 1;
        break :blk vat.slots_cache[vat.slots_cached];
    } else vat.slots_free.try_take() orelse return null;
    // A session's read slot is never free to all: see `reserve_put`.
    assert(!vat.slot_reserved(index));
    return index;
}

/// A slot for a driver to read a frame of `session` into, if one is free
/// now: the session's own first, so a reader waiting on an idle peer holds
/// none the vat's other sessions could send from, else the vat's free
/// slots. Actor only.
pub fn read_slot_try(vat: *Vat, session: u16) ?u32 {
    return vat.reserve_take(session) orelse vat.slot_try_take();
}

/// A slot to read a frame of `session` into, if one is free now, as
/// `read_slot_take` takes. Any task.
pub fn read_slot_poll(vat: *Vat, session: u16) ?u32 {
    return vat.reserve_take(session) orelse vat.slots_free.try_take();
}

/// Waits for a slot to read a frame of `session` into: the session's own
/// first, as in `read_slot_try`, else the vat's free slots. Null once the
/// peer hung up meanwhile: see `slot_wait_end`. Any task.
pub fn read_slot_take(vat: *Vat, io: Io, session: u16) Io.Cancelable!?u32 {
    const s = &vat.sessions[session];
    const free = &vat.slots_free;
    return free.take_or(io, &s.reserve, &s.slot_wait_ended, &s.slot_reader);
}

/// A driver gives back a free slot it took to read into and did not use.
pub fn slot_give(vat: *Vat, io: Io, index: u32) void {
    if (vat.slot_reserved(index)) return vat.reserve_put(io, index);
    vat.slots_free.put(io, index);
}

fn slot_reserved(vat: *const Vat, index: u32) bool {
    return vat.slots[index].reserve_of != no_owner;
}

/// The session's own read slot, if it is free now. Any task.
pub fn reserve_take(vat: *Vat, session: u16) ?u32 {
    const s = &vat.sessions[session];
    const index = s.reserve.swap(none, .acquire);
    return if (index == none) null else index;
}

/// A session's read slot is free again: a reader waiting on it goes on.
fn reserve_put(vat: *Vat, io: Io, index: u32) void {
    const s = &vat.sessions[vat.slots[index].reserve_of];
    const before = s.reserve.swap(index, .seq_cst);
    assert(before == none);
    vat.slots_free.wake(io, &s.slot_reader);
}

/// A call read into `session`'s own read slot, `index`, holds it until it
/// returns, while the session's reader may need a slot to read the frames
/// that free others, such as `Finish`es, when every shared one is held:
/// a free shared slot becomes the session's own instead, and `index` a
/// shared one. False when none is free. Actor only.
fn reserve_move(vat: *Vat, session: u16, index: u32) bool {
    const s = &vat.sessions[session];
    assert(vat.slots[index].reserve_of == session);
    assert(s.reserve.load(.monotonic) == none);
    const free = vat.slot_try_take() orelse return false;
    assert(free != index);
    assert(vat.slots[free].state == .free and vat.slots[free].refs == 0);
    vat.slots[index].reserve_of = no_owner;
    vat.slots[free].reserve_of = session;
    vat.reserve_put(vat.io, free);
    assert(!vat.slot_reserved(index));
    return true;
}

/// Hands the slots and promises the actor holds free (`promises_spill`)
/// to every task. Actor only, after each batch of commands.
pub fn slots_spill(vat: *Vat) void {
    vat.promises_spill();
    if (vat.slots_cached == 0) return;
    vat.slots_free.put_all(vat.io, vat.slots_cache[0..vat.slots_cached]);
    vat.slots_cached = 0;
}

/// Starts building a message in a free slot, with one reference.
fn slot_build(vat: *Vat, index: u32) void {
    vat.slot_build_to(index, vat.options.message_bytes_max);
}

/// As `slot_build`, for a message of up to `size` bytes.
fn slot_build_to(vat: *Vat, index: u32, size: u32) void {
    const slot = &vat.slots[index];
    assert(size <= slot.bytes.len);
    assert(slot.state == .free);
    assert(slot.refs == 0 and !slot.writing);
    // The message is one segment, the whole slot: the builder only ever
    // allocates in its last segment, so a second one would strand the room
    // left in the first. The builder keeps that one in its own list, so
    // its allocator has nothing to give.
    slot.builder = .init_buffer(.failing, @alignCast(slot.bytes[header_room..size]));
    slot.builder.cap_table = &slot.caps;
    slot.builder.bounded = true;
    slot.caps.count = 0;
    // The actor counts slots in use: see `count_usage`.
    @atomicStore(@TypeOf(slot.state), &slot.state, .building, .monotonic);
    _ = vat.slots_used.fetchAdd(1, .monotonic);
    slot.reader_ready = false;
    slot.refs = 1;
    slot.next = none;
    slot.target = .{};
    slot.promise = .{};
}

/// The message in a slot, to read through a copy: the copy gets its own
/// traversal budget, and the slot's reader is never changed once set.
fn slot_reader(vat: *Vat, index: u32) *layout.MessageReader {
    const slot = &vat.slots[index];
    if (slot.reader_ready) return &slot.reader;
    slot.reader_ready = true;
    switch (slot.state) {
        .frame => {},
        .building => {
            // See `slot_build`: one segment.
            assert(slot.builder.segment_count() == 1);
            slot.segments[0] = slot.builder.segment(0);
            slot.reader = layout.MessageReader.init(slot.segments[0..1], vat.options.reader) catch
                unreachable; // Built segments are whole words.
        },
        .free => unreachable,
    }
    slot.reader.cap_table = &slot.caps;
    return &slot.reader;
}

/// Makes a result slot readable by the tasks a promise wakes.
fn slot_publish(vat: *Vat, index: u32) void {
    _ = vat.slot_reader(index);
}

fn slot_unref(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    assert(slot.refs > 0);
    slot.refs -= 1;
    if (slot.refs == 0) {
        vat.release_caps(index);
        if (!slot.writing) return vat.slot_free(index);
        // A driver holding it for the frames after this one may take it
        // back: see `slot_reclaim`.
        vat.slots_freed +%= 1;
    }
}

/// Drops the slot's capabilities, which no reader of it may use afterwards.
fn release_caps(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    for (slot.caps.items()) |c| vat.client_unref(c);
    slot.caps.count = 0;
    if (!slot.target.is_null()) vat.client_unref(slot.target);
    slot.target = .{};
}

fn slot_written(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    assert(slot.writing);
    slot.writing = false;
    if (slot.out_session != no_owner) {
        const s = &vat.sessions[slot.out_session];
        unqueue(s, slot_frame_bytes(slot.bytes));
        s.slots_unwritten -= 1;
        vat.writes_changed(s);
        if (slot.out_return) vat.returns_written(slot.out_session, 1);
        slot.out_session = no_owner;
        slot.out_return = false;
    }
    if (slot.refs == 0) vat.slot_free(index);
}

fn slot_free(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    assert(slot.refs == 0 and !slot.writing);
    assert(slot.caps.count == 0);
    assert(slot.state != .free);
    slot.state = .free;
    _ = vat.slots_used.fetchSub(1, .monotonic);
    vat.slots_freed +%= 1;
    if (vat.slot_reserved(index)) return vat.reserve_put(vat.io, index);
    if (vat.slots_cached == slots_cache_max) vat.slots_spill();
    vat.slots_cache[vat.slots_cached] = index;
    vat.slots_cached += 1;
}

/// Bytes of the frame `slot_seal` sealed in `bytes`: one segment.
fn slot_frame_bytes(bytes: []const u8) u32 {
    return header_room + std.mem.readInt(u32, bytes[4..8], .little) * word_bytes;
}

/// A frame queued for `s`'s peer was written, or will never be.
fn unqueue(s: *Session, bytes: u32) void {
    assert(s.usage.queued_messages > 0 and s.usage.queued_bytes >= bytes);
    s.usage.queued_messages -= 1;
    s.usage.queued_bytes -= bytes;
}

/// Writes the segment table of a built message before its one segment.
fn slot_seal(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    assert(slot.state == .building);
    // The segment fills the slot, and the builder's allocator has no room
    // for another.
    assert(slot.builder.segment_count() == 1);
    const segment = slot.builder.segment(0);
    assert(@intFromPtr(segment.ptr) == @intFromPtr(slot.bytes.ptr) + header_room);
    std.mem.writeInt(u32, slot.bytes[0..4], 0, .little);
    std.mem.writeInt(u32, slot.bytes[4..8], @intCast(segment.len / word_bytes), .little);
}

/// The size of the frame at the start of `prefix`, or null while `prefix`
/// lacks its segment table. Fails for a frame this vat refuses to read: one
/// with too many segments, or larger than a slot.
pub fn frame_bytes(vat: *Vat, prefix: []const u8) error{Refused}!?u32 {
    if (prefix.len < 4) return null;
    const count = std.mem.readInt(u32, prefix[0..4], .little) +% 1;
    if (count == 0 or count > segments_per_frame_max) return error.Refused;
    const size = (framing.frame_size(prefix, vat.options.reader) catch
        return error.Refused) orelse return null;
    if (size > vat.options.message_bytes_max) return error.Refused;
    return @intCast(size);
}

/// Keeps a free slot's buffer for the driver after its frame is handed over
/// with `.frame`, until the driver posts `.written`.
pub fn slot_hold(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    assert(slot.state == .free and !slot.writing);
    slot.writing = true;
}

/// Takes back a slot `slot_hold` held, once the frame read into it is done
/// with it, for the driver to read on in: true then, and the slot is the
/// driver's again, as from `read_slot_try`. With no other slot free, the
/// frames after one would otherwise wait for a slot that only reading them
/// could free, such as the `Finish` of an answer that holds the last one.
/// Actor only.
pub fn slot_reclaim(vat: *Vat, index: u32) bool {
    const slot = &vat.slots[index];
    assert(slot.writing);
    if (slot.refs > 0) return false;
    assert(slot.caps.count == 0);
    assert(slot.state != .free);
    slot.writing = false;
    slot.state = .free;
    _ = vat.slots_used.fetchSub(1, .monotonic);
    return true;
}

/// The buffer of a slot, for a driver reading a frame into it: the room
/// past `message_bytes_max` is the echo's.
pub fn slot_bytes(vat: *Vat, index: u32) []align(word_bytes) u8 {
    assert(vat.slots[index].state == .free);
    return vat.slots[index].bytes[0..vat.options.message_bytes_max];
}

/// Seals a built message and queues it for the session's driver. The
/// caller's reference stays the caller's. `is_return` says the message is
/// a `Return`, which counts toward `calls_max` until written.
fn send_slot(vat: *Vat, session: u16, index: u32, is_return: bool) void {
    const s = &vat.sessions[session];
    if (s.state != .open) return;
    // A peer that does not read would hold every slot of the vat.
    if (s.slots_unwritten >= slots_unwritten_max(vat.options)) {
        return vat.abort_later(session, .init(.overloaded, "too many unwritten messages"));
    }
    vat.slot_seal(index);
    const slot = &vat.slots[index];
    assert(!slot.writing);
    slot.writing = true;
    if (!vat.outbox_put(s, .{ .slot = index })) {
        slot.writing = false;
        return;
    }
    s.slots_unwritten += 1;
    vat.writes_changed(s);
    slot.out_session = session;
    if (std.debug.runtime_safety) {
        const root = slot.builder.get_root(wire.Message) catch unreachable;
        assert(is_return == (root.which() == .@"return"));
    }
    if (is_return) {
        slot.out_return = true;
        s.returns_unwritten += 1;
        assert(s.returns_unwritten <= vat.options.calls_max);
    }
}

/// A driver wrote `count` of a session's `Return`s: the calls they ended
/// no longer count toward `calls_max`.
fn returns_written(vat: *Vat, session: u16, count: u32) void {
    const s = &vat.sessions[session];
    assert(s.returns_unwritten >= count);
    s.returns_unwritten -= count;
    if (!s.parked.is_empty()) vat.unparks.add(session);
}

/// Slots one session may have waiting to be written: its share of
/// `slots_count`. A peer that sends faster than it reads past it aborts,
/// as for records, so it never holds the slots other sessions need.
fn slots_unwritten_max(o: Options) u32 {
    return 6 * @as(u32, o.calls_max) + read_ahead_max(o) + 2;
}

/// Queues an entry for the driver. False once the driver closed the outbox:
/// the connection is gone.
fn outbox_put(vat: *Vat, s: *Session, entry: Entry) bool {
    // The bound `outbox_count` computes: a full outbox would block the
    // actor.
    // `queue_len` locks the outbox, which `assert` would do in release builds too.
    if (std.debug.runtime_safety) assert(vat.queue_len(&s.outbox) < s.outbox_buffer.len);
    const out: u32 = switch (entry) {
        .slot => |index| index,
        .record => |record| blk: {
            // Records put and not yet done with fit the pool.
            assert(s.records_put -% s.records_done.load(.acquire) < s.records.len);
            const at = record_take(s, record);
            s.records_order[s.records_put % s.records_order.len] = at;
            s.records_put +%= 1;
            break :blk @intCast(vat.slots.len + at);
        },
    };
    s.outbox.putOneUncancelable(vat.io, out) catch return false;
    vat.touch(s);
    const bytes = switch (entry) {
        .slot => |index| slot_frame_bytes(vat.slots[index].bytes),
        .record => |*record| record.frame_bytes(s.reasons),
    };
    s.usage.messages_out += 1;
    s.usage.bytes_out += bytes;
    s.usage.queued_messages += 1;
    s.usage.queued_bytes += bytes;
    if (entry == .record and entry.record == .@"return") {
        s.returns_unwritten += 1;
        const result = entry.record.@"return".result;
        if (result == .failure and result.failure.kind == .overloaded) {
            vat.counted.calls_overloaded += 1;
        }
    }
    // A call parks while this many are in flight or unwritten: see
    // `answers_full` and `records_per_session`.
    assert(s.returns_unwritten <= vat.options.calls_max);
    vat.frames_sent += 1;
    return true;
}

/// Entries in an outbox, which its driver takes from: read under its lock.
fn queue_len(vat: *Vat, q: *Io.Queue(u32)) usize {
    const erased = &q.type_erased;
    erased.mutex.lockUncancelable(vat.io);
    defer erased.mutex.unlock(vat.io);
    // The queue counts bytes.
    assert(erased.len % @sizeOf(u32) == 0);
    return erased.len / @sizeOf(u32);
}

/// The slot an outbox handle names, for the driver to return once written,
/// or null for a record.
pub fn handle_slot(vat: *const Vat, out: u32) ?u32 {
    return if (out < vat.slots.len) out else null;
}

/// The driver is done with `handles`, the next it took from the outbox,
/// written or not: the records among them are free for reuse. Returns how
/// many of them were `Return`s, for the driver to post as
/// `.returns_written`.
pub fn records_written(vat: *Vat, session: u16, handles: []const u32) u32 {
    const s = &vat.sessions[session];
    var count: u32 = 0;
    var returns: u32 = 0;
    for (handles) |out| if (out >= vat.slots.len) {
        count += 1;
        // Read before the entry is given back for reuse.
        returns += @intFromBool(s.records[out - vat.slots.len] == .@"return");
    };
    if (count > 0) _ = s.records_done.fetchAdd(count, .release);
    return returns;
}

/// Queues a record for `session`. When the peer has left too many unread,
/// the record is dropped and the session aborts once the actor finishes
/// what it is doing, so no handler sees its session end midway.
fn queue_record(vat: *Vat, session: u16, record: Record) void {
    const s = &vat.sessions[session];
    if (!vat.record_admitted(session)) return reason_free(s, record.failure());
    _ = vat.outbox_put(s, .{ .record = record });
}

/// Like `queue_record`, but behind the calls still waiting for a question,
/// for a record that must not overtake them.
fn queue_record_ordered(vat: *Vat, session: u16, record: Record) void {
    const s = &vat.sessions[session];
    if (s.waiting.is_empty()) return vat.queue_record(session, record);
    if (!vat.record_admitted(session)) return;
    vat.waiting_record_push(s, record);
}

/// Queues an admitted record at the end of a session's `waiting`.
fn waiting_record_push(vat: *Vat, s: *Session, record: Record) void {
    assert(record.failure() == null);
    const at = record_take(s, record);
    s.waiting_next[at] = none;
    s.waiting_records_count += 1;
    vat.waiting_push(s, @intCast(vat.slots.len + at));
}

/// A free place in the session's record pool, holding `record`.
fn record_take(s: *Session, record: Record) u32 {
    records_reclaim(s);
    assert(s.records_free_count > 0);
    s.records_free_count -= 1;
    const at = s.records_free[s.records_free_count];
    s.records[at] = record;
    return at;
}

fn record_give_back(s: *Session, at: u32) void {
    assert(s.records_free_count < s.records_free.len);
    s.records_free[s.records_free_count] = at;
    s.records_free_count += 1;
}

/// Takes back the records the driver is done with, and their reasons.
fn records_reclaim(s: *Session) void {
    const done = s.records_done.load(.acquire);
    while (s.records_reclaimed != done) {
        const at = s.records_order[s.records_reclaimed % s.records_order.len];
        unqueue(s, s.records[at].frame_bytes(s.reasons));
        reason_free(s, s.records[at].failure());
        record_give_back(s, at);
        s.records_reclaimed +%= 1;
    }
}

/// `failure` as a record carries it to `session`'s peer, its reason kept
/// in a free place of the session's `reasons` if there is one.
fn record_failure(vat: *Vat, session: u16, failure: Failure) RecordFailure {
    const s = &vat.sessions[session];
    records_reclaim(s);
    if (s.reasons_free_count == 0) return .{ .kind = failure.kind };
    s.reasons_free_count -= 1;
    const at = s.reasons_free[s.reasons_free_count];
    s.reasons[at] = failure;
    return .{ .kind = failure.kind, .reason = at };
}

fn reason_free(s: *Session, failure: ?RecordFailure) void {
    const f = failure orelse return;
    if (f.reason == reason_none) return;
    assert(s.reasons_free_count < s.reasons_free.len);
    s.reasons_free[s.reasons_free_count] = f.reason;
    s.reasons_free_count += 1;
}

/// The link after node `node` of a session's `waiting`.
fn waiting_next_of(vat: *Vat, s: *Session, node: u32) *u32 {
    if (node < vat.slots.len) return &vat.slots[node].next;
    return &s.waiting_next[node - vat.slots.len];
}

fn waiting_push(vat: *Vat, s: *Session, node: u32) void {
    assert(vat.waiting_next_of(s, node).* == none);
    if (s.waiting.tail == none) {
        s.waiting.head = node;
    } else {
        vat.waiting_next_of(s, s.waiting.tail).* = node;
    }
    s.waiting.tail = node;
}

/// Takes the first node of a session's `waiting`: a call's slot, or, at
/// `slots.len` and above, the first waiting record's, which the caller
/// takes with `waiting_record_pop`.
fn waiting_pop(vat: *Vat, s: *Session) u32 {
    const node = s.waiting.head;
    assert(node != none);
    const next = vat.waiting_next_of(s, node);
    s.waiting.head = next.*;
    if (s.waiting.head == none) s.waiting.tail = none;
    next.* = none;
    return node;
}

/// Takes the first waiting record, once `waiting_pop` took its node.
fn waiting_record_pop(vat: *Vat, s: *Session, node: u32) Record {
    assert(s.waiting_records_count > 0);
    const at = node - @as(u32, @intCast(vat.slots.len));
    const record = s.records[at];
    record_give_back(s, at);
    s.waiting_records_count -= 1;
    return record;
}

/// Whether a call or disembargo waiting on `session` targets import or
/// question `id`, by `kind`.
fn waiting_names(vat: *Vat, session: u16, kind: std.meta.Tag(WireTarget), id: u32) bool {
    const s = &vat.sessions[session];
    var node = s.waiting.head;
    while (node != none) : (node = vat.waiting_next_of(s, node).*) {
        const target = if (node < vat.slots.len)
            vat.slots[node].wire_target
        else switch (s.records[node - vat.slots.len]) {
            .disembargo => |d| d.target,
            else => continue,
        };
        if (target != kind) continue;
        switch (target) {
            .imported => |i| if (i == id) return true,
            .promised => |pa| if (pa.question == id) return true,
        }
    }
    return false;
}

fn record_admitted(vat: *Vat, session: u16) bool {
    const s = &vat.sessions[session];
    if (s.state != .open or s.abort != null) return false;
    const used = s.records_put -% s.records_done.load(.acquire);
    if (used + s.waiting_records_count < records_limit(vat.options)) return true;
    vat.abort_later(session, .init(.overloaded, "too many unwritten messages"));
    return false;
}

/// Aborts `session` once the actor finishes the command or frame it is on.
fn abort_later(vat: *Vat, session: u16, failure: Failure) void {
    const s = &vat.sessions[session];
    if (s.state != .open or s.abort != null) return;
    s.abort = failure;
    vat.aborts.add(session);
}

/// Whether the peer on `session` has `calls_max` calls in flight, each
/// until its `Return` is written, so its next call waits: see
/// `Session.parked`.
fn answers_full(vat: *Vat, session: u16) bool {
    const s = &vat.sessions[session];
    return s.answers_pending + s.returns_unwritten >= vat.options.calls_max;
}

/// Holds frame `index` of `session` until `unpark` lets it go (see
/// `Session.parked`), and stops the driver reading the session.
fn park(vat: *Vat, session: u16, index: u32) void {
    const s = &vat.sessions[session];
    assert(s.state == .open);
    vat.slots[index].refs += 1;
    assert(vat.slots[index].next == none);
    if (s.parked.tail == none) s.parked.head = index else vat.slots[s.parked.tail].next = index;
    s.parked.tail = index;
    // `shutdown` tore down every open session.
    assert(!vat.stopping);
    s.gate.pause(vat.io);
    vat.touch(s);
    if ((s.peer_hung_up or s.input_ended) and vat.stall_possible(session)) {
        vat.abort_later(session, .init(.disconnected, "disconnected"));
    }
}

/// Gives local stream servers whose call ended the calls that waited, sends
/// the calls due after settled questions, then delivers frames that
/// waited for answers to end, in order, until the first call that still
/// finds none free. Tail calls those frames start, and the calls sent, may
/// end answers or settle questions in turn.
fn run_tails_and_unparks(vat: *Vat) void {
    vat.servers_redeliver();
    vat.send_due();
    vat.run_tails();
    // Each turn after the first is due to an answer that ended, a question
    // that settled or a stream call that ended in the turn before: each
    // ends a promise or frees a slot.
    for (0..vat.promises.len + vat.slots.len + 1) |_| {
        // A slot may have freed, in the turn before or in a task that gave
        // one back. All wait for one, so they go oldest first while one is
        // free: the first that finds none parks again, last. Each retry
        // costs a parse of its frame.
        for (0..vat.slot_parked.count) |_| {
            if (!vat.slot_any()) break;
            vat.unpark(vat.slot_parked.pop().?);
        }
        if (vat.unparks.count == 0 and vat.due.count == 0 and vat.servers_due == none) return;
        while (vat.unparks.pop()) |session| vat.unpark(session);
        vat.servers_redeliver();
        vat.send_due();
        vat.run_tails();
    }
    unreachable;
}

/// Each node in `servers_due` takes the calls that waited, and drops the
/// reference `stream_serve` took. A queued stream call freed in its
/// dispatch makes its node due again, so each turn after a node's first
/// ran a call from its queue, which holds a slot.
fn servers_redeliver(vat: *Vat) void {
    for (0..vat.clients.len + vat.slots.len + 1) |_| {
        const at = vat.servers_due;
        if (at == none) return;
        const e = &vat.clients[at];
        assert(e.stream.busy);
        vat.servers_due = e.stream.due_next;
        e.stream.due_next = none;
        e.stream.busy = false;
        // Only until a stream call makes it busy again: the rest stay
        // queued, in order, and are not walked again.
        while (!e.stream.busy and !e.queued.is_empty()) {
            var one: List = .{};
            const head = e.queued.head;
            vat.list_remove(head);
            vat.list_push(&one, head);
            vat.redeliver_uncanceled(&one);
        }
        vat.client_unref_index(at);
    }
    unreachable;
}

/// Sends the calls waiting for questions that settled, in the order they
/// waited. Only once a command, an abort or a drain of `dropped` is
/// handled: nothing is half freed or half completed then. Sends can settle
/// more questions, each turn after the first by freeing a promise.
fn send_due(vat: *Vat) void {
    while (vat.due.pop()) |session| {
        const s = &vat.sessions[session];
        // A session closed since it was listed.
        if (!s.waiting_due) continue;
        s.waiting_due = false;
        vat.send_calls_waiting(session);
    }
}

/// Delivers `session`'s parked frames in order once its replies are not
/// held: a call that finds no answer, or a frame that finds no slot, parks
/// again with those after it. Once none is left, the reader resumes, or the
/// session ends if its input ended.
fn unpark(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    if (s.state != .open or s.parked.is_empty()) return;
    // Not `answers_full`: the first parked frame may be a `Return`, which
    // ends answers, and a call that finds none parks again in the loop.
    if (vat.writes_held(s)) {
        // Still waiting for a slot too, retried with the next command.
        if (s.parked_for_slot) vat.slot_parked.add(session);
        return;
    }
    s.parked_for_slot = false;
    var list = s.parked;
    s.parked = .{};
    s.unparking = true;
    defer s.unparking = false;
    while (list.head != none) {
        // A call parked again, or the peer's replies reached their cap: the
        // frames left wait again, with the references they hold. After an
        // abort, they go.
        if (s.state == .open and !s.parked.is_empty()) {
            vat.slots[s.parked.tail].next = list.head;
            s.parked.tail = list.tail;
            break;
        }
        if (s.state == .open and vat.writes_held(s)) {
            s.parked = list;
            break;
        }
        const index = list.head;
        list.head = vat.slots[index].next;
        vat.slots[index].next = none;
        if (s.state == .open) vat.receive_frame(session, index);
        vat.slot_unref(index);
    }
    vat.touch(s);
    if (s.state != .open or !s.parked.is_empty()) return;
    // Nothing is left to read: the abort waits behind the replies. Their
    // writes would only resume a reader that has ended.
    if (s.input_ended) return vat.end_session(session, .init(.disconnected, "disconnected"));
    if (!vat.writes_held(s)) s.gate.@"resume"(vat.io, vat.window_max.load(.monotonic));
}

/// The session ended: its parked frames go, and its reader reads on to the
/// end of the connection.
fn parked_drop(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    s.parked_for_slot = false;
    var at = s.parked.head;
    s.parked = .{};
    while (at != none) {
        const next = vat.slots[at].next;
        vat.slots[at].next = none;
        vat.slot_unref(at);
        at = next;
    }
    s.gate.@"resume"(vat.io, vat.window_max.load(.monotonic));
    vat.touch(s);
}

/// What a command left to do once it is handled: calls behind ended stream
/// calls, tail calls, unparks, waiting calls and aborts, until none is left.
/// A teardown in `run_aborts` can start tail calls and free questions; each
/// session aborts once.
fn run_deferred(vat: *Vat) void {
    for (0..vat.sessions.len + 1) |_| {
        vat.run_tails_and_unparks();
        if (vat.aborts.count == 0) break;
        vat.run_aborts();
    } else unreachable;
    assert(vat.tails.head == none);
    assert(vat.unparks.count == 0);
    assert(vat.due.count == 0);
    assert(vat.servers_due == none);
}

/// What a teardown leaves due waits for `run_deferred`'s next turn. Each
/// session aborts once: a teardown closes it.
fn run_aborts(vat: *Vat) void {
    while (vat.aborts.pop()) |session| {
        const s = &vat.sessions[session];
        const failure = s.abort orelse continue;
        s.abort = null;
        // Its teardown closes the outbox, so the writer ends even when the
        // driver reads no more.
        vat.abort_session(session, failure);
    }
}

/// The frame of an outbox entry: a sealed slot's segment table and one
/// segment, or a record built into `buffer`. Drivers call it for each entry
/// they take.
pub fn handle_frame(vat: *Vat, session: u16, out: u32, buffer: *RecordBuffer) []const u8 {
    if (out < vat.slots.len) {
        const slot = &vat.slots[out];
        assert(slot.writing);
        return slot.bytes[0 .. header_room + slot.builder.segment(0).len];
    }
    const s = &vat.sessions[session];
    return encode_record(&s.records[out - vat.slots.len], s.reasons, buffer);
}

/// Builds a record's frame, its exception's reason from `reasons`: one
/// segment, behind its segment table.
pub fn encode_record(
    record: *const Record,
    reasons: []const Failure,
    buffer: *RecordBuffer,
) []const u8 {
    // The arena keeps its segment list inline, and the one segment fits.
    var builder: layout.BuilderArena = .init_buffer(.failing, buffer.frame[word_bytes..]);
    builder.bounded = true;
    const ok = blk: {
        const root = builder.init_root(wire.Message) catch break :blk false;
        record.build(reasons, root) catch break :blk false;
        break :blk true;
    };
    // Records are small and fixed in shape: `record_bytes_max` fits the
    // largest, which a test builds.
    assert(ok);
    assert(builder.segment_count() == 1);
    const segment = builder.segment(0);
    assert(segment.ptr == buffer.frame[word_bytes..].ptr);
    std.mem.writeInt(u32, buffer.frame[0..4], 0, .little);
    std.mem.writeInt(u32, buffer.frame[4..8], @intCast(segment.len / word_bytes), .little);
    return buffer.frame[0 .. word_bytes + segment.len];
}

// ---------------------------------------------------------------------------
// Clients

/// Any task. Tasks check a node through `refs`, which is atomic: the actor
/// changes `kind` as a node resolves.
fn client_handle(vat: *Vat, index: u32) Client {
    assert(vat.clients[index].refs.load(.monotonic) != refs_free);
    return .{ .vat = vat, .index = index, .generation = vat.clients[index].generation };
}

fn check_client(vat: *Vat, c: Client) void {
    assert(c.vat == vat);
    assert(vat.clients[c.index].generation == c.generation);
    assert(vat.clients[c.index].refs.load(.monotonic) != refs_free);
}

/// Adds a reference. Any task, for a client it holds a reference to.
pub fn client_dup(vat: *Vat, c: Client) void {
    vat.check_client(c);
    const before = vat.clients[c.index].refs.fetchAdd(1, .monotonic);
    assert(before & refs_count_mask > 0 and before != refs_free);
}

/// Drops a reference. Any task, the actor included.
pub fn client_release(vat: *Vat, io: Io, c: Client) void {
    if (vat.client_release_ref(c)) vat.client_queue_drop(io, c.index);
}

/// The first half of `client_release`: drops the reference, and returns
/// whether it was the last one and the node is not queued yet. Public so a
/// test can run the actor between the halves.
pub fn client_release_ref(vat: *Vat, c: Client) bool {
    vat.check_client(c);
    const before = vat.clients[c.index].refs.fetchSub(1, .acq_rel);
    assert(before & refs_count_mask > 0 and before != refs_free);
    return before == 1;
}

/// The second half: queues the node for the actor, unless meanwhile the
/// actor gave it a reference again, or took it back and freed it, which
/// both change its count from zero.
pub fn client_queue_drop(vat: *Vat, io: Io, index: u32) void {
    const e = &vat.clients[index];
    if (e.refs.cmpxchgStrong(0, refs_queued, .acq_rel, .monotonic) != null) return;
    vat.dropped.putOneUncancelable(io, index) catch unreachable; // Never closed.
    // A full inbox needs no nudge: the actor drains `dropped` after every
    // batch of commands.
    _ = vat.inbox.putUncancelable(io, &.{.dropped}, 0) catch return;
    if (vat.wake) |w| w.function(w.ctx);
}

/// Frees every client released since the last call. Actor only; drivers
/// call it after each batch of commands.
pub fn drain_dropped(vat: *Vat) void {
    var batch: [64]u32 = undefined;
    while (true) {
        const n = vat.dropped.getUncancelable(vat.io, &batch, 0) catch unreachable;
        if (n == 0) return;
        for (batch[0..n]) |index| {
            const before = vat.clients[index].refs.fetchAnd(~refs_queued, .acq_rel);
            assert(before & refs_queued != 0);
            vat.client_maybe_free(index);
        }
        vat.run_deferred();
        // What release hooks posted.
        vat.apply_later();
    }
}

/// Drops a reference. Actor only.
fn client_unref(vat: *Vat, c: Client) void {
    if (c.is_null()) return;
    vat.check_client(c);
    vat.client_unref_index(c.index);
}

fn client_unref_index(vat: *Vat, index: u32) void {
    const before = vat.clients[index].refs.fetchSub(1, .acq_rel);
    assert(before & refs_count_mask > 0 and before != refs_free);
    if (before == 1) vat.client_maybe_free(index);
}

/// A new reference to a node the actor has not freed, even one whose last
/// reference a task just released: the actor frees only what has none
/// when it looks. Actor only.
fn client_revive(vat: *Vat, index: u32) Client {
    assert(vat.clients[index].kind != .free);
    const before = vat.clients[index].refs.fetchAdd(1, .acq_rel);
    assert(before != refs_free);
    return vat.client_handle(index);
}

/// Frees the node if nothing refers to it and it does not wait in
/// `dropped`, where the actor looks again. A task between the halves of
/// `client_release` then finds it taken and queues nothing. A freed
/// forward drops its reference to the next node, which may free that one
/// too: a loop, since a chain can be as long as there are nodes. Actor
/// only.
fn client_maybe_free(vat: *Vat, index: u32) void {
    var at = index;
    for (0..vat.clients.len) |_| {
        const e = &vat.clients[at];
        if (e.refs.cmpxchgStrong(0, refs_free, .acq_rel, .monotonic) != null) return;
        const next = vat.client_unref_zero(at) orelse return;
        const before = vat.clients[next].refs.fetchSub(1, .acq_rel);
        assert(before & refs_count_mask > 0 and before != refs_free);
        if (before != 1) return;
        at = next;
    }
    unreachable;
}

fn client_dup_index(vat: *Vat, index: u32) Client {
    const before = vat.clients[index].refs.fetchAdd(1, .monotonic);
    assert(before & refs_count_mask > 0 and before != refs_free);
    return vat.client_handle(index);
}

/// A free node, if there is one now. Any task: none waits for one.
fn client_take(vat: *Vat) ?u32 {
    var buffer: [1]u32 = undefined;
    const n = vat.client_free.getUncancelable(vat.io, &buffer, 0) catch return null;
    return if (n == 1) buffer[0] else null;
}

/// A new client with one reference, if an entry is free now. Actor only.
fn client_new(vat: *Vat, kind: ClientEntry.Kind) ?u32 {
    const index = vat.client_take() orelse return null;
    vat.client_init(index, kind);
    return index;
}

/// A new client that a message from `session` needs, if the session has
/// not used its share. Actor only.
fn client_new_for(vat: *Vat, session: u16, kind: ClientEntry.Kind) ?u32 {
    const s = &vat.sessions[session];
    const share = nodes_per_session(vat.options);
    if (s.nodes == share) return null;
    if (vat.peer_nodes == @as(u32, vat.options.sessions_max) * share) return null;
    const index = vat.client_new(kind) orelse return null;
    const e = &vat.clients[index];
    e.owner = session;
    e.owned_next = s.owned;
    if (s.owned != none) vat.clients[s.owned].owned_prev = index;
    s.owned = index;
    s.nodes += 1;
    vat.peer_nodes += 1;
    return index;
}

fn client_init(vat: *Vat, index: u32, kind: ClientEntry.Kind) void {
    const e = &vat.clients[index];
    assert(e.kind == .free);
    assert(e.refs.load(.monotonic) == refs_free);
    // `owner`, its links, and `embargo` were reset as the entry was freed.
    assert(e.owner == no_owner and e.embargo == null);
    assert(e.owned_prev == none and e.owned_next == none and e.exporters == no_owner);
    e.kind = kind;
    e.received_call = false;
    e.resolve_posted = false;
    e.queued = .{};
    e.stream = .{};
    e.pipeline_prev = none;
    e.pipeline_next = none;
    // Last: the actor, which scans every node, skips one still free, so it
    // sees this one only whole.
    e.refs.store(1, .release);
}

/// Adds pipeline `index` to its promise's list, or resolves it now when
/// the promise is done. Actor only, once per pipeline.
fn pipeline_link(vat: *Vat, index: u32) void {
    // A pipeline on a call that ended with a tail call is one on that call.
    const pl = &vat.clients[index].kind.pipeline;
    const end = vat.tail_end(pl.promise);
    if (end != pl.promise) {
        vat.promise_ref(end);
        vat.promise_unref(pl.promise);
        pl.promise = end;
    }
    const p = &vat.promises[pl.promise];
    if (p.state == .done or p.pipeline != none) return vat.resolve_pipeline(index);
    const e = &vat.clients[index];
    assert(e.pipeline_prev == none and e.pipeline_next == none);
    assert(p.pipelines != index);
    e.pipeline_next = p.pipelines;
    if (p.pipelines != none) vat.clients[p.pipelines].pipeline_prev = index;
    p.pipelines = index;
}

/// Takes pipeline `index` off its promise's list, if it is on it.
fn pipeline_unlink(vat: *Vat, index: u32) void {
    const e = &vat.clients[index];
    const p = &vat.promises[e.kind.pipeline.promise];
    if (e.pipeline_prev != none) {
        vat.clients[e.pipeline_prev].pipeline_next = e.pipeline_next;
    } else if (p.pipelines == index) {
        p.pipelines = e.pipeline_next;
    } else {
        // Never linked: a task made it and released it before the actor
        // linked it.
        assert(e.pipeline_next == none);
        return;
    }
    if (e.pipeline_next != none) vat.clients[e.pipeline_next].pipeline_prev = e.pipeline_prev;
    e.pipeline_prev = none;
    e.pipeline_next = none;
}

/// Promise `index` is done: every pipeline on it resolves.
fn resolve_pipelines(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    assert(p.state == .done or p.pipeline != none);
    // Each resolution unlinks the head, and frees nothing on the list: a
    // pipeline holds the promise, which holds the list.
    while (p.pipelines != none) vat.resolve_pipeline(p.pipelines);
}

/// The last reference is gone: frees the entry and what it held, but for
/// the reference a forward held, whose node it returns.
fn client_unref_zero(vat: *Vat, index: u32) ?u32 {
    const e = &vat.clients[index];
    assert(e.refs.load(.acquire) == refs_free);
    assert(e.queued.is_empty());
    assert(e.embargo == null);
    // Every export holds a reference.
    assert(e.exported == 0);
    if (e.owner != no_owner) vat.peer_nodes -= 1;
    if (e.owner < orphan_owner) {
        const s = &vat.sessions[e.owner];
        s.nodes -= 1;
        if (e.owned_prev == none) s.owned = e.owned_next else {
            vat.clients[e.owned_prev].owned_next = e.owned_next;
        }
        if (e.owned_next != none) vat.clients[e.owned_next].owned_prev = e.owned_prev;
    }
    e.owned_prev = none;
    e.owned_next = none;
    vat.stream_node_free(index);
    switch (e.kind) {
        .free => unreachable,
        .broken => {},
        .local => |server| if (server.vtable.release) |release| {
            // The hook runs on the actor, as a server method does.
            const outer = method_vat;
            method_vat = vat;
            release(server.ptr);
            method_vat = outer;
        },
        .import => |imp| vat.import_drop(imp),
        .pipeline => |pl| {
            vat.pipeline_unlink(index);
            vat.promise_unref(pl.promise);
        },
        .forward => {},
        // Its resolver holds a reference until it resolves it.
        .promise => unreachable,
    }
    const next: ?u32 = if (e.kind == .forward) e.kind.forward else null;
    assert(e.exported == 0 and e.exporters == no_owner);
    e.kind = .free;
    e.owner = no_owner;
    e.generation +%= 1;
    vat.client_free.putOneUncancelable(vat.io, index) catch unreachable;
    return next;
}

/// Links a pipeline client a task made, unless it was released first.
fn link_posted(vat: *Vat, c: Client) void {
    const e = &vat.clients[c.index];
    if (e.generation != c.generation or e.kind != .pipeline) return;
    // `deliver` linked it already.
    if (vat.pipeline_linked(c.index)) return;
    vat.pipeline_link(c.index);
}

/// Whether pipeline `index` is on its promise's list.
fn pipeline_linked(vat: *Vat, index: u32) bool {
    const e = &vat.clients[index];
    assert(e.kind == .pipeline);
    return e.pipeline_prev != none or vat.promises[e.kind.pipeline.promise].pipelines == index;
}

/// A client for a server in this vat. Any task.
pub fn local_client(vat: *Vat, io: Io, server: Server) Error!Client {
    _ = io;
    const index = vat.client_take() orelse return error.Overloaded;
    vat.client_init(index, .{ .local = server });
    return vat.client_handle(index);
}

/// A promise capability that this vat's code resolves later, and a second
/// reference to it for the resolver: pass that one to `promise_resolve`
/// exactly once. Calls to the promise wait until it resolves, then go to
/// its resolution in the order they were made. Any task.
pub fn promise_client(vat: *Vat) Error!Client {
    // Nothing would resolve or break it.
    if (vat.closed.load(.acquire)) return error.Closed;
    const index = vat.client_take() orelse return error.Overloaded;
    vat.client_init(index, .promise);
    vat.clients[index].refs.store(2, .monotonic);
    return vat.client_handle(index);
}

/// Resolves a promise from `promise_client` to `to`, taking the resolver's
/// reference and one to `to`. A null `to` breaks the promise. Any task.
pub fn promise_resolve(vat: *Vat, io: Io, node: Client, to: Client) void {
    assert(node.vat == vat);
    if (vat.in_method()) {
        // On the actor, a resolver used again posts nothing, so `later`
        // holds one resolution per node, as its bound counts.
        const e = &vat.clients[node.index];
        if (e.generation != node.generation or e.kind != .promise or e.resolve_posted) {
            if (!to.is_null()) vat.client_release(io, to);
            return;
        }
        e.resolve_posted = true;
    }
    vat.post_uncancelable(io, .{ .resolve = .{ .node = node, .to = to } });
}

/// A capability every call to which fails with `failure`, as a promise
/// that is rejected resolves to. Any task.
pub fn broken_client(vat: *Vat, failure: Failure) Error!Client {
    const index = vat.client_take() orelse return error.Overloaded;
    vat.client_init(index, .{ .broken = failure });
    return vat.client_handle(index);
}

fn resolve_local(vat: *Vat, node: Client, to: Client) void {
    const index = node.index;
    const e = &vat.clients[index];
    // A resolver used again: its reference went with the first use, and
    // the first resolution stands.
    if (e.generation != node.generation or e.kind != .promise) {
        if (!to.is_null()) vat.client_unref(to);
        return;
    }
    assert(e.embargo == null);
    if (to.is_null()) {
        e.kind = .{ .broken = .init(.failed, "promise resolved to null") };
    } else {
        vat.check_client(to);
        // A promise resolved to itself breaks instead.
        _ = vat.link(index, to.index);
    }
    // Calls queued here were never sent, so none needs an embargo.
    vat.redeliver(&e.queued);
    vat.export_resolved(index);
    vat.client_unref(node);
}

/// The server in this vat that `c` leads to once it resolves and every
/// call made to it before has been delivered, or null when it leads
/// anywhere else. Waits for promises, pipelines, and embargoes on the way,
/// as a call would. Fails with `Overloaded` when every probe is in use.
/// From a server method of this vat, which runs on the actor, it answers
/// at once, and fails with `Overloaded` where a task would wait.
pub fn local_server(vat: *Vat, io: Io, c: Client) Error!?Server {
    if (c.is_null()) return null;
    if (vat.closed.load(.acquire)) return error.Closed;
    if (vat.in_method()) {
        if (c.vat != vat) return null;
        vat.check_client(c);
        const at = vat.walk(c.index);
        if (vat.waits_at(at) != null) return error.Overloaded;
        return switch (vat.clients[at].kind) {
            .local => |server| server,
            else => null,
        };
    }
    if (vat.probes_local.fetchAdd(1, .acquire) >= probes_local_max(vat.options)) {
        _ = vat.probes_local.fetchSub(1, .release);
        return error.Overloaded;
    }
    // Reflections never take the local share, so one is free.
    const index = vat.probe_take().?;
    var waiter: Probe.Waiter = .{};
    const probe = &vat.probes[index];
    const probe_handle: Handle = .{ .index = index, .generation = probe.generation };
    probe.target = c.dup();
    probe.then = .{ .wake = &waiter };
    // The probe points at `waiter` until the actor finishes it, so a
    // canceled wait asks the actor to and waits for that. After
    // `shutdown`, nothing would finish it: it goes with the vat.
    vat.inbox.putOneUncancelable(io, .{ .probe = index }) catch return error.Closed;
    if (vat.wake) |w| w.function(w.ctx);
    waiter.event.wait(io) catch |err| switch (err) {
        error.Canceled => {
            vat.post_uncancelable(io, .{ .probe_cancel = probe_handle });
            waiter.event.waitUncancelable(io);
            return error.Canceled;
        },
    };
    return waiter.server;
}

/// Serves `c` as the capability a peer's `Bootstrap` gets, instead of
/// `Options.bootstrap`: a capability from another connection, for a proxy,
/// or a promise. The vat takes a reference of its own, which it keeps, and
/// the caller keeps its own, as `Resolver.resolve` does. Call it before the
/// vat serves any connection.
pub fn set_bootstrap(vat: *Vat, c: Client) void {
    vat.check_client(c);
    assert(vat.bootstrap_client == none);
    assert(vat.options.bootstrap == null);
    vat.client_dup(c);
    vat.bootstrap_client = c.index;
}

/// A client for the bootstrap capability of the peer on `session`. Any task.
pub fn bootstrap(vat: *Vat, io: Io, session: u16) Error!Client {
    assert(session < vat.sessions.len);
    const p = try vat.promise_new_user(io);
    const index = vat.client_take() orelse {
        vat.post_uncancelable(io, .{ .drop_promise = vat.promise_handle(p) });
        return error.Overloaded;
    };
    vat.client_init(index, .{ .pipeline = .{ .promise = p, .ops = .{} } });
    vat.post_uncancelable(io, .{ .bootstrap = .{
        .session = session,
        .client = vat.client_handle(index),
    } });
    return vat.client_handle(index);
}

/// A client for the capability at `ops` in a promise's results. Any task.
pub fn pipeline_client(vat: *Vat, io: Io, promise: Handle, ops: Ops) Error!Client {
    vat.check_promise(promise);
    const index = vat.client_take() orelse return error.Overloaded;
    vat.promise_ref(promise.index);
    vat.client_init(index, .{ .pipeline = .{ .promise = promise.index, .ops = ops } });
    // A method, on the actor, may return the client in its results, which
    // forward to it before `later` is applied: it links it now. A task
    // posts every use after this, so the actor links it first.
    if (vat.in_method()) {
        vat.link_posted(vat.client_handle(index));
    } else {
        vat.post_uncancelable(io, .{ .link = vat.client_handle(index) });
    }
    return vat.client_handle(index);
}

fn map_queue_error(err: (Io.QueueClosedError || Io.Cancelable)) Error {
    return switch (err) {
        error.Closed => error.Closed,
        error.Canceled => error.Canceled,
    };
}

// ---------------------------------------------------------------------------
// Promises

fn promise_handle(vat: *Vat, index: u32) Handle {
    return .{ .index = index, .generation = vat.promises[index].generation };
}

/// Any task: `state` is read atomically, as the actor completes promises.
fn check_promise(vat: *Vat, h: Handle) void {
    const p = &vat.promises[h.index];
    assert(p.generation == h.generation);
    assert(@atomicLoad(@TypeOf(p.state), &p.state, .monotonic) != .free);
}

fn promise_init(vat: *Vat, index: u32, refs: u32) void {
    const p = &vat.promises[index];
    assert(p.state == .free);
    // The actor scans every entry, this one too while a task initializes
    // it, so a task writes only `state` and `refs`: `promise_free_one`
    // reset the rest.
    assert(p.route == .none and p.answer == null and !p.canceled);
    assert(p.result == none and p.params == none and p.pipeline == none);
    assert(p.tail == none and p.tail_of == none and p.pipelines == none);
    assert(p.queue == null and p.queued.is_empty());
    @atomicStore(@TypeOf(p.state), &p.state, .pending, .monotonic);
    p.refs.store(refs, .monotonic);
}

/// Hands the promises the actor holds free to every task. Actor only.
fn promises_spill(vat: *Vat) void {
    for (vat.promises_cache[0..vat.promises_cached]) |index| {
        vat.promise_free.putOneUncancelable(vat.io, index) catch {};
    }
    vat.promises_cached = 0;
}

/// A new pending promise with one reference. Any task.
fn promise_new_user(vat: *Vat, io: Io) Error!u32 {
    if (vat.closed.load(.acquire)) return error.Closed;
    // Only the actor running the method frees promises.
    if (vat.in_method()) return vat.promise_new() orelse error.Overloaded;
    const index = vat.promise_free.getOne(io) catch |err| return map_queue_error(err);
    vat.promise_init(index, 1);
    return index;
}

/// A new pending promise with one reference, if one is free now. Actor only.
fn promise_new(vat: *Vat) ?u32 {
    if (vat.promises_cached > 0 and !vat.closed.load(.monotonic)) {
        vat.promises_cached -= 1;
        const index = vat.promises_cache[vat.promises_cached];
        vat.promise_init(index, 1);
        return index;
    }
    var buffer: [1]u32 = undefined;
    const n = vat.promise_free.getUncancelable(vat.io, &buffer, 0) catch return null;
    if (n == 0) return null;
    vat.promise_init(buffer[0], 1);
    return buffer[0];
}

/// The caller let go of promise `index`. A call still waiting unsent in
/// this vat, which nothing else wants the result of, never runs, as in
/// C++: the caller held one reference, and the waiting call the other. A
/// stream call runs still: its sender lets go of it without waiting from
/// a server method, where C++'s flow control would keep it.
fn promise_drop(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    if (p.queue != null and p.refs.load(.monotonic) == 2 and !p.stream.sender) {
        const at = p.call;
        assert(vat.slots[at].promise.index == index);
        vat.list_remove(at);
        vat.fail_call(at, .init(.failed, "canceled"));
    }
    vat.promise_unref(index);
}

fn promise_ref(vat: *Vat, index: u32) void {
    // Freeing takes no reference: it must not run what could.
    assert(freeing == 0);
    const before = vat.promises[index].refs.fetchAdd(1, .monotonic);
    assert(before > 0);
}

fn promise_unref(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    const before = p.refs.fetchSub(1, .acq_rel);
    assert(before > 0);
    // Only a deferred local call's handle holds it now, whichever of the
    // promise and its pipelines went last: its server sees it canceled, as
    // a peer's `Finish` and a dropped caller's tail call do.
    if (before == 2 and p.state == .pending and p.route == .local and p.answer == null and
        p.deferred_held.load(.acquire) != 0)
    {
        @atomicStore(bool, &p.canceled, true, .monotonic);
    }
    // Nobody wants the result any more: a remote call is canceled, and its
    // entry is freed with its `Return`.
    if (before == 1 and vat.promise_free_ready(index)) vat.promise_free_now(index);
}

/// Sends a question's `Finish`; whether the entry can be freed now.
fn promise_free_ready(vat: *Vat, index: u32) bool {
    freeing += 1;
    defer freeing -= 1;
    const p = &vat.promises[index];
    assert(p.refs.load(.acquire) == 0);
    assert(p.answer == null);
    assert(p.queued.is_empty());
    // A local call still running holds a reference through its context,
    // until it ends with a tail call: dropping it then cancels that.
    assert(p.state == .done or p.route != .local or p.tail != none);
    if (p.route == .question) {
        vat.send_finish(index);
        if (!p.route.question.returned) return false;
    }
    return true;
}

/// Frees entry `index`, and each tail call it held the last reference to.
/// A loop: a peer chains tail links with `takeFromOtherQuestion` on calls
/// this vat forwards back to it, as many as there are promises.
fn promise_free_now(vat: *Vat, index: u32) void {
    // Freeing drops references, which can free more entries, but starts
    // no call: what it lets go waits for the end of the command.
    freeing += 1;
    defer freeing -= 1;
    var at = index;
    for (0..vat.promises.len) |_| {
        const tail = vat.promise_free_one(at);
        if (tail == none) return;
        const before = vat.promises[tail].refs.fetchSub(1, .acq_rel);
        assert(before > 0);
        if (before != 1 or !vat.promise_free_ready(tail)) return;
        at = tail;
    }
    unreachable;
}

/// The one place an entry is freed: no references, and no question the
/// peer still answers. Returns its tail call, whose reference the caller
/// drops next.
fn promise_free_one(vat: *Vat, index: u32) u32 {
    const p = &vat.promises[index];
    assert(p.refs.load(.acquire) == 0);
    assert(p.route != .question or p.route.question.returned);
    if (p.route == .question) vat.question_unlink(index);
    assert(p.pipelines == none);
    assert(p.queue == null);
    // The tail holds no reference back, so it never outlives this one.
    assert(p.tail_of == none);
    const tail_index = p.tail;
    if (tail_index != none) {
        const tail = &vat.promises[tail_index];
        assert(tail.tail_of == index);
        tail.tail_of = none;
        // As in `rpc.c++`, the caller owns its tail call, local or a
        // running answer whose results a question took: dropping the caller
        // cancels it. A question goes with its `Finish`.
        const taken = tail.answer != null and tail.answer.?.taken;
        if (tail.state == .pending and (tail.route == .local or taken)) {
            @atomicStore(bool, &tail.canceled, true, .monotonic);
        }
    }
    // A window holds a reference until its call ends. A stream call that
    // ended with a tail call and lost its caller cancels that: its server
    // takes the next call once the command is handled, as it would once
    // the tail call returned.
    assert(p.stream.role != .window);
    if (p.stream.role == .server) vat.stream_ended(index);
    if (p.result != none) vat.slot_unref(p.result);
    if (p.params != none) vat.slot_unref(p.params);
    if (p.pipeline != none) vat.slot_unref(p.pipeline);
    // A stale handle may load the hold at any time: it is already 0, and
    // stays out of the reset's plain stores.
    assert(p.deferred_held.load(.acquire) == 0);
    const fresh: PromiseEntry = .{ .generation = p.generation +% 1 };
    inline for (@typeInfo(PromiseEntry).@"struct".field_names) |name| {
        if (comptime !std.mem.eql(u8, name, "deferred_held")) {
            @field(p, name) = @field(fresh, name);
        }
    }
    // Closed by `shutdown`, after which no task takes a promise.
    if (vat.promises_cached == slots_cache_max) vat.promises_spill();
    vat.promises_cache[vat.promises_cached] = index;
    vat.promises_cached += 1;
    return tail_index;
}

/// The promise of a call now has a route, so calls queued on its pipeline
/// can follow it.
fn promise_routed(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    assert(p.route != .none);
    if (p.route == .local) return;
    vat.redeliver(&p.queued);
}

/// Delivers again every call in `list`, which is emptied first.
fn redeliver(vat: *Vat, list: *List) void {
    // The outermost redelivery left `ready` empty.
    if (list.is_empty()) return assert(vat.redelivering > 0 or vat.ready.is_empty());
    vat.redeliver_list(list, false);
}

/// Redelivers `list` as `redeliver` does, but a call whose caller canceled
/// it fails instead of starting, as `rpc.c++` drops a canceled answer's
/// call before it runs.
fn redeliver_uncanceled(vat: *Vat, list: *List) void {
    vat.redeliver_list(list, true);
}

/// A call that ends can redeliver the calls waiting on it, which can end
/// in turn: a chain a peer builds would recurse once per call. Past
/// `redelivering_max` levels the calls wait in `ready` instead, and the
/// outermost redelivery delivers them, in order, once its own are out.
fn redeliver_list(vat: *Vat, list: *List, uncanceled: bool) void {
    // Failing a canceled call nests one level at most: what it ends waits.
    if (vat.redelivering == redelivering_max) return vat.deliver_all(list, uncanceled, true);
    vat.redelivering += 1;
    vat.deliver_all(list, uncanceled, false);
    vat.redelivering -= 1;
    if (vat.redelivering > 0) return;
    for (0..vat.slots.len + vat.probes.len + 1) |_| {
        if (vat.ready.is_empty()) return;
        vat.redelivering = 1;
        vat.deliver_all(&vat.ready, false, false);
        vat.redelivering = 0;
    }
    unreachable;
}

/// Delivers every call in `list`, or with `later`, moves them to `ready`.
fn deliver_all(vat: *Vat, list: *List, uncanceled: bool, later: bool) void {
    var at = list.head;
    list.* = .{};
    var count: u32 = 0;
    while (at != none) : (count += 1) {
        assert(count < vat.slots.len + vat.probes.len);
        const at_next = vat.next_of(at);
        const next = at_next.*;
        at_next.* = none;
        vat.prev_of(at).* = none;
        vat.queue_of(at).* = null;
        if (uncanceled and vat.canceled(at)) {
            vat.fail_call(at, .init(.failed, "canceled"));
        } else if (later) {
            vat.list_push(&vat.ready, at);
        } else {
            vat.deliver(at);
        }
        at = next;
    }
}

/// Whether the caller of call `at`, a slot, canceled it.
fn canceled(vat: *Vat, at: u32) bool {
    return at < vat.slots.len and
        @atomicLoad(bool, &vat.promises[vat.slots[at].promise.index].canceled, .monotonic);
}

fn list_push(vat: *Vat, list: *List, index: u32) void {
    assert(vat.next_of(index).* == none);
    if (list.tail == none) {
        list.head = index;
    } else {
        vat.next_of(list.tail).* = index;
    }
    vat.prev_of(index).* = list.tail;
    list.tail = index;
    vat.queue_of(index).* = list;
    if (index < vat.slots.len) vat.promises[vat.slots[index].promise.index].call = index;
}

/// Takes an entry out of the list it waits in.
fn list_remove(vat: *Vat, index: u32) void {
    const list = vat.queue_of(index).*.?;
    const prev = vat.prev_of(index).*;
    const next = vat.next_of(index).*;
    if (prev == none) list.head = next else vat.next_of(prev).* = next;
    if (next == none) list.tail = prev else vat.prev_of(next).* = prev;
    vat.next_of(index).* = none;
    vat.prev_of(index).* = none;
    vat.queue_of(index).* = null;
}

/// The link of a list entry: a call's slot, or a probe past the slots.
fn next_of(vat: *Vat, index: u32) *u32 {
    if (index < vat.slots.len) return &vat.slots[index].next;
    return &vat.probes[index - vat.slots.len].next;
}

fn prev_of(vat: *Vat, index: u32) *u32 {
    if (index < vat.slots.len) return &vat.slots[index].prev;
    return &vat.probes[index - vat.slots.len].prev;
}

/// The list an entry waits in: kept on a call's promise, so `link` can
/// tell what an unsent call waits for.
fn queue_of(vat: *Vat, index: u32) *?*List {
    if (index < vat.slots.len) return &vat.promises[vat.slots[index].promise.index].queue;
    return &vat.probes[index - vat.slots.len].queue;
}

// ---------------------------------------------------------------------------
// Streaming

/// Stream call `index` leaves this vat through node `at`: it counts against
/// the node's window until its `Return`, and holds its promise and the node
/// until then, so neither its sender nor the capability's holders cancel
/// it. The window moves with the node's resolution: see `stream_adopt`. Its sender
/// goes on now if the window has room. Returns false when the call failed
/// instead, as an earlier stream call through the node did.
fn stream_send(vat: *Vat, at: u32, index: u32) bool {
    const p_index = vat.slots[index].promise.index;
    const p = &vat.promises[p_index];
    if (!p.stream.sender) return true;
    assert(p.stream.role == .none);
    const e = &vat.clients[at];
    if (e.stream.failed != none) {
        vat.fail_call(index, vat.promises[e.stream.failed].failure);
        return false;
    }
    const bytes = vat.slot_wire_bytes(index);
    e.stream.bytes += bytes;
    e.stream.calls += 1;
    e.stream.bytes_max = @max(e.stream.bytes_max, bytes);
    p.stream.role = .window;
    p.stream.node = .{ .index = at, .generation = e.generation };
    p.stream.bytes = bytes;
    vat.promise_ref(p_index);
    _ = vat.client_dup_index(at);
    if (vat.stream_room(at)) {
        vat.stream_ready(p_index, .released);
    } else {
        const blocked = &e.stream.blocked;
        if (blocked.tail == none) {
            blocked.head = p_index;
        } else {
            vat.promises[blocked.tail].stream.next = p_index;
        }
        blocked.tail = p_index;
    }
    return true;
}

/// Whether node `at`'s stream calls in flight leave room for more, as
/// `WindowFlowController::isReady` decides, and hold at most half the
/// connection's questions, so other calls can go on.
fn stream_room(vat: *Vat, at: u32) bool {
    const w = &vat.clients[at].stream;
    if (w.calls >= @max(1, vat.options.calls_max / 2)) return false;
    return w.bytes <= w.bytes_max or w.bytes < stream_window_bytes + w.bytes_max;
}

/// A stream call, promise `index`, runs on node `at`'s local server: later
/// calls to the node wait until it ends. It holds the node until then: its
/// params hold it too, but go before `servers_redeliver` lets it go, and
/// may be the last holder once the capability's holders let go.
fn stream_serve(vat: *Vat, at: u32, index: u32) void {
    const e = &vat.clients[at];
    assert(e.kind == .local);
    assert(!e.stream.busy);
    const p = &vat.promises[index];
    assert(p.stream.role == .none);
    _ = vat.client_dup_index(at);
    e.stream.busy = true;
    p.stream.role = .server;
    p.stream.node = .{ .index = at, .generation = e.generation };
}

/// Promise `index` is done or freed: its node's window gets the room back,
/// or its local server takes the calls that waited once the command is
/// handled (see `servers_redeliver`). A failure fails later stream
/// calls through the node, and on a local server every later call.
fn stream_ended(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    if (p.stream.role == .none) return;
    const role = p.stream.role;
    const node = p.stream.node;
    p.stream.role = .none;
    p.stream.node = .{};
    switch (role) {
        .none => unreachable,
        .server => {
            const e = &vat.clients[node.index];
            assert(e.generation == node.generation);
            assert(e.stream.busy);
            // A call that failed before the tail call it made was canceled,
            // or its results went to the caller: C++ breaks the server only
            // when the call, its tail call included, is rejected.
            const t = p.tail;
            const rejected = p.failed and (t == none or vat.promises[t].state == .done);
            if (rejected and e.stream.failed == none) {
                vat.promise_ref(index);
                e.stream.failed = index;
                // The server keeps only the failure: a tail call it ended
                // with is done, and its question finishes now, as a
                // window's does.
                if (t != none) {
                    assert(vat.promises[t].tail_of == index);
                    p.tail = none;
                    vat.promises[t].tail_of = none;
                    vat.promise_unref(t);
                }
            }
            // The server takes the calls that waited once the command is
            // handled, as `send_due` sends: this can run in a free, which
            // starts no call. It stays busy until then.
            e.stream.due_next = vat.servers_due;
            vat.servers_due = node.index;
        },
        .window => {
            // The window is where the node leads now.
            const end = vat.stream_end(node.index);
            const w = &vat.clients[end].stream;
            w.bytes -= p.stream.bytes;
            w.calls -= 1;
            if (p.stream.outcome == .pending) vat.stream_unblock(end, index);
            // A local server's failure fails every call to it: a peer's
            // stays with the window it came through, as `rpc.c++` keeps a
            // flow controller per connection.
            const keep = p.failed and w.failed == none and vat.clients[end].kind != .local;
            if (keep) {
                vat.promise_ref(index);
                w.failed = index;
            }
            vat.stream_release(end);
            // The references `stream_send` took.
            vat.client_unref_index(node.index);
            vat.promise_unref(index);
            // The window keeps only the failure: the question is done, as
            // `rpc.c++` drops the response once it keeps the exception.
            if (keep and p.route == .question and p.route.question.returned) vat.send_finish(index);
        },
    }
}

/// Lets the senders blocked on node `at` go on, oldest first, while its
/// window has room, or fails them all once a stream call through it failed.
fn stream_release(vat: *Vat, at: u32) void {
    const e = &vat.clients[at];
    const failed = e.stream.failed;
    while (e.stream.blocked.head != none) {
        if (failed == none and !vat.stream_room(at)) return;
        const head = e.stream.blocked.head;
        vat.stream_unblock(at, head);
        if (failed == none) {
            vat.stream_ready(head, .released);
        } else {
            vat.promises[head].stream.reject = vat.promises[failed].failure.kind;
            vat.stream_ready(head, .rejected);
        }
    }
}

/// Takes promise `index` out of node `at`'s blocked list.
fn stream_unblock(vat: *Vat, at: u32, index: u32) void {
    const blocked = &vat.clients[at].stream.blocked;
    var prev: u32 = none;
    var it = blocked.head;
    for (0..vat.promises.len) |_| {
        assert(it != none);
        const next = vat.promises[it].stream.next;
        if (it == index) {
            if (prev == none) blocked.head = next else vat.promises[prev].stream.next = next;
            if (blocked.tail == index) blocked.tail = prev;
            vat.promises[index].stream.next = none;
            return;
        }
        prev = it;
        it = next;
    }
    unreachable;
}

/// Node `from` now forwards to `target`: its window, and the senders
/// blocked on it, go where it leads, as `rpc.c++`'s `adoptFlowController`
/// moves them.
fn stream_adopt(vat: *Vat, from: u32, target: u32) void {
    const w = &vat.clients[from].stream;
    assert(!w.busy);
    if (w.calls == 0 and w.failed == none) {
        assert(w.blocked.is_empty());
        w.* = .{};
        return;
    }
    const end = vat.stream_end(target);
    assert(end != from);
    const v = &vat.clients[end].stream;
    v.bytes += w.bytes;
    v.calls += w.calls;
    v.bytes_max = @max(v.bytes_max, w.bytes_max);
    if (!w.blocked.is_empty()) {
        if (v.blocked.tail == none) {
            v.blocked.head = w.blocked.head;
        } else {
            vat.promises[v.blocked.tail].stream.next = w.blocked.head;
        }
        v.blocked.tail = w.blocked.tail;
    }
    // As in `stream_ended`, a window's failure does not reach a local server.
    if (v.failed == none and vat.clients[end].kind != .local) {
        v.failed = w.failed;
    } else if (w.failed != none) {
        vat.promise_unref(w.failed);
    }
    w.* = .{};
    vat.stream_release(end);
}

/// The node whose window holds stream calls sent through node `index`: the
/// end of its forwards, past embargoes, since one can start on a node after
/// its window moved on.
fn stream_end(vat: *Vat, index: u32) u32 {
    return vat.follow(index, none, true);
}

/// Node `index` is being freed. Its stream calls in flight held it, so
/// only a failure it kept is left.
fn stream_node_free(vat: *Vat, index: u32) void {
    const e = &vat.clients[index];
    assert(!e.stream.busy);
    assert(e.stream.calls == 0 and e.stream.blocked.is_empty());
    if (e.stream.failed != none) vat.promise_unref(e.stream.failed);
    e.stream = .{};
}

/// Lets a stream call's sender go on, once.
fn stream_ready(vat: *Vat, index: u32, outcome: @FieldType(PromiseStream, "outcome")) void {
    const p = &vat.promises[index];
    assert(p.stream.sender);
    if (p.stream.outcome != .pending) return;
    p.stream.outcome = outcome;
    p.ready.set(vat.io);
}

/// The bytes of the message in a slot, as it goes on the wire.
fn slot_wire_bytes(vat: *Vat, index: u32) u32 {
    const slot = &vat.slots[index];
    // Only `send_stream` makes a stream call, in a slot it builds.
    assert(slot.state == .building);
    return @intCast(slot.builder.segment(0).len);
}

// ---------------------------------------------------------------------------
// The API that generated code wraps. Any task may use these.

pub const RawRequest = struct {
    vat: *Vat,
    slot: u32,
    /// Built by the actor for a tail call: see `CallContext.tail_request`.
    /// It is never sent, and a discard frees it at once, since the actor
    /// posting to its own inbox could wait forever.
    actor: bool = false,

    /// The parameters' pointer in the message being built.
    pub fn content(self: RawRequest) Error!layout.PointerBuilder {
        const slot = &self.vat.slots[self.slot];
        return .{ .msg = &slot.builder, .seg = 0, .word = slot.content_word };
    }

    pub fn send(self: RawRequest, io: Io) Error!RawPromise {
        return self.start(io, false);
    }

    fn start(self: RawRequest, io: Io, stream: bool) Error!RawPromise {
        const vat = self.vat;
        assert(!self.actor);
        // One reference for the caller, one for the call until it is routed.
        // Failing, the request stays the caller's, to discard.
        const p = try vat.promise_new_user(io);
        vat.promise_ref(p);
        vat.promises[p].stream.sender = stream;
        vat.slots[self.slot].promise = vat.promise_handle(p);
        // After `shutdown` nothing would route the call or wake its waiter.
        // Its slot and promise, taken as the inbox closed, go with the vat.
        if (vat.in_method()) {
            vat.post_in_method(.{ .call = self.slot }) catch return error.Closed;
        } else {
            vat.inbox.putOneUncancelable(io, .{ .call = self.slot }) catch return error.Closed;
        }
        if (vat.wake) |w| w.function(w.ctx);
        return .{ .vat = vat, .handle = vat.promise_handle(p) };
    }

    /// Sends a call to a `-> stream` method, and returns once the window of
    /// the capability it leaves through has room for more, or once the call
    /// ended when it runs in this vat. Fails when it failed, or when an
    /// earlier stream call through the same capability did. Takes the
    /// request either way: a failure does not say whether the call went.
    ///
    /// From a server method of the same vat, which runs on the actor that
    /// moves the window, it returns once the call is queued, without
    /// waiting for flow control, which would wait for the actor itself. A
    /// failure then shows on a later call through the capability, and a
    /// method that sends faster than the window drains gets `Overloaded`
    /// once the vat's slots or promises run out.
    pub fn send_stream(self: RawRequest, io: Io) Error!void {
        const vat = self.vat;
        var promise = self.start(io, true) catch |err| {
            self.discard(io);
            return err;
        };
        defer promise.deinit(io);
        if (vat.in_method()) return;
        const p = &vat.promises[promise.handle.index];
        try p.ready.wait(io);
        return switch (p.stream.outcome) {
            .pending => unreachable,
            .released => {},
            .done => if (p.failed) p.failure.to_error() else {},
            .rejected => (Failure{ .kind = p.stream.reject }).to_error(),
        };
    }

    pub fn discard(self: RawRequest, io: Io) void {
        // On the actor, posting to its own inbox could wait forever.
        if (self.actor or self.vat.in_method()) return self.vat.slot_unref(self.slot);
        self.vat.post_uncancelable(io, .{ .discard = self.slot });
    }
};

/// Starts a request: a `Message.call` in a fresh slot. Any task.
pub fn request_start(
    vat: *Vat,
    io: Io,
    target: Client,
    interface_id: u64,
    method_id: u16,
) Error!RawRequest {
    if (vat.closed.load(.acquire)) return error.Closed;
    // Only the actor running the method frees slots.
    const slot = if (vat.in_method())
        vat.slot_try_take() orelse return error.Overloaded
    else
        try vat.slots_free.take(io);
    const request: RawRequest = .{ .vat = vat, .slot = slot };
    try request_init(request, io, target, interface_id, method_id);
    return request;
}

fn request_init(
    request: RawRequest,
    io: Io,
    target: Client,
    interface_id: u64,
    method_id: u16,
) Error!void {
    const vat = request.vat;
    vat.slot_build(request.slot);
    errdefer request.discard(io);
    const root = try vat.slots[request.slot].builder.init_root(wire.Message);
    const call = try root.init_call();
    call.set_interface_id(interface_id);
    call.set_method_id(method_id);
    vat.slots[request.slot].content_word = (try call.init_params()).get_content().word;
    vat.slots[request.slot].target = target.dup();
}

pub const RawPromise = struct {
    vat: *Vat,
    handle: Handle,

    pub fn wait(self: RawPromise, io: Io) Error!RawResponse {
        const vat = self.vat;
        vat.check_promise(self.handle);
        if (vat.in_method()) {
            @panic("a server method waits for a result: " ++
                "only the actor running it could end the wait");
        }
        const p = &vat.promises[self.handle.index];
        if (!p.event.isSet()) try wait_slow(vat, io, &p.event);
        assert(p.state == .done);
        if (p.failed) return p.failure.to_error();
        if (p.result == none) return .{ .reader = null, .vat = vat, .handle = self.handle };
        p.reader = vat.slots[p.result].reader;
        return .{ .reader = &p.reader, .vat = vat, .handle = self.handle };
    }

    /// Waits for a result that is not done yet. A result often lands within
    /// microseconds: spinning that long first spares the actor a futex wake,
    /// while another core runs it and recent waits were that short.
    fn wait_slow(vat: *Vat, io: Io, event: *Io.Event) Io.Cancelable!void {
        const start = Io.Clock.awake.now(io).nanoseconds;
        const average = vat.wait_ns.load(.monotonic);
        const others = vat.waiters.fetchAdd(1, .monotonic);
        defer _ = vat.waiters.fetchSub(1, .monotonic);
        if (others < vat.spinners_max and average <= spin_ns_max) {
            spin: while (true) {
                for (0..spin_check_count) |_| {
                    if (event.isSet()) break :spin;
                    std.atomic.spinLoopHint();
                }
                if (Io.Clock.awake.now(io).nanoseconds - start >= spin_ns_max) break;
            }
        }
        try event.wait(io);
        const waited: u64 = @intCast(@max(0, Io.Clock.awake.now(io).nanoseconds - start));
        // Only whether waits end within the spin matters: one long wait
        // must not keep the spin off for the many short ones after it.
        const sample: u32 = @intCast(@min(waited, 2 * spin_ns_max));
        // An average over about the last eight waits.
        const next = @as(i64, average) + @divTrunc(@as(i64, sample) - average, 8);
        vat.wait_ns.store(@intCast(next), .monotonic);
    }

    pub fn failure(self: RawPromise) ?*const Failure {
        const p = &self.vat.promises[self.handle.index];
        if (!p.event.isSet() or !p.failed) return null;
        return &p.failure;
    }

    pub fn deinit(self: RawPromise, io: Io) void {
        self.vat.post_uncancelable(io, .{ .drop_promise = self.handle });
    }
};

/// Results to read, valid until the promise's `deinit`.
pub const RawResponse = struct {
    /// A copy of the result slot's reader, with its own traversal budget,
    /// kept in the promise's entry so the response can move.
    reader: ?*layout.MessageReader,
    /// The promise it came from, checked on each read: its entry, which
    /// holds `reader`, goes to another call after the promise's `deinit`.
    vat: *Vat,
    handle: Handle,

    pub fn content(self: RawResponse) Error!layout.PointerReader {
        self.vat.check_promise(self.handle);
        const r = self.reader orelse return .{};
        const ret = try (try r.get_root(wire.Message)).get_return();
        return (try ret.get_results()).get_content();
    }
};

pub const CallContext = struct {
    vat: *Vat,
    promise: Handle,
    params_reader: layout.MessageReader,
    /// The call, read from `params_reader` by `dispatch`: valid only while
    /// the method runs, as it points into this context.
    call: wire.Call.Reader = undefined,
    results_slot: u32 = none,
    interface_id: u64,
    method_id: u16,
    deferred: bool = false,
    /// The call the method ended with: see `tail_call`.
    tail_slot: u32 = none,
    /// See `pipeline_content`.
    pipeline_slot: u32 = none,
    pipeline_set: bool = false,
    /// A handle's reference to the params, from `defer_return` until the
    /// handle ends its call.
    params_slot: u32 = none,
    /// The method is a `-> stream` method: later calls to the server wait
    /// until it ends. Set by `Server.of`'s dispatch.
    stream: bool = false,
    /// What the method failed with through `Call.fail`.
    failure: ?Failure = null,

    /// Whether its method runs, on this thread: a context is valid only
    /// then. Reads nothing through `self`, which may be gone.
    pub fn running(self: *const CallContext) bool {
        return method_ctx == self;
    }

    pub fn params_content(self: *CallContext) Error!layout.PointerReader {
        return (try self.call.get_params()).get_content();
    }

    /// The results' pointer, in a slot taken on first use: from the actor
    /// without waiting (`io` null), or from another task, waiting.
    pub fn results_content(self: *CallContext, io: ?Io) Error!layout.PointerBuilder {
        // After `defer_return` the results are the handle's: the method's
        // copy of the context would take a slot nobody sends or frees.
        assert(io != null or !self.deferred);
        // After `tail_call` the results are the tail call's: a slot taken
        // now would never be sent or freed.
        assert(self.tail_slot == none);
        return self.vat.return_content(&self.results_slot, io);
    }

    /// The pipeline's pointer: results with only their capabilities, for
    /// calls pipelined on this one before it returns. In a slot taken on
    /// first use, as `results_content` takes one. `set_pipeline` hands it
    /// to the actor.
    pub fn pipeline_content(self: *CallContext, io: ?Io) Error!layout.PointerBuilder {
        assert(!self.pipeline_set);
        return self.vat.return_content(&self.pipeline_slot, io);
    }

    /// Calls pipelined on this one go where the pipeline's capabilities
    /// lead from when the method returns, without waiting for its results,
    /// as C++'s `setPipeline` does. Only a deferred call can use it.
    pub fn set_pipeline(self: *CallContext) void {
        assert(self.pipeline_slot != none);
        assert(!self.pipeline_set);
        self.pipeline_set = true;
    }

    /// Starts a call whose results become this call's, built without
    /// waiting, as the method runs on the actor.
    pub fn tail_request(
        self: *CallContext,
        target: Client,
        interface_id: u64,
        method_id: u16,
    ) Error!RawRequest {
        const vat = self.vat;
        if (target.is_null()) return error.NullCapability;
        // A client of another vat names none of this vat's nodes.
        if (target.vat != vat) return error.InvalidCapability;
        const index = vat.slot_try_take() orelse return error.Overloaded;
        const request: RawRequest = .{ .vat = vat, .slot = index, .actor = true };
        try request_init(request, vat.io, target, interface_id, method_id);
        return request;
    }

    /// Ends the method with `request`, a call from `tail_request`: the
    /// caller gets its results, and its pipelined calls go to that call.
    pub fn tail_call(self: *CallContext, request: RawRequest) void {
        assert(request.actor);
        assert(!self.deferred);
        assert(self.results_slot == none);
        assert(self.tail_slot == none);
        self.tail_slot = request.slot;
    }

    pub fn defer_return(self: *CallContext) RawDeferred {
        assert(!self.deferred);
        assert(self.tail_slot == none);
        self.deferred = true;
        self.vat.deferred += 1;
        self.vat.promise_ref(self.promise.index);
        self.vat.promises[self.promise.index].deferred_held.store(held_tag(self.promise), .release);
        var ctx = self.*;
        // A pipeline built so far is the method's, set as it returns.
        ctx.pipeline_slot = none;
        ctx.pipeline_set = false;
        // The handle reads the params until it ends the call, which a
        // shutdown or the method failing may end first.
        const params = self.vat.promises[self.promise.index].params;
        assert(params != none);
        assert(self.vat.slots[params].refs > 0);
        self.vat.slots[params].refs += 1;
        ctx.params_slot = params;
        const open = self.vat.handles.fetchAdd(1, .monotonic);
        assert(open < self.vat.promises.len);
        // Results written so far are the handle's: a method that fails
        // after this must not free them too.
        self.results_slot = none;
        return .{ .ctx = ctx };
    }

    pub fn is_canceled(self: *CallContext) bool {
        return @atomicLoad(bool, &self.vat.promises[self.promise.index].canceled, .monotonic);
    }
};

pub const RawDeferred = struct {
    ctx: CallContext,

    pub fn params_content(self: *RawDeferred) Error!layout.PointerReader {
        assert(self.ctx.promise.index != none); // Used after its end.
        // Its copy of the context reads the call anew: `ctx.call` points
        // into the method's.
        const call = try (try self.ctx.params_reader.get_root(wire.Message)).get_call();
        return (try call.get_params()).get_content();
    }

    /// From a method, on the actor, the slot is taken without waiting:
    /// only the actor frees one.
    pub fn results_content(self: *RawDeferred, io: Io) Error!layout.PointerBuilder {
        assert(self.ctx.promise.index != none); // Used after its end.
        const vat = self.ctx.vat;
        return vat.return_content(&self.ctx.results_slot, if (vat.in_method()) null else io);
    }

    pub fn is_canceled(self: *RawDeferred) bool {
        return self.ctx.is_canceled();
    }

    pub fn pipeline_content(self: *RawDeferred, io: Io) Error!layout.PointerBuilder {
        return self.ctx.pipeline_content(if (self.ctx.vat.in_method()) null else io);
    }

    /// Hands the pipeline to the actor: see `CallContext.set_pipeline`.
    pub fn set_pipeline(self: *RawDeferred, io: Io) void {
        assert(self.ctx.pipeline_slot != none);
        // The handle already ended its call: nothing is left to pipeline.
        if (self.ctx.promise.index == none) return self.drop_pipeline(io);
        const slot = self.ctx.pipeline_slot;
        self.ctx.pipeline_slot = none;
        self.ctx.vat.post_uncancelable(io, .{ .pipeline = .{
            .promise = self.ctx.promise,
            .slot = slot,
        } });
    }

    /// Ends the call with `request`, a call from another task's
    /// `request_start`: as `CallContext.tail_call` does.
    pub fn tail_call(self: *RawDeferred, io: Io, request: RawRequest) void {
        assert(!request.actor);
        // The handle ends its call once: see `finish`.
        if (self.ctx.promise.index == none) return request.discard(io);
        // Its slot is another vat's, which this vat's actor cannot run.
        if (request.vat != self.ctx.vat) {
            request.discard(io);
            return self.finish(io, .init(.failed, "tail call to a capability of another vat"));
        }
        defer self.ended();
        assert(self.ctx.results_slot == none);
        self.drop_pipeline(io);
        const ended_now = self.ctx.vat.end_deferred(io, self.ctx.promise, null, .{ .tail = .{
            .promise = self.ctx.promise,
            .slot = request.slot,
            .params = self.ctx.params_slot,
        } });
        if (!ended_now) {
            request.discard(io);
            self.ctx.vat.post_uncancelable(io, .{ .params_end = self.ctx.params_slot });
        }
    }

    /// Hands the results, or `failure`, to the actor: see `end_deferred`.
    pub fn finish(self: *RawDeferred, io: Io, failure: ?Failure) void {
        // The handle ends its call once: used again, it would end another
        // call that took its promise entry since.
        if (self.ctx.promise.index == none) return;
        defer self.ended();
        self.drop_pipeline(io);
        const results = self.ctx.results_slot;
        const command: Command = .{ .deferred_return = .{
            .promise = self.ctx.promise,
            .result = results,
            .failed = failure != null,
            .params = self.ctx.params_slot,
        } };
        const vat = self.ctx.vat;
        if (vat.end_deferred(io, self.ctx.promise, failure, command)) return;
        // Results written meanwhile go back unused.
        if (results != none) vat.post_uncancelable(io, .{ .discard = results });
        vat.post_uncancelable(io, .{ .params_end = self.ctx.params_slot });
    }

    /// The handle ended its call, and may no longer read its params.
    fn ended(self: *RawDeferred) void {
        self.ctx.promise.index = none;
        const before = self.ctx.vat.handles.fetchSub(1, .release);
        assert(before > 0);
    }

    /// A pipeline built but never set goes back unused.
    fn drop_pipeline(self: *RawDeferred, io: Io) void {
        if (self.ctx.pipeline_slot == none) return;
        self.ctx.vat.post_uncancelable(io, .{ .discard = self.ctx.pipeline_slot });
        self.ctx.pipeline_slot = none;
    }
};

/// A `Return` with results, in the slot `slot` names, taken on first use:
/// from the actor without waiting (`io` null), or from another task,
/// waiting. Returns the results' content pointer.
fn return_content(vat: *Vat, slot: *u32, io: ?Io) Error!layout.PointerBuilder {
    if (slot.* == none) {
        const index = if (io) |i| try vat.slots_free.take(i) else vat.slot_try_take() orelse
            return error.Overloaded;
        vat.slot_build(index);
        slot.* = index;
        const ret = try (try vat.slots[index].builder.init_root(wire.Message)).init_return();
        const content = (try ret.init_results()).get_content();
        vat.slots[index].content_word = content.word;
        return content;
    }
    const s = &vat.slots[slot.*];
    return .{ .msg = &s.builder, .seg = 0, .word = s.content_word };
}

/// Tests only: runs in `end_deferred` right after it posted an end.
pub var test_end_posted: if (builtin.is_test) ?*const fn () void else void =
    if (builtin.is_test) null else {};

/// Posts `command`, which ends deferred call `h`, with `failure` if any,
/// and returns true, unless a shutdown failed the call first, or the
/// method that deferred it failed: then the caller frees what the handle
/// built and returns its params with `params_end`. `fail_deferred` closes
/// the inbox under `deferred_lock`, so the end is posted under it too; but
/// posting never waits there, as the actor, which alone makes room in the
/// inbox, may wait for the lock. A full inbox is waited for without it,
/// and the hold put back. Any task.
fn end_deferred(
    vat: *Vat,
    io: Io,
    h: Handle,
    failure: ?Failure,
    command: Command,
) bool {
    const p = &vat.promises[h.index];
    while (true) {
        vat.deferred_lock.lockUncancelable(io);
        // A shutdown may also have freed the promise.
        if (vat.closed.load(.monotonic) or p.deferred_held.load(.acquire) != held_tag(h)) {
            vat.deferred_lock.unlock(io);
            return false;
        }
        assert(p.state == .pending and p.route == .local);
        // The promise is the deferred call's until the command is applied.
        if (failure) |f| p.failure = f;
        // Cleared before the post: once the actor applies it, the entry may
        // be freed and held by the next deferred call. The lock hides the
        // zero from the other readers, `fail_deferred` and `dispatch`.
        p.deferred_held.store(0, .release);
        const posted = if (vat.in_method()) posted: {
            vat.post_in_method(command) catch unreachable; // Not closed.
            break :posted true;
        } else (vat.inbox.putUncancelable(io, (&command)[0..1], 0) catch unreachable) == 1;
        if (!posted) p.deferred_held.store(held_tag(h), .release);
        if (builtin.is_test and posted) if (test_end_posted) |hook| hook();
        vat.deferred_lock.unlock(io);
        if (vat.wake) |w| w.function(w.ctx);
        if (posted) return true;
        // Waits for room, without the lock.
        vat.inbox.putOneUncancelable(io, .dropped) catch {};
    }
}

/// What `PromiseEntry.deferred_held` holds while the call `h` names is
/// deferred.
fn held_tag(h: Handle) u64 {
    return @as(u64, 1) << 32 | h.generation;
}

/// Closes the inbox and fails each deferred call whose task has not ended
/// it: nothing would apply the end it posts later.
fn fail_deferred(vat: *Vat) void {
    // Under the lock, so a task that ended its call first posted it before
    // the close, and the actor applies it. A local server may end a call
    // on the actor as completing one runs it, so completion waits.
    vat.deferred_lock.lockUncancelable(vat.io);
    vat.closed.store(true, .release);
    vat.inbox.close(vat.io);
    vat.deferred_lock.unlock(vat.io);
    // Past the lock every task finds `closed`, so a hold left belongs to the
    // shutdown.
    for (vat.promises, 0..) |*p, i| {
        if (p.deferred_held.swap(0, .acq_rel) == 0) continue;
        assert(p.state == .pending and p.route == .local);
        assert(vat.deferred > 0);
        vat.deferred -= 1;
        vat.complete(@intCast(i), none, .init(.disconnected, "vat shut down"));
        vat.promise_unref(@intCast(i));
    }
}

fn finish_deferred(vat: *Vat, index: u32, result: u32, failed: bool) void {
    const p = &vat.promises[index];
    assert(p.state == .pending and p.result == none);
    assert(vat.deferred > 0);
    vat.deferred -= 1;
    vat.complete(index, result, if (failed) p.failure else null);
    vat.promise_unref(index);
}

// ---------------------------------------------------------------------------
// Calls

fn start_call(vat: *Vat, index: u32) void {
    const slot = &vat.slots[index];
    assert(slot.state == .building);
    vat.check_promise(slot.promise);
    vat.deliver(index);
}

/// Routes the call in `index` toward its target: to a local server, to a
/// peer, or onto a queue until a promise resolves or an embargo lifts. The
/// call's slot holds a reference to its target and to its promise.
fn deliver(vat: *Vat, index: u32) void {
    if (index >= vat.slots.len) return vat.deliver_probe(index);
    const at = vat.walk(vat.slots[index].target.index);
    const e = &vat.clients[at];
    if (e.embargo != null) {
        // The embargo forwards, once it lifts, to where the call goes: a
        // pipeline on the call's own result, or on a call that waits for
        // it, would leave it waiting on itself, as in the pipeline case.
        if (vat.pipeline_promise(at)) |pipe| if (vat.waits_on_itself(index, pipe)) {
            return vat.fail_call(index, .init(.failed, "call waits for its own result"));
        };
        return vat.list_push(&e.queued, index);
    }
    switch (e.kind) {
        .free, .forward => unreachable,
        // `shutdown` broke every local promise it found, as nothing would
        // resolve one later: one a task made since breaks too.
        .promise => if (vat.stopping) {
            return vat.fail_call(index, .init(.disconnected, "vat shut down"));
        } else return vat.list_push(&e.queued, index),
        .broken => |f| return vat.fail_call(index, f),
        .local => |server| {
            // After `shutdown`, nothing would apply the end of a deferred
            // call: a call a task posted just before it fails.
            if (vat.stopping) return vat.fail_call(index, .init(.disconnected, "vat shut down"));
            if (e.stream.failed != none) {
                return vat.fail_call(index, vat.promises[e.stream.failed].failure);
            }
            if (e.stream.busy) return vat.list_push(&e.queued, index);
            return vat.dispatch(server, index, at);
        },
        .import => |imp| {
            if (!vat.stream_send(at, index)) return;
            e.received_call = true;
            return vat.send_call(imp.session, index, .{ .imported = imp.id });
        },
        .pipeline => vat.deliver_pipeline(index, at),
    }
}

/// `deliver` for a call to pipeline node `at`.
fn deliver_pipeline(vat: *Vat, index: u32, at: u32) void {
    const e = &vat.clients[at];
    const pl = e.kind.pipeline;
    // A tail call a method made runs before the method's posted
    // `.link`: link the pipeline now, which may move it to the
    // tail call's or resolve it, so that calls queue where it is.
    if (!vat.pipeline_linked(at)) {
        vat.pipeline_link(at);
        return vat.deliver(index);
    }
    const p = &vat.promises[pl.promise];
    // Pipelines resolve as their promise completes.
    assert(p.state != .done and p.pipeline == none);
    switch (p.route) {
        .question => |q| {
            if (!vat.stream_send(at, index)) return;
            e.received_call = true;
            p.route.question.pipelined = true;
            const target: WireTarget = .{ .promised = .{
                .question = pl.promise,
                .ops = pl.ops,
            } };
            return vat.send_call(q.session, index, target);
        },
        .none, .local => {
            // A call that would wait for its own result, such as a
            // tail call to a pipeline on the call it ends, never
            // runs: it fails, as a peer's call on its own answer
            // does.
            if (vat.waits_on_itself(index, pl.promise)) {
                const failure: Failure = .init(.failed, "call waits for its own result");
                return vat.fail_call(index, failure);
            }
            return vat.list_push(&p.queued, index);
        },
    }
}

/// Whether call `index`, routed to a pipeline on promise `pipe`, would
/// wait for its own result: `pipe` is its promise, or that of a call that
/// waits for it.
fn waits_on_itself(vat: *Vat, index: u32, pipe: u32) bool {
    assert(index < vat.slots.len);
    const own = vat.slots[index].promise.index;
    if (pipe == own) return true;
    // The walk comes back to `own` only through a call in its list, or a
    // node that forwards to a pipeline on it, which is on its `pipelines`
    // once anything can forward to it (see `pipeline_client`). A new call
    // has neither, and skipping the walk keeps a chain of D calls O(D).
    const p = &vat.promises[own];
    if (p.queued.is_empty() and p.pipelines == none) return false;
    return vat.call_waits_in(pipe, &p.queued, none, own);
}

/// A free probe, if there is one now. Any task.
fn probe_take(vat: *Vat) ?u32 {
    var buffer: [1]u32 = undefined;
    const n = vat.probe_free.getUncancelable(vat.io, &buffer, 0) catch unreachable;
    return if (n == 1) buffer[0] else null;
}

/// Routes probe `index`, a list index past the slots, as a call: it ends at
/// a local server or anything not local, and waits behind embargoes and
/// promises that will resolve.
fn deliver_probe(vat: *Vat, index: u32) void {
    const probe = &vat.probes[index - vat.slots.len];
    const at = vat.walk(probe.target.index);
    const list = if (probe.then == .reflect) vat.calls_wait_at(at) else vat.waits_at(at);
    if (list) |l| return vat.list_push(l, index);
    vat.finish_probe(index, at);
}

/// Where an unwrap reaching node `at`, the end of a walk, waits for it to
/// resolve to a server, or null when it has: where calls wait, and on a
/// promise the peer hosts, which resolves with a `Resolve`.
fn waits_at(vat: *Vat, at: u32) ?*List {
    const e = &vat.clients[at];
    if (e.embargo != null) return &e.queued;
    return switch (e.kind) {
        .free, .forward => unreachable,
        // See `deliver`.
        .promise => if (vat.stopping) null else &e.queued,
        .import => |imp| if (imp.promise) &e.queued else null,
        .pipeline => |pl| &vat.promises[pl.promise].queued,
        .local => if (e.stream.busy) &e.queued else null,
        .broken => null,
    };
}

/// Where calls reaching node `at`, the end of a walk, wait in this vat, or
/// null when they go on at once: a reflected disembargo waits there, behind
/// them.
fn calls_wait_at(vat: *Vat, at: u32) ?*List {
    const e = &vat.clients[at];
    if (e.embargo != null) return &e.queued;
    return switch (e.kind) {
        .free, .forward => unreachable,
        .promise => &e.queued,
        .pipeline => |pl| switch (vat.promises[pl.promise].route) {
            .none, .local => &vat.promises[pl.promise].queued,
            .question => null,
        },
        .local => if (e.stream.busy) &e.queued else null,
        .import, .broken => null,
    };
}

/// Frees probe `index` once it reached node `at`, or with nothing when
/// `at` is null: it was canceled, or its session ended.
fn finish_probe(vat: *Vat, index: u32, at: ?u32) void {
    const i: u32 = @intCast(index - vat.slots.len);
    const probe = &vat.probes[i];
    assert(probe.next == none and probe.queue == null);
    const then = probe.then;
    const target = probe.target;
    probe.* = .{ .generation = probe.generation +% 1 };
    vat.probe_free.putOneUncancelable(vat.io, i) catch unreachable;
    switch (then) {
        .free => unreachable,
        .wake => |waiter| {
            _ = vat.probes_local.fetchSub(1, .release);
            const e = if (at) |node| &vat.clients[node] else null;
            waiter.server = if (e != null and e.?.kind == .local) e.?.kind.local else null;
            waiter.event.set(vat.io);
        },
        .reflect => |r| {
            const s = &vat.sessions[r.session];
            if (r.prev == none) {
                s.reflecting = r.next;
            } else {
                vat.probes[r.prev].then.reflect.next = r.next;
            }
            if (r.next != none) vat.probes[r.next].then.reflect.prev = r.prev;
            s.reflections -= 1;
            vat.reflections -= 1;
            if (at) |node| if (!vat.reflect(r.session, node, r.id)) {
                vat.abort_later(r.session, .init(.failed, reflect_violation));
            };
        },
    }
    vat.client_unref(target);
}

/// Takes probe `i` out of the list it waits in, and frees it with nothing.
fn drop_probe(vat: *Vat, i: u32) void {
    const index: u32 = @intCast(vat.slots.len + i);
    vat.list_remove(index);
    vat.finish_probe(index, null);
}

/// Finishes probe `h` with nothing if it has not finished: its `probe`
/// command came first, so it waits in a list.
fn cancel_probe(vat: *Vat, h: Handle) void {
    if (vat.probes[h.index].generation != h.generation) return;
    vat.drop_probe(h.index);
}

/// Fails a call before it ran, and frees its slot.
fn fail_call(vat: *Vat, index: u32, failure: Failure) void {
    const p = vat.slots[index].promise.index;
    vat.promises[p].route = .local;
    vat.complete(p, none, failure);
    vat.promise_unref(p);
    vat.slot_unref(index);
}

/// The vat whose actor runs a server method on this thread, if one does.
threadlocal var method_vat: ?*const Vat = null;

/// The context of the server method this thread runs, if it runs one.
threadlocal var method_ctx: ?*const CallContext = null;

/// How many `promise_free_ready` and `promise_free_now` run on this
/// thread, the actor's, one inside another: they send a `Finish`, settle a
/// question or free entries, and complete, take or start nothing.
threadlocal var freeing: u32 = 0;

/// Whether a server method of this vat runs on this thread: it runs on the
/// actor, so it must not wait for what only the actor does.
fn in_method(vat: *const Vat) bool {
    return method_vat == vat;
}

/// Runs call `index` on `server`, the server of node `at`.
fn dispatch(vat: *Vat, server: Server, index: u32, at: u32) void {
    const slot = &vat.slots[index];
    const p_index = slot.promise.index;
    const p = &vat.promises[p_index];
    var ctx: CallContext = .{
        .vat = vat,
        .promise = slot.promise,
        .params_reader = vat.slot_reader(index).*,
        .interface_id = 0,
        .method_id = 0,
    };
    const call = (ctx.params_reader.get_root(wire.Message) catch |err| {
        return vat.fail_call(index, .from_error(err));
    }).get_call() catch |err| return vat.fail_call(index, .from_error(err));
    ctx.call = call;
    ctx.interface_id = call.get_interface_id();
    ctx.method_id = call.get_method_id();
    p.route = .local;
    // The call's slot reference becomes the params reference. It keeps the
    // target too, so the server lives until the call returns, even once
    // the caller dropped the capability, as in C++.
    p.params = index;
    // Methods never nest: what one starts waits for the end of the command.
    assert(freeing == 0);
    assert(method_vat == null and method_ctx == null);
    method_vat = vat;
    method_ctx = &ctx;
    const dispatched = server.vtable.dispatch(server.ptr, &ctx);
    method_vat = null;
    method_ctx = null;
    dispatched catch |err| {
        if (ctx.tail_slot != none) vat.slot_unref(ctx.tail_slot);
        if (ctx.pipeline_slot != none) vat.slot_unref(ctx.pipeline_slot);
        if (ctx.deferred) {
            // The method kept the call and failed anyway. A task that ended
            // it first posted that end, which stands: `end_deferred` posts
            // and clears the tag under the lock.
            vat.deferred_lock.lockUncancelable(vat.io);
            const held = vat.promises[p_index].deferred_held.swap(0, .acq_rel);
            vat.deferred_lock.unlock(vat.io);
            assert(held == 0 or held == held_tag(ctx.promise));
            assert(ctx.results_slot == none);
            if (held == 0) {
                if (ctx.stream) vat.stream_serve(at, p_index);
                return vat.promise_unref(p_index);
            }
            assert(vat.deferred > 0);
            vat.deferred -= 1;
            vat.promise_unref(p_index);
        }
        if (ctx.results_slot != none) vat.slot_unref(ctx.results_slot);
        if (ctx.stream) vat.stream_serve(at, p_index);
        vat.complete(p_index, none, ctx.failure orelse .from_error(err));
        return vat.promise_unref(p_index);
    };
    // Until it ends, later calls to the server wait, as in `capability.c++`.
    if (ctx.stream) vat.stream_serve(at, p_index);
    if (ctx.pipeline_slot != none) {
        // A pipeline is for calls that wait while the call runs on.
        if (ctx.pipeline_set and ctx.deferred) {
            vat.pipeline_start(p_index, ctx.pipeline_slot);
        } else {
            vat.slot_unref(ctx.pipeline_slot);
        }
    }
    if (ctx.tail_slot != none) {
        vat.tail_start(p_index, ctx.tail_slot);
    } else if (!ctx.deferred) {
        vat.complete(p_index, ctx.results_slot, null);
    }
    vat.promise_unref(p_index);
}

/// Promise `index`'s local call set a pipeline in `slot`: its pipelines
/// resolve to the capabilities there, and so will later ones, until its
/// results come.
fn pipeline_start(vat: *Vat, index: u32, slot: u32) void {
    const p = &vat.promises[index];
    // The call may have finished or failed first, from the same task, or
    // ended with a tail call, whose pipeline its pipelines are.
    if (p.state != .pending or p.pipeline != none or p.tail != none) return vat.slot_unref(slot);
    assert(p.route == .local);
    vat.slot_publish(slot);
    p.pipeline = slot;
    vat.resolve_pipelines(index);
    vat.redeliver(&p.queued);
}

/// The local call of promise `index` ended with the call built in `slot`,
/// whose result it takes. Calls pipelined on it go to that call's pipeline,
/// and it gets the results first: on the same peer, it goes with
/// `sendResultsTo.yourself` (see `redirect_answer`). The call goes out once
/// the actor finishes what it is doing, so tail calls between local servers
/// loop instead of nesting.
fn tail_start(vat: *Vat, index: u32, slot: u32) void {
    const p = &vat.promises[index];
    assert(p.state == .pending and p.route == .local);
    assert(p.tail == none and p.result == none);
    // The method is done reading them, and later pipelines are the tail
    // call's.
    if (p.params != none) {
        vat.slot_unref(p.params);
        p.params = none;
    }
    if (p.pipeline != none) {
        vat.slot_unref(p.pipeline);
        p.pipeline = none;
    }
    const t = vat.promise_new() orelse {
        vat.slot_unref(slot);
        return vat.complete(index, none, .init(.overloaded, "no promise for a tail call"));
    };
    // One reference for the link, one for the call until it is routed.
    vat.promise_ref(t);
    p.tail = t;
    vat.promises[t].tail_of = index;
    vat.slots[slot].promise = vat.promise_handle(t);
    assert(vat.slots[slot].next == none);
    if (vat.tails.tail == none) vat.tails.head = slot else vat.slots[vat.tails.tail].next = slot;
    vat.tails.tail = slot;
    while (p.pipelines != none) {
        const pipeline = p.pipelines;
        vat.pipeline_unlink(pipeline);
        vat.pipeline_link(pipeline);
    }
    vat.redeliver(&p.queued);
    // The caller already canceled it: so is the tail call.
    if (p.answer) |a| if (a.finished) vat.complete(index, none, .init(.failed, "canceled"));
}

fn run_tails(vat: *Vat) void {
    while (vat.tails.head != none) {
        const slot = vat.tails.head;
        vat.tails.head = vat.slots[slot].next;
        if (vat.tails.head == none) vat.tails.tail = none;
        vat.slots[slot].next = none;
        vat.deliver(slot);
    }
}

/// Whether promise `from` waits, through tail links, for promise `to`.
fn tail_reaches(vat: *Vat, from: u32, to: u32) bool {
    var at = from;
    for (0..vat.promises.len) |_| {
        if (at == to) return true;
        at = vat.promises[at].tail;
        if (at == none) return false;
    }
    unreachable;
}

/// The last of the tail calls promise `index` ends with: the call whose
/// pipeline is its pipeline.
fn tail_end(vat: *Vat, index: u32) u32 {
    var at = index;
    for (0..vat.promises.len) |_| {
        const p = &vat.promises[at];
        if (p.tail == none or p.route != .local) return at;
        at = p.tail;
    }
    unreachable;
}

/// Sends a call to a peer once a question is free, in the order calls came.
fn send_call(vat: *Vat, session: u16, index: u32, target: WireTarget) void {
    const s = &vat.sessions[session];
    if (s.state != .open) return vat.fail_call(index, .init(.disconnected, "connection closed"));
    const slot = &vat.slots[index];
    slot.wire_target = target;
    if (!s.waiting.is_empty() or s.questions == vat.options.calls_max) {
        // A call on a question's results holds no reference to it, which
        // would keep its turn: its `Finish` waits behind the call instead.
        return vat.waiting_push(s, index);
    }
    vat.send_call_now(session, index);
}

/// Sends the calls that waited for questions, while questions are free,
/// and the records queued behind them.
fn send_calls_waiting(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    while (s.state == .open) {
        const next = s.waiting.head;
        if (next == none) return;
        const asks = next < vat.slots.len or
            s.records[next - vat.slots.len] == .bootstrap;
        if (asks and s.questions == vat.options.calls_max) return;
        const node = vat.waiting_pop(s);
        if (node < vat.slots.len) {
            vat.send_call_now(session, node);
            continue;
        }
        // Admitted when it was queued, so it has room now too.
        switch (vat.waiting_record_pop(s, node)) {
            .bootstrap => |p_index| {
                vat.question_start(session, p_index);
                _ = vat.outbox_put(s, .{ .record = .{ .bootstrap = p_index } });
                vat.promise_routed(p_index);
                vat.promise_unref(p_index);
            },
            else => |record| _ = vat.outbox_put(s, .{ .record = record }),
        }
    }
}

fn send_call_now(vat: *Vat, session: u16, call_index: u32) void {
    const index = if (vat.slots[call_index].state == .frame)
        vat.reencode_call(call_index) orelse return
    else
        call_index;
    const slot = &vat.slots[index];
    const p_index = slot.promise.index;
    const redirect = vat.redirects(session, p_index);
    const caps = slot.caps.count > 0;
    vat.write_call(session, index, p_index, redirect) catch |err| {
        if (index != call_index) vat.slot_unref(call_index);
        return vat.fail_call(index, .from_error(err));
    };
    vat.question_start(session, p_index);
    vat.send_slot(session, index, false);
    if (redirect) vat.redirect_answer(session, p_index);
    const target = slot.target;
    slot.target = .{};
    vat.promise_routed(p_index);
    // Only now that the call and those pipelined on it are out: dropping
    // its target, the frame it came in, and its capabilities can free
    // another question, whose `Finish` must follow this call; the calls
    // that settle lets go wait for `send_due`.
    vat.client_unref(target);
    if (index != call_index) vat.slot_unref(call_index);
    for (slot.caps.items()) |c| vat.client_unref(c);
    slot.caps.count = 0;
    // The question keeps params that exported capabilities, which its
    // `Return` may release.
    if (caps) vat.promises[p_index].params = index else vat.slot_unref(index);
    vat.promise_unref(p_index);
}

/// The peer answered question `index`: drops the params it kept, and with
/// `release`, the export references their cap table added, as `rpc.c++`
/// releases `paramExports` on `Return.releaseParamCaps`.
fn question_params_done(vat: *Vat, session: u16, index: u32, release: bool) Violation!void {
    const p = &vat.promises[index];
    if (p.params == none) return;
    const slot = p.params;
    p.params = none;
    defer vat.slot_unref(slot);
    if (!release) return;
    const root = vat.slots[slot].builder.get_root(wire.Message) catch unreachable;
    const payload = (root.get_call() catch unreachable).get_params() catch unreachable;
    const caps = payload.get_cap_table() catch unreachable;
    for (0..caps.len()) |i| {
        const d = caps.get(@intCast(i));
        const id = switch (d.which()) {
            .sender_hosted => d.get_sender_hosted(),
            .sender_promise => d.get_sender_promise(),
            else => continue,
        };
        if (vat.export_refs(session, id) == 0) {
            return vat.violate("releaseParamCaps for a capability already released");
        }
        vat.export_unref(session, id, 1);
    }
}

/// Whether question `index`, about to go to the peer on `session`, is a
/// tail call that peer is waiting on the answer to, which it can take the
/// results from instead of having them sent back, as `rpc.c++` does.
fn redirects(vat: *Vat, session: u16, index: u32) bool {
    const up = vat.promises[index].tail_of;
    if (up == none) return false;
    const p = &vat.promises[up];
    if (p.state != .pending) return false;
    const a = p.answer orelse return false;
    return a.session == session and !a.sent_elsewhere and !a.finished;
}

/// Tail call `index` went to the peer waiting on the answer it ends, with
/// `sendResultsTo.yourself`: that answer returns `takeFromOtherQuestion`
/// naming it. Calls pipelined on the answer go on to the tail call's.
fn redirect_answer(vat: *Vat, session: u16, index: u32) void {
    const t = &vat.promises[index];
    t.route.question.redirected = true;
    const up = t.tail_of;
    const a = &vat.promises[up].answer.?;
    a.redirected = true;
    vat.queue_record(session, .{ .@"return" = .{
        .id = a.id,
        .result = .{ .take_from_other = index },
    } });
    // Nobody here gets the results: the answer is done but for its
    // `Finish`, and its pipeline is the tail call's.
    vat.complete(up, none, .init(.failed, "results sent elsewhere"));
}

/// Fills in a built call's question, target, and cap table.
fn write_call(vat: *Vat, session: u16, index: u32, question: u32, yourself: bool) Error!void {
    const slot = &vat.slots[index];
    const call = try (try slot.builder.get_root(wire.Message)).get_call();
    call.set_question_id(question);
    if (yourself) call.get_send_results_to().set_yourself();
    const target = try call.init_target();
    try write_target(target, slot.wire_target);
    try vat.write_cap_table(session, try call.get_params(), index);
}

fn write_target(b: wire.MessageTarget.Builder, target: WireTarget) layout.Error!void {
    switch (target) {
        .imported => |id| b.set_imported_cap(id),
        .promised => |pa| try write_promised(try b.init_promised_answer(), pa.question, pa.ops),
    }
}

/// Copies a call read from one peer into a new message for another. The
/// caller releases the old one.
fn reencode_call(vat: *Vat, index: u32) ?u32 {
    const fresh = vat.slot_try_take() orelse {
        vat.fail_call(index, .init(.overloaded, "no message slot to forward a call"));
        return null;
    };
    vat.slot_build(fresh);
    vat.copy_call(index, fresh) catch |err| {
        vat.slot_unref(fresh);
        vat.fail_call(index, .from_error(err));
        return null;
    };
    const old = &vat.slots[index];
    const new = &vat.slots[fresh];
    new.target = old.target;
    new.promise = old.promise;
    new.wire_target = old.wire_target;
    old.target = .{};
    return fresh;
}

fn copy_call(vat: *Vat, from: u32, to: u32) Error!void {
    var reader = vat.slot_reader(from).*;
    const src = try (try reader.get_root(wire.Message)).get_call();
    const dst = try (try vat.slots[to].builder.init_root(wire.Message)).init_call();
    dst.set_interface_id(src.get_interface_id());
    dst.set_method_id(src.get_method_id());
    const params = (try dst.init_params()).get_content();
    vat.slots[to].content_word = params.word;
    try params.copy_from((try src.get_params()).get_content());
}

/// The call or bootstrap behind promise `index` finished, and so did each
/// pending promise whose tail it is, with the same result: in a loop, as a
/// chain of tail calls can be long.
fn complete(vat: *Vat, index: u32, result: u32, failure: ?Failure) void {
    var at = index;
    var at_result = result;
    var at_failure = failure;
    for (0..vat.promises.len) |_| {
        // Linked, `up` holds `at`. Completing `at` can drop every other
        // reference to `up`, and a new promise could take its index: it is
        // held until its turn is over. One already done takes nothing, and
        // may be on its way out: its tail can fail while it is freed.
        const tail_of = vat.promises[at].tail_of;
        const up_pending = tail_of != none and vat.promises[tail_of].state == .pending;
        const up = if (up_pending) tail_of else none;
        if (up != none) vat.promise_ref(up);
        vat.complete_one(at, at_result, at_failure);
        const goes_on = up != none and vat.promises[up].state == .pending;
        if (goes_on) {
            const p = &vat.promises[at];
            assert(p.state == .done);
            if (p.failed) {
                at_result = none;
                at_failure = p.failure;
            } else {
                at_result = p.result;
                at_failure = null;
                if (at_result != none) vat.slots[at_result].refs += 1;
            }
        }
        // The reference the round before took, when `at` was its `up`.
        if (at != index) vat.promise_unref(at);
        if (up == none) return;
        if (!goes_on) return vat.promise_unref(up);
        at = up;
    }
    unreachable;
}

fn complete_one(vat: *Vat, index: u32, result: u32, failure: ?Failure) void {
    assert(freeing == 0);
    const p = &vat.promises[index];
    assert(p.state == .pending);
    // Tasks check the state: see `check_promise`.
    @atomicStore(@TypeOf(p.state), &p.state, .done, .monotonic);
    if (failure) |f| {
        p.failed = true;
        p.failure = f;
        if (result != none) vat.slot_unref(result);
    } else {
        p.result = result;
        if (result != none) vat.slot_publish(result);
    }
    if (p.params != none) {
        vat.slot_unref(p.params);
        p.params = none;
    }
    if (p.pipeline != none) {
        vat.slot_unref(p.pipeline);
        p.pipeline = none;
    }
    // Resolving the pipelines drops their references to the promise, and
    // what follows finds them resolved.
    vat.promise_ref(index);
    defer vat.promise_unref(index);
    vat.resolve_pipelines(index);
    if (p.answer) |a| {
        const s = &vat.sessions[a.session];
        s.answers_pending -= 1;
        // A call held back for an answer in flight may go now.
        if (!s.parked.is_empty()) vat.unparks.add(a.session);
        vat.send_return(index);
        vat.writes_changed(s);
    }
    vat.wake_later(index);
    vat.redeliver(&p.queued);
    if (p.answer) |a| if (a.finished) vat.answer_end(index);
    if (p.stream.role != .none) vat.stream_ended(index);
}

/// The peer finished an answer and has its `Return`: frees the id.
fn answer_end(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    assert(p.state == .done);
    vat.answer_remove(index);
    vat.promise_unref(index);
}

/// Completes `to` with the result of `from`, which is done.
fn take_result(vat: *Vat, to: u32, from: u32) void {
    const p = &vat.promises[from];
    assert(p.state == .done);
    if (p.failed) return vat.complete(to, none, p.failure);
    if (p.result != none) vat.slots[p.result].refs += 1;
    vat.complete(to, p.result, null);
}

// ---------------------------------------------------------------------------
// Answers and questions

/// Sends the `Return` for a promise a peer is waiting on.
fn send_return(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    const a = p.answer.?;
    if (vat.sessions[a.session].state != .open) return;
    if (a.redirected) return;
    // Results or not, as `rpc.c++` does: the caller that takes them gets
    // them here.
    if (a.sent_elsewhere) {
        return vat.queue_record(a.session, .{ .@"return" = .{
            .id = a.id,
            .result = .sent_elsewhere,
        } });
    }
    if (a.finished) {
        return vat.queue_record(a.session, .{ .@"return" = .{ .id = a.id, .result = .canceled } });
    }
    if (p.failed) {
        return vat.return_failure(a.session, a.id, p.failure);
    }
    if (p.result == none) {
        // Empty results hold no caps: as below.
        p.answer.?.finished = true;
        return vat.queue_record(a.session, .{ .@"return" = .{
            .id = a.id,
            .result = .empty,
            .no_finish_needed = true,
        } });
    }
    if (vat.slots[p.result].state == .frame or vat.slots[p.result].writing) {
        if (!vat.reencode_result(index)) {
            const failure: Failure = .init(.overloaded, "no message slot for the results");
            return vat.return_failure(a.session, a.id, failure);
        }
    }
    const result = p.result;
    // As in `rpc.c++`: results without caps need no `Finish`, since there
    // is nothing for it to release, so the answer ends with its `Return`
    // and a call frame fewer goes each way. Calls pipelined on it later
    // reach a broken capability, as they would reach a null one.
    const no_caps = vat.slots[result].caps.count == 0;
    vat.write_return(a.session, result, a.id, no_caps) catch |err| {
        return vat.return_failure(a.session, a.id, .from_error(err));
    };
    p.returned = true;
    if (no_caps) p.answer.?.finished = true;
    vat.send_slot(a.session, result, true);
}

fn return_failure(vat: *Vat, session: u16, id: u32, failure: Failure) void {
    const f = vat.record_failure(session, failure);
    vat.queue_record(session, .{ .@"return" = .{ .id = id, .result = .{ .failure = f } } });
}

fn write_return(vat: *Vat, session: u16, index: u32, id: u32, no_finish_needed: bool) Error!void {
    // Every result slot is built from empty, its root first and then the
    // `Return`: see `return_content`, `copy_results` and `write_bootstrap`.
    const ret: wire.Return.Builder = .{ ._b = .{
        .msg = &vat.slots[index].builder,
        .seg = 0,
        .data_word = 1 + wire.Message.data_words + wire.Message.ptr_count,
        .data_words = wire.Return.data_words,
        .ptr_count = wire.Return.ptr_count,
    } };
    if (std.debug.runtime_safety) {
        const root = vat.slots[index].builder.get_root(wire.Message) catch unreachable;
        assert(std.meta.eql((root.get_return() catch unreachable)._b, ret._b));
    }
    ret.set_answer_id(id);
    ret.set_release_param_caps(false);
    ret.set_no_finish_needed(no_finish_needed);
    // The results stay for pipelined calls, so the slot keeps its caps.
    if (vat.slots[index].caps.count == 0) return;
    try vat.write_cap_table(session, try ret.get_results(), index);
}

/// Replaces a promise's result with a copy that can be sent: results read
/// from one peer go to another in a message built here.
fn reencode_result(vat: *Vat, index: u32) bool {
    const p = &vat.promises[index];
    const fresh = vat.slot_try_take() orelse return false;
    vat.slot_build(fresh);
    vat.copy_results(p.result, fresh) catch {
        vat.slot_unref(fresh);
        return false;
    };
    vat.slot_publish(fresh);
    vat.slot_unref(p.result);
    p.result = fresh;
    return true;
}

fn copy_results(vat: *Vat, from: u32, to: u32) Error!void {
    var reader = vat.slots[from].reader;
    const src = try (try reader.get_root(wire.Message)).get_return();
    const dst = try (try vat.slots[to].builder.init_root(wire.Message)).init_return();
    const results = (try dst.init_results()).get_content();
    vat.slots[to].content_word = results.word;
    try results.copy_from((try src.get_results()).get_content());
}

fn failure_of(e: wire.Exception.Reader) Failure {
    const reason = e.get_reason() catch "(unreadable reason)";
    return .init(e.get_type(), reason);
}

/// Sends promise `index` to the peer on `session` as a question.
fn question_start(vat: *Vat, session: u16, index: u32) void {
    const s = &vat.sessions[session];
    assert(s.questions < vat.options.calls_max);
    s.questions += 1;
    vat.promises[index].route = .{ .question = .{ .session = session, .next = s.questions_head } };
    if (s.questions_head != none) vat.promises[s.questions_head].route.question.prev = index;
    s.questions_head = index;
}

/// Takes question `index` out of its session's list.
fn question_unlink(vat: *Vat, index: u32) void {
    const q = &vat.promises[index].route.question;
    const s = &vat.sessions[q.session];
    if (q.prev == none) {
        s.questions_head = q.next;
    } else {
        vat.promises[q.prev].route.question.next = q.next;
    }
    if (q.next != none) vat.promises[q.next].route.question.prev = q.prev;
    q.prev = none;
    q.next = none;
}

/// Tells the peer this vat is done with question `index`, unless it said
/// not to: before the `Return`, its caps are unwanted and the peer releases
/// them; after it, this vat imported them and releases each one itself.
fn send_finish(vat: *Vat, index: u32) void {
    const q = &vat.promises[index].route.question;
    if (q.finished) return;
    q.finished = true;
    const finish: Record = .{ .finish = .{ .question = index, .release = !q.returned } };
    if (q.returned and vat.waiting_names(q.session, .promised, index)) {
        // Behind the calls and disembargoes still waiting that name this
        // question: its pipelines resolved, so they no longer hold it.
        vat.queue_record_ordered(q.session, finish);
    } else {
        // Before the `Return`, a waiting call that names this question
        // holds its pipeline, so it holds the question too and none waits.
        // The peer may answer only after this `Finish`, and only that
        // `Return` frees a question for the calls waiting. A returned one
        // that nothing waiting names need not wait behind other calls.
        vat.queue_record(q.session, finish);
    }
    if (q.returned) vat.question_settled(index);
}

/// The peer is done with question `index`: the next call can take its turn.
fn question_settled(vat: *Vat, index: u32) void {
    const q = vat.promises[index].route.question;
    assert(q.settled());
    const s = &vat.sessions[q.session];
    assert(s.questions > 0);
    s.questions -= 1;
    // Not now: this runs where a promise is freed or completed, and sending
    // can fail calls, which completes other promises. With none waiting, a
    // call that comes finds the question free.
    if (s.waiting.is_empty()) return;
    s.waiting_due = true;
    vat.due.add(q.session);
}

/// A valid `Return` (or an echoed call) arrived for question `index`. Frees
/// the entry when its references are gone, since `Finish` went out then.
fn question_returned(vat: *Vat, index: u32, no_finish_needed: bool) void {
    const p = &vat.promises[index];
    const q = &p.route.question;
    assert(!q.returned);
    q.returned = true;
    if (no_finish_needed) q.finished = true;
    if (q.settled()) vat.question_settled(index);
    if (p.refs.load(.acquire) == 0) vat.promise_free_now(index);
}

/// The question `id` that a peer's `Return` names, if this vat asked it
/// there and has no `Return` for it yet.
fn question_waiting(vat: *Vat, session: u16, id: u32) ?u32 {
    if (id >= vat.promises.len) return null;
    const p = &vat.promises[id];
    if (p.state == .free or p.route != .question) return null;
    const q = p.route.question;
    if (q.session != session or q.returned) return null;
    return id;
}

/// Whether the caller still waits for question `index`'s result. A peer's
/// `Return` for one nobody waits for changes nothing but the question.
fn question_wanted(vat: *Vat, index: u32) bool {
    const p = &vat.promises[index];
    return p.refs.load(.acquire) > 0 and p.state == .pending;
}

fn start_bootstrap(vat: *Vat, session: u16, p_index: u32) void {
    const s = &vat.sessions[session];
    if (s.state != .open) {
        return vat.fail_bootstrap(p_index, .init(.disconnected, "connection closed"));
    }
    if (s.waiting.is_empty() and s.questions < vat.options.calls_max) {
        return vat.send_bootstrap(session, p_index);
    }
    // It waits for a question in turn, as a call does, holding its promise.
    if (!vat.record_admitted(session)) {
        return vat.fail_bootstrap(p_index, .init(.overloaded, "too many unwritten messages"));
    }
    vat.promise_ref(p_index);
    vat.waiting_record_push(s, .{ .bootstrap = p_index });
}

fn send_bootstrap(vat: *Vat, session: u16, p_index: u32) void {
    vat.question_start(session, p_index);
    vat.queue_record(session, .{ .bootstrap = p_index });
    vat.promise_routed(p_index);
}

fn fail_bootstrap(vat: *Vat, p_index: u32, failure: Failure) void {
    vat.promises[p_index].route = .local;
    vat.complete(p_index, none, failure);
}

// ---------------------------------------------------------------------------
// Receiving

/// A peer broke the protocol. The session aborts with this reason.
const Violation = error{Violation};

/// Handles one frame a driver read into a slot. Actor only.
pub fn receive(vat: *Vat, session: u16, index: u32) void {
    const s = &vat.sessions[session];
    s.gate.take(vat.io, vat.read_window(s));
    const slot = &vat.slots[index];
    assert(slot.state == .free);
    slot.state = .frame;
    _ = vat.slots_used.fetchAdd(1, .monotonic);
    slot.refs = 1;
    slot.next = none;
    slot.caps.count = 0;
    slot.target = .{};
    slot.promise = .{};
    slot.reader_ready = true;
    vat.frames_received += 1;
    s.usage.messages_in += 1;
    s.usage.bytes_in += (vat.frame_bytes(slot.bytes) catch unreachable).?;
    defer vat.slot_unref(index);
    if (s.state != .open) return;
    // Behind a parked call, frames wait their turn, and while the peer's
    // replies wait to be written.
    if (!s.parked.is_empty() or vat.writes_held(s)) return vat.park(session, index);
    vat.receive_frame(session, index);
}

/// Handles the frame in slot `index`, which holds a reference.
inline fn receive_frame(vat: *Vat, session: u16, index: u32) void {
    const slot = &vat.slots[index];
    const frame = framing.parse_frame(slot.bytes, slot.segments, vat.options.reader) catch {
        return vat.abort_session(session, .init(.failed, "malformed message frame"));
    };
    slot.reader = frame.reader;
    slot.reader.cap_table = &slot.caps;
    vat.violation = "";
    vat.handle(session, index) catch |err| {
        const reason = if (err == error.Violation) vat.violation else @errorName(err);
        vat.abort_session(session, .init(.failed, reason));
    };
}

fn violate(vat: *Vat, reason: []const u8) Violation {
    vat.violation = reason;
    return error.Violation;
}

fn handle(vat: *Vat, session: u16, index: u32) (Error || Violation)!void {
    var reader = vat.slots[index].reader;
    const m = try reader.get_root(wire.Message);
    switch (m.which()) {
        .call => try vat.handle_call(session, index, try m.get_call()),
        .@"return" => try vat.handle_return(session, index, try m.get_return()),
        .finish => try vat.handle_finish(session, try m.get_finish()),
        .resolve => try vat.handle_resolve(session, try m.get_resolve()),
        .release => try vat.handle_release(session, try m.get_release()),
        .disembargo => try vat.handle_disembargo(session, try m.get_disembargo()),
        .bootstrap => try vat.handle_bootstrap(session, index, try m.get_bootstrap()),
        .abort => {
            const f = failure_of(try m.get_abort());
            vat.counted.count_abort(.remote, f.kind);
            vat.session_event(.{
                .session = session,
                .event = .abort,
                .side = .remote,
                .reason = f,
            });
            vat.teardown(session, .init(.disconnected, f.reason()));
        },
        .unimplemented => try vat.handle_unimplemented(session, try m.get_unimplemented()),
        else => vat.send_unimplemented(session, index, m),
    }
}

/// Sends message `index` back as `unimplemented`, as the protocol asks for
/// any message a vat does not handle. With no slot free, the message parks
/// until one frees, and the frames after it wait behind it.
fn send_unimplemented(vat: *Vat, session: u16, index: u32, m: wire.Message.Reader) void {
    const s = &vat.sessions[session];
    const fresh = vat.slot_try_take() orelse {
        assert(s.parked.is_empty());
        assert(!s.parked_for_slot);
        s.parked_for_slot = true;
        if (builtin.is_test) _ = test_slot_parks.fetchAdd(1, .monotonic);
        vat.slot_parked.add(session);
        return vat.park(session, index);
    };
    vat.slot_build_to(fresh, slot_size(vat.options));
    const ok = blk: {
        const root = vat.slots[fresh].builder.init_root(wire.Message) catch break :blk false;
        root.set_unimplemented(m) catch break :blk false;
        break :blk true;
    };
    if (ok) vat.send_slot(session, fresh, false);
    vat.slot_unref(fresh);
    if (!ok) vat.abort_session(session, .init(.failed, "cannot echo an unimplemented message"));
}

/// Starts an answer: a promise a peer waits on under question `id`. Null
/// when it has no room: the call is refused.
fn answer_start(vat: *Vat, session: u16, id: u32, elsewhere: bool) (Error || Violation)!?u32 {
    const s = &vat.sessions[session];
    const key = answer_key(session, id);
    // Past its own, a session takes one of the shared pool.
    const shared = s.answers_count >= vat.options.calls_max;
    if (s.answers_count >= answers_per_session_max(vat.options) or
        (shared and vat.answers_shared >= answers_shared_max(vat.options)))
    {
        try vat.refuse_for_room(session, id, elsewhere, .too_many_answers);
        return null;
    }
    // Within its bounds, the table has room for the session's answer.
    const entry = vat.answers.getOrPutAssumeCapacityContext(key, vat.answer_ids());
    if (entry.found_existing) return vat.violate("question id already in use");
    const p = vat.promise_new() orelse {
        const removed = vat.answers.swapRemoveContext(key, vat.answer_ids());
        assert(removed);
        vat.reject_overloaded(session, id, elsewhere, .too_many_answers);
        return null;
    };
    entry.value_ptr.* = p;
    if (shared) vat.answers_shared += 1;
    vat.refusal_forget(session, id);
    vat.promises[p].answer = .{
        .session = session,
        .id = id,
        .sent_elsewhere = elsewhere,
        .next = s.answers_head,
    };
    if (s.answers_head != none) vat.promises[s.answers_head].answer.?.prev = p;
    s.answers_head = p;
    s.answers_count += 1;
    s.answers_pending += 1;
    assert(s.answers_pending <= vat.options.calls_max);
    vat.writes_changed(s);
    return p;
}

/// Answers `s` keeps from the shared pool.
fn answers_beyond_own(vat: *const Vat, s: *const Session) u32 {
    return s.answers_count -| vat.options.calls_max;
}

/// Answer `index` leaves its session's table, and frees its id.
fn answer_remove(vat: *Vat, index: u32) void {
    const p = &vat.promises[index];
    const a = p.answer.?;
    const s = &vat.sessions[a.session];
    if (vat.answers_beyond_own(s) > 0) vat.answers_shared -= 1;
    const removed = vat.answers.swapRemoveContext(answer_key(a.session, a.id), vat.answer_ids());
    assert(removed);
    if (a.prev == none) s.answers_head = a.next else vat.promises[a.prev].answer.?.next = a.next;
    if (a.next != none) vat.promises[a.next].answer.?.prev = a.prev;
    s.answers_count -= 1;
    p.answer = null;
}

/// The vat's answer of question `id` on `session`, if it has one.
fn answer_get(vat: *const Vat, session: u16, id: u32) ?u32 {
    return vat.answers.getContext(answer_key(session, id), vat.answer_ids());
}

fn answer_ids(vat: *const Vat) AnswerContext {
    return .{ .seed = vat.ids.seed };
}

/// Refused calls a session remembers.
const refused_max = 8;

/// A call answered `overloaded`, and why.
const Refused = struct {
    id: u32 = 0,
    reason: ?Refusal = null,
    /// A tail call (`sendResultsTo.yourself`), which a `Return` may name.
    elsewhere: bool = false,
    /// A `Return` took its results, once. Calls pipelined on it still fail
    /// as it did, as `rpc.c++` keeps the answer until its `Finish`.
    taken: bool = false,
};

const Refusal = enum {
    no_slot_for_call,
    no_slot_for_results,
    too_many_answers,

    fn failure(r: Refusal) Failure {
        return .init(.overloaded, switch (r) {
            .no_slot_for_call => "no slot for the call",
            .no_slot_for_results => "no slot for the results",
            .too_many_answers => "too many answers kept",
        });
    }
};

/// Answers call `id` `overloaded` and keeps no answer for it, only its id
/// among the session's last `refused_max` refusals. A call the peer
/// pipelined on it fails as it did, as `rpc.c++` fails one pipelined on a
/// call that failed. A tail call (`elsewhere`) is answered
/// `resultsSentElsewhere`, as `rpc.c++` answers one that failed, and the
/// question that takes its results fails: an exception would end the
/// connection.
fn reject_overloaded(vat: *Vat, session: u16, id: u32, elsewhere: bool, why: Refusal) void {
    // A refused call needs no `Finish`, so the peer may reuse its id at
    // once, as `rpc.c++` does: only the id's latest call counts.
    vat.refusal_forget(session, id);
    const s = &vat.sessions[session];
    if (s.refused[s.refused_next].reason == null) s.refused_count += 1;
    s.refused[s.refused_next] = .{ .id = id, .reason = why, .elsewhere = elsewhere };
    s.refused_next = (s.refused_next + 1) % refused_max;
    vat.queue_record(session, .{ .@"return" = .{
        .id = id,
        .result = if (elsewhere) .sent_elsewhere else .{
            .failure = vat.record_failure(session, why.failure()),
        },
        .no_finish_needed = true,
        .release_param_caps = true,
    } });
}

/// The refusal of the peer's call `id`, if the session remembers one.
fn refusal(vat: *Vat, session: u16, id: u32) ?*Refused {
    if (vat.sessions[session].refused_count == 0) return null;
    for (&vat.sessions[session].refused) |*r| {
        if (r.reason != null and r.id == id) return r;
    }
    return null;
}

/// Forgets the refusal of the peer's call `id`, whose id is in use again
/// or was finished.
inline fn refusal_forget(vat: *Vat, session: u16, id: u32) void {
    const s = &vat.sessions[session];
    if (s.refused_count == 0) return;
    for (&s.refused) |*r| {
        if (r.reason != null and r.id == id) {
            r.* = .{};
            s.refused_count -= 1;
        }
    }
    assert(s.refused_count <= refused_max);
}

/// Refuses call `id` for want of room (`why`), unless its id is in use,
/// which breaks the protocol, as in `rpc.c++`.
fn refuse_for_room(vat: *Vat, session: u16, id: u32, elsewhere: bool, why: Refusal) Violation!void {
    if (vat.answers.containsContext(answer_key(session, id), vat.answer_ids())) {
        return vat.violate("question id already in use");
    }
    vat.reject_overloaded(session, id, elsewhere, why);
}

fn handle_call(
    vat: *Vat,
    session: u16,
    index: u32,
    call: wire.Call.Reader,
) (Error || Violation)!void {
    const id = call.get_question_id();
    const results_to = call.get_send_results_to();
    const elsewhere = switch (results_to.which()) {
        .caller => false,
        .yourself => true,
        else => return vat.violate("third-party calls are not supported"),
    };
    const target = try call.get_target();
    // Read before the answer starts, so that a bad pointer leaks nothing.
    const params = try call.get_params();
    if (vat.answers_full(session)) return vat.park(session, index);
    if (vat.slots[index].reserve_of == session and !vat.reserve_move(session, index)) {
        return vat.refuse_for_room(session, id, elsewhere, .no_slot_for_call);
    }
    // A call holds its slot until it returns, and its results need another:
    // with no slot left free, deferred calls could hold them all and no
    // result could be built.
    if (!vat.slot_any()) {
        return vat.refuse_for_room(session, id, elsewhere, .no_slot_for_results);
    }
    const p = (try vat.answer_start(session, id, elsewhere)) orelse return;
    const slot = &vat.slots[index];
    // The answer holds one reference and the call another, until routed.
    vat.promise_ref(p);
    slot.promise = vat.promise_handle(p);
    slot.refs += 1;
    vat.read_cap_table(session, params, index) catch |err| {
        // As in `rpc.c++`, a malformed cap table breaks the protocol: only
        // a full table of this vat fails just the call.
        const e = switch (err) {
            error.Overloaded, error.OutOfMemory, error.Violation => err,
            else => vat.violate(@errorName(err)),
        };
        return vat.reject_call(session, index, e);
    };
    // As in `rpc.c++`, which reads the target before it records the
    // answer: a call that targets its own answer finds none, and fails.
    slot.target = vat.read_target(session, target, p) catch |err| {
        return vat.reject_call(session, index, err);
    };
    vat.deliver(index);
}

/// Fails a call that could not be delivered. A protocol violation aborts the
/// session first, so the peer gets `Abort` and no `Return`, as in C++.
fn reject_call(vat: *Vat, session: u16, index: u32, err: (Error || Violation)) Violation!void {
    if (err == error.Violation) vat.abort_session(session, .init(.failed, vat.violation));
    vat.fail_call(index, .from_error(err));
}

fn handle_return(
    vat: *Vat,
    session: u16,
    index: u32,
    ret: wire.Return.Reader,
) (Error || Violation)!void {
    const q = vat.question_waiting(session, ret.get_answer_id()) orelse
        return vat.violate("return for a question not in flight");
    const wanted = vat.question_wanted(q);
    // Releasing the params, or freeing the question once it returned, can
    // drop this one's last references while it is in use here.
    const held = vat.promises[q].refs.load(.acquire) > 0;
    if (held) vat.promise_ref(q);
    defer if (held) vat.promise_unref(q);
    const no_finish_needed = ret.get_no_finish_needed();
    const redirected = vat.promises[q].route.question.redirected;
    // The question stays waiting until the return proves valid, so that an
    // abort on a bad one fails its promise.
    switch (ret.which()) {
        .results, .exception => if (redirected) {
            return vat.violate("tail call return must set resultsSentElsewhere");
        },
        .results_sent_elsewhere => if (!redirected) {
            return vat.violate("resultsSentElsewhere for a call that was not a tail call");
        },
        // As in `rpc.c++`, only a question already finished may be canceled.
        .canceled => if (wanted) {
            return vat.violate("return falsely claims the call was canceled");
        },
        else => {},
    }
    try vat.question_params_done(session, q, ret.get_release_param_caps());
    switch (ret.which()) {
        .results => {
            const results = try ret.get_results();
            if (wanted) try vat.read_cap_table(session, results, index);
            vat.question_returned(q, no_finish_needed);
            if (!wanted) return;
            vat.slots[index].refs += 1;
            vat.complete(q, index, null);
        },
        .exception => {
            const failure = failure_of(try ret.get_exception());
            vat.question_returned(q, no_finish_needed);
            if (wanted) vat.complete(q, none, failure);
        },
        .canceled => vat.question_returned(q, no_finish_needed),
        .results_sent_elsewhere => {
            // As in `rpc.c++`, the question stays open: calls pipelined on
            // it go on to the peer, which has the results.
            vat.question_returned(q, no_finish_needed);
        },
        .take_from_other_question => {
            const other_id = ret.get_take_from_other_question();
            try vat.return_take_from_other(session, q, wanted, no_finish_needed, other_id);
        },
        else => return vat.violate("unsupported return"),
    }
}

/// A `Return` of question `q` taking the results of the peer's question
/// `other_id`: as in `rpc.c++`, that call must have sent its results here
/// (`sendResultsTo.yourself`), and only one question takes them. It may
/// still be running.
fn return_take_from_other(
    vat: *Vat,
    session: u16,
    q: u32,
    wanted: bool,
    no_finish_needed: bool,
    other_id: u32,
) Violation!void {
    const other = vat.answer_get(session, other_id) orelse {
        // A tail call refused for room: its question fails as it did.
        const r = vat.refusal(session, other_id) orelse
            return vat.violate("takeFromOtherQuestion names no answer");
        if (!r.elsewhere or r.taken) {
            return vat.violate("takeFromOtherQuestion names a call not redirected here");
        }
        r.taken = true;
        vat.question_returned(q, no_finish_needed);
        if (wanted) vat.complete(q, none, r.reason.?.failure());
        return;
    };
    const o = &vat.promises[other];
    const a = &o.answer.?;
    if (!a.sent_elsewhere or a.taken) {
        return vat.violate("takeFromOtherQuestion names a call not redirected here");
    }
    a.taken = true;
    vat.question_returned(q, no_finish_needed);
    if (!wanted) return;
    if (o.state == .done) return vat.take_result(q, other);
    // A tail call of that answer the peer redirected back to it.
    if (vat.tail_reaches(other, q)) {
        return vat.violate("takeFromOtherQuestion names a call that waits for it");
    }
    assert(o.tail_of == none);
    vat.promise_ref(other);
    vat.promises[q].tail = other;
    o.tail_of = q;
}

fn handle_finish(vat: *Vat, session: u16, finish: wire.Finish.Reader) Violation!void {
    // As in `rpc.c++`, a `Finish` for an answer that ended with a
    // `Return` marked `noFinishNeeded` is ignored, so any unknown one is.
    const index = vat.answer_get(session, finish.get_question_id()) orelse
        return vat.refusal_forget(session, finish.get_question_id());
    const p = &vat.promises[index];
    // `rpc.c++` runs a second one for a call still running, to no effect.
    if (p.answer.?.finished) return;
    if (p.state == .pending) {
        // As in `rpc.c++`, the caller still gets a `Return`, `canceled`,
        // and its question id stays taken until then.
        @atomicStore(bool, &p.canceled, true, .monotonic);
        p.answer.?.finished = true;
        // A call forwarded to a peer that nobody else waits on is canceled
        // there now, as in `rpc.c++`. Its `Return` then changes nothing
        // but the question. So is a tail call, once nothing holds it.
        if (p.route == .question and p.refs.load(.acquire) == 1) {
            vat.send_finish(index);
            vat.complete(index, none, .init(.failed, "canceled"));
        } else if (p.tail != none) {
            vat.complete(index, none, .init(.failed, "canceled"));
        }
        return;
    }
    if (finish.get_release_result_caps() and p.returned) {
        try vat.release_result_exports(session, p.result);
    }
    vat.answer_end(index);
}

/// The peer will not import the caps of a `Return` it got: drops the export
/// reference each of them added, as `rpc.c++` does for `releaseResultCaps`.
fn release_result_exports(vat: *Vat, session: u16, index: u32) Violation!void {
    // The builder, not a reader: a reader made before the cap table was
    // written would not see its segment.
    const caps = blk: {
        const root = vat.slots[index].builder.get_root(wire.Message) catch return;
        const ret = root.get_return() catch return;
        break :blk (ret.get_results() catch return).get_cap_table() catch return;
    };
    for (0..caps.len()) |i| {
        const d = caps.get(@intCast(i));
        const id = switch (d.which()) {
            .sender_hosted => d.get_sender_hosted(),
            .sender_promise => d.get_sender_promise(),
            else => continue,
        };
        if (vat.export_refs(session, id) == 0) {
            return vat.violate("finish released caps the peer had already released");
        }
        vat.export_unref(session, id, 1);
    }
}

fn handle_release(vat: *Vat, session: u16, release: wire.Release.Reader) Violation!void {
    const id = release.get_id();
    const count = release.get_reference_count();
    // A zero count releases nothing, even of an id never exported.
    if (count == 0) return;
    if (vat.export_refs(session, id) < count) {
        return vat.violate("release of more references than were exported");
    }
    vat.export_unref(session, id, count);
}

/// References the peer holds to export `id`, which it chose: zero for an
/// id this vat never gave it.
fn export_refs(vat: *Vat, session: u16, id: u32) u32 {
    const x = vat.sessions[session].exports.get(id) orelse return 0;
    return x.refs;
}

fn export_unref(vat: *Vat, session: u16, id: u32, count: u32) void {
    const exports = &vat.sessions[session].exports;
    const x = exports.getPtr(id).?;
    assert(x.refs >= count);
    x.refs -= count;
    if (x.refs > 0) return;
    vat.exporters_unlink(session, id);
    const removed = exports.swapRemove(id);
    assert(removed);
    vat.clients[id].exported -= 1;
    vat.client_unref_index(id);
}

fn export_of(vat: *Vat, session: u16, index: u32) *Export {
    return vat.sessions[session].exports.getPtr(index).?;
}

/// `session` exports node `index` no more.
fn exporters_unlink(vat: *Vat, session: u16, index: u32) void {
    const x = vat.export_of(session, index);
    const e = &vat.clients[index];
    if (x.prev == no_owner) e.exporters = x.next else vat.export_of(x.prev, index).next = x.next;
    if (x.next != no_owner) vat.export_of(x.next, index).prev = x.prev;
}

fn handle_bootstrap(
    vat: *Vat,
    session: u16,
    frame: u32,
    b: wire.Bootstrap.Reader,
) (Error || Violation)!void {
    if (vat.answers_full(session)) return vat.park(session, frame);
    const id = b.get_question_id();
    const p = (try vat.answer_start(session, id, false)) orelse return;
    vat.promises[p].route = .local;
    // One client for the vat's life, as in C++, so every peer's bootstrap
    // shares one export.
    if (vat.bootstrap_client == none) {
        const server = vat.options.bootstrap orelse
            return vat.complete(p, none, .init(.failed, "this vat has no bootstrap capability"));
        vat.bootstrap_client = vat.client_new(.{ .local = server }) orelse
            return vat.complete(p, none, .init(.overloaded, "no client for bootstrap"));
    }
    const index = vat.slot_try_take() orelse
        return vat.complete(p, none, .init(.overloaded, "no slot for bootstrap"));
    // As in `handle_call`: a kept answer must leave a slot free for the
    // results of deferred calls.
    if (!vat.slot_any()) {
        vat.slot_give(vat.io, index);
        return vat.complete(p, none, .init(.overloaded, "no slot for the results"));
    }
    vat.slot_build(index);
    vat.write_bootstrap(index) catch |err| {
        vat.slot_unref(index);
        return vat.complete(p, none, .from_error(err));
    };
    vat.complete(p, index, null);
}

fn write_bootstrap(vat: *Vat, index: u32) Error!void {
    const c = vat.bootstrap_client;
    const ret = try (try vat.slots[index].builder.init_root(wire.Message)).init_return();
    const results = try ret.init_results();
    try results.get_content().set_capability(vat.client_handle(c));
}

fn handle_unimplemented(vat: *Vat, session: u16, m: wire.Message.Reader) (Error || Violation)!void {
    // A question the peer does not understand fails. `rpc.c++` instead
    // aborts on any echo but `Resolve`, as this vat does on the rest.
    const id = switch (m.which()) {
        .call => (try m.get_call()).get_question_id(),
        .bootstrap => (try m.get_bootstrap()).get_question_id(),
        .resolve => return vat.unimplemented_resolve(session, try m.get_resolve()),
        else => return vat.violate("peer did not implement a required message type"),
    };
    const q = vat.question_waiting(session, id) orelse return;
    const wanted = vat.question_wanted(q);
    // As in `handle_return`.
    const held = vat.promises[q].refs.load(.acquire) > 0;
    if (held) vat.promise_ref(q);
    defer if (held) vat.promise_unref(q);
    // The peer never took the call's capabilities, so it releases none.
    try vat.question_params_done(session, q, true);
    vat.question_returned(q, true);
    const failure: Failure = .init(.unimplemented, "the peer does not implement this message");
    if (wanted) vat.complete(q, none, failure);
}

/// The peer never took the export a `Resolve` it echoed carried: releases
/// it, as `rpc.c++` does.
fn unimplemented_resolve(
    vat: *Vat,
    session: u16,
    r: wire.Resolve.Reader,
) (Error || Violation)!void {
    if (r.which() != .cap) return;
    const d = try r.get_cap();
    const id = switch (d.which()) {
        .sender_hosted => d.get_sender_hosted(),
        .sender_promise => d.get_sender_promise(),
        else => return,
    };
    if (vat.export_refs(session, id) == 0) return vat.violate("echoed Resolve of no export");
    vat.export_unref(session, id, 1);
}

// ---------------------------------------------------------------------------
// Capabilities on the wire

/// Reads a payload's cap table into the slot's, taking a reference for each.
fn read_cap_table(
    vat: *Vat,
    session: u16,
    payload: wire.Payload.Reader,
    index: u32,
) (Error || Violation)!void {
    const list = try payload.get_cap_table();
    const table = &vat.slots[index].caps;
    assert(table.count == 0);
    if (list.len() > table.clients.len) return vat.violate("too many capabilities in a message");
    const own = vat.slots[index].promise.index;
    for (0..list.len()) |i| {
        const c = vat.read_descriptor(session, list.get(@intCast(i)), own) catch |err| {
            // `rpc.c++` imports every descriptor and releases each: the
            // peer's exports past the one that failed come back, as those a
            // full import table refuses do.
            if (err != error.Violation) for (i + 1..list.len()) |j| {
                const d = list.get(@intCast(j));
                const id = switch (d.which()) {
                    .sender_hosted => d.get_sender_hosted(),
                    .sender_promise => d.get_sender_promise(),
                    .third_party_hosted => tp: {
                        const t = d.get_third_party_hosted() catch continue;
                        break :tp t.get_vine_id();
                    },
                    else => continue,
                };
                vat.queue_record(session, .{ .release = .{ .id = id, .count = 1 } });
            };
            return err;
        };
        _ = table.add(c) catch unreachable;
    }
}

/// `own` is the promise of the call whose params hold `d`, if any.
fn read_descriptor(
    vat: *Vat,
    session: u16,
    d: wire.CapDescriptor.Reader,
    own: u32,
) (Error || Violation)!Client {
    // Handlers run on open sessions, and nothing aborts one midway.
    assert(vat.sessions[session].state == .open);
    return switch (d.which()) {
        .none => .{},
        .sender_hosted => vat.import_client(session, d.get_sender_hosted(), false),
        .sender_promise => vat.import_client(session, d.get_sender_promise(), true),
        .receiver_hosted => vat.export_client(session, d.get_receiver_hosted()),
        .receiver_answer => vat.answer_client(session, try d.get_receiver_answer(), own),
        // A vat without third-party handoff uses the vine, as `rpc.capnp` says.
        .third_party_hosted => vat.import_client(
            session,
            (try d.get_third_party_hosted()).get_vine_id(),
            false,
        ),
        _ => vat.violate("unknown capability descriptor"),
    };
}

/// `own` is the promise of the call `t` targets for, if any.
fn read_target(
    vat: *Vat,
    session: u16,
    t: wire.MessageTarget.Reader,
    own: u32,
) (Error || Violation)!Client {
    return switch (t.which()) {
        .imported_cap => vat.export_client(session, t.get_imported_cap()),
        .promised_answer => vat.answer_client(session, try t.get_promised_answer(), own),
        _ => vat.violate("unknown message target"),
    };
}

fn export_client(vat: *Vat, session: u16, id: u32) Violation!Client {
    if (vat.export_refs(session, id) == 0) return vat.violate("unknown export id");
    return vat.client_dup_index(id);
}

fn answer_client(
    vat: *Vat,
    session: u16,
    pa: wire.PromisedAnswer.Reader,
    own: u32,
) (Error || Violation)!Client {
    // As in `rpc.c++`: the answer may have ended with a `Return` marked
    // `noFinishNeeded`, which had no caps to pipeline on. A call's params
    // are read there before its answer is recorded, so one naming its own
    // answer finds none.
    const found = vat.answer_get(session, pa.get_question_id());
    const answer = if (found != null and found.? != own) found.? else {
        // As `rpc.c++` fails one on a call that failed, until its `Finish`.
        const refused = if (found == null) vat.refusal(session, pa.get_question_id()) else null;
        const failure: Failure = if (refused) |r| r.reason.?.failure() else .init(
            .failed,
            "pipeline on a call that returned no capabilities or was finished",
        );
        const c = vat.client_new_for(session, .{ .broken = failure }) orelse
            return error.Overloaded;
        return vat.client_handle(c);
    };
    // `rpc.c++` follows a transform of any length into the results; this
    // vat keeps `pipeline_ops_max` ops, and a longer one gets a capability
    // as broken as one past the results would be.
    const ops = try vat.read_ops(pa) orelse {
        const c = vat.client_new_for(session, .{ .broken = .init(
            .failed,
            "pipeline path too long",
        ) }) orelse return error.Overloaded;
        return vat.client_handle(c);
    };
    const p = vat.tail_end(answer);
    vat.promise_ref(p);
    const c = vat.client_new_for(session, .{ .pipeline = .{ .promise = p, .ops = ops } }) orelse {
        vat.promise_unref(p);
        return error.Overloaded;
    };
    vat.pipeline_link(c);
    vat.embargo_forwarded(session, c, p, ops);
    return vat.client_handle(c);
}

/// A transform's ops, or null past `pipeline_ops_max` of them. An unknown op
/// breaks the protocol, as in `rpc.c++`, wherever it is.
fn read_ops(vat: *Vat, pa: wire.PromisedAnswer.Reader) (Error || Violation)!?Ops {
    var ops: Ops = .{};
    var too_long = false;
    const transform = try pa.get_transform();
    for (0..transform.len()) |i| {
        const op = transform.get(@intCast(i));
        switch (op.which()) {
            .noop => {},
            .get_pointer_field => {
                if (ops.count == pipeline_ops_max) {
                    too_long = true;
                } else {
                    ops.push(op.get_get_pointer_field());
                }
            },
            _ => return vat.violate("unknown pipeline op"),
        }
    }
    return if (too_long) null else ops;
}

/// A client for a capability the peer hosts, sharing one import per id.
fn import_client(vat: *Vat, session: u16, id: u32, promise: bool) (Error || Violation)!Client {
    const s = &vat.sessions[session];
    assert(s.state == .open);
    if (s.imports.getContext(id, vat.ids)) |c| {
        const imp = &vat.clients[c].kind.import;
        imp.remote_refs = std.math.add(u32, imp.remote_refs, 1) catch
            return vat.violate("import reference count overflow");
        // Its client may have lost its last reference, but the actor has not
        // freed it, so it serves again.
        return vat.client_revive(c);
    }
    const room = s.imports.count() < vat.options.caps_max;
    const c = (if (room) vat.client_new_for(session, .{ .import = .{
        .session = session,
        .id = id,
        .remote_refs = 1,
        .promise = promise,
    } }) else null) orelse {
        vat.queue_record(session, .{ .release = .{ .id = id, .count = 1 } });
        return .{};
    };
    s.imports.putAssumeCapacityContext(id, c, vat.ids);
    return vat.client_handle(c);
}

/// The import's node is gone or resolved: returns its references to the
/// peer.
fn import_drop(vat: *Vat, imp: Import) void {
    assert(imp.remote_refs > 0);
    // A teardown drops answers before it breaks imports, which can free an
    // import's node: `queue_record` sends nothing on the closed session.
    // Behind calls still waiting for a question that name the import: a
    // Release no call waits on goes at once, as in C++.
    const release: Record = .{ .release = .{ .id = imp.id, .count = imp.remote_refs } };
    if (vat.waiting_names(imp.session, .imported, imp.id)) {
        vat.queue_record_ordered(imp.session, release);
    } else {
        vat.queue_record(imp.session, release);
    }
    const removed = vat.sessions[imp.session].imports.swapRemoveContext(imp.id, vat.ids);
    assert(removed);
}

/// Writes the slot's cap table into `payload`. The slot keeps its
/// references.
fn write_cap_table(
    vat: *Vat,
    session: u16,
    payload: wire.Payload.Builder,
    index: u32,
) Error!void {
    const caps = vat.slots[index].caps.items();
    // As `rpc.c++`'s `writeDescriptors`: an empty list still costs a tag word.
    if (caps.len == 0) return;
    const list = try payload.init_cap_table(@intCast(caps.len));
    for (caps, 0..) |c, i| {
        // The message will not go out on an error: take back the exports
        // it added.
        const d = vat.descriptor(session, c) catch |err| {
            vat.unexport_descriptors(session, list, @intCast(i));
            return err;
        };
        d.write(list.get(@intCast(i))) catch |err| {
            if (d.export_id()) |id| vat.export_unref(session, id, 1);
            vat.unexport_descriptors(session, list, @intCast(i));
            return err;
        };
    }
}

/// Drops the export reference each of the first `count` descriptors added.
fn unexport_descriptors(vat: *Vat, session: u16, list: anytype, count: u32) void {
    for (0..count) |i| {
        const d = list.get(@intCast(i));
        const id = switch (d.which()) {
            .sender_hosted => d.get_sender_hosted(),
            .sender_promise => d.get_sender_promise(),
            else => continue,
        };
        vat.export_unref(session, id, 1);
    }
}

/// The node calls to `index` go to: the end of its forwards, or the first
/// embargo on the way, which keeps a resolved promise a promise until it
/// lifts. Forwards never form a cycle: `link` refuses one.
fn walk(vat: *Vat, index: u32) u32 {
    return vat.follow(index, none, false);
}

/// Whether node `from` is `to` or forwards to it, through embargoes too:
/// one forwards its calls once it lifts.
fn leads_to(vat: *Vat, from: u32, to: u32) bool {
    return vat.follow(from, to, true) == to;
}

/// The one walk over forwards: from `index` to the end, or to `stop`, or,
/// unless `past_embargoes`, to the first embargo.
fn follow(vat: *Vat, index: u32, stop: u32, past_embargoes: bool) u32 {
    var at = index;
    for (0..vat.clients.len) |_| {
        const e = &vat.clients[at];
        if (at == stop or (!past_embargoes and e.embargo != null)) return at;
        switch (e.kind) {
            .forward => |next| at = next,
            .free => unreachable,
            else => return at,
        }
    }
    unreachable;
}

/// Resolves node `index` to `target`, whose reference it takes, unless
/// `target` leads back to it, or to the result of a call that waits for
/// it: the node then breaks instead. Returns whether it linked.
///
/// No wait forms a cycle. A wait is a forward, a call on a list, or a
/// call's result to the calls on its pipeline. Every wait that exists
/// leads to a server, a peer, or a promise not yet resolved, so a cycle
/// needs a new wait that leads back to its own start. This is the one
/// place a forward is made, and it refuses one that would. `deliver`
/// refuses a call whose wait would lead back to it, through calls,
/// embargoes and forwards, and a promise resolves through `link` too.
fn link(vat: *Vat, index: u32, target: u32) bool {
    if (vat.leads_to(target, index) or vat.waits_for(target, index)) {
        vat.client_unref_index(target);
        vat.clients[index].kind = .{ .broken = .init(.failed, "capability resolves to itself") };
        return false;
    }
    vat.clients[index].kind = .{ .forward = target };
    vat.stream_adopt(index, target);
    return true;
}

/// Whether node `from` leads to a pipeline on a call that waits, unsent,
/// for node `index`: in its list, or behind calls and embargoes whose
/// forwards reach it. Linking `index` to `from` would leave that call
/// waiting on its own result.
fn waits_for(vat: *Vat, from: u32, index: u32) bool {
    const p = vat.pipeline_promise(from) orelse return false;
    return vat.call_waits_in(p, &vat.clients[index].queued, index, none);
}

/// Tests only: the messages `send_unimplemented` parked for a slot.
pub var test_slot_parks: if (builtin.is_test) std.atomic.Value(u64) else void =
    if (builtin.is_test) .init(0) else {};

/// Tests only: the steps `call_waits_in` walked, on the actor.
pub var test_walk_steps: if (builtin.is_test) std.atomic.Value(u64) else void =
    if (builtin.is_test) .init(0) else {};

/// Whether the unsent call of promise `start` waits in `list`: in it, or
/// behind calls and embargoes that do, or at a node that forwards to node
/// `node`, which is about to forward too, or for promise `own`, whose call
/// is being delivered.
fn call_waits_in(vat: *Vat, start: u32, list: *const List, node: u32, own: u32) bool {
    var p = start;
    for (0..vat.promises.len + vat.clients.len) |_| {
        if (builtin.is_test) _ = test_walk_steps.fetchAdd(1, .monotonic);
        if (p == own) return true;
        const queue = vat.promises[p].queue orelse return false;
        if (queue == list) return true;
        // Redelivered soon, it waits for nothing yet: see `redeliver_list`.
        if (queue == &vat.ready) return false;
        // The call waits on another promise's pipeline, or on a node: an
        // embargo, or a promise that nothing here resolves.
        const offset = @intFromPtr(queue) -% @intFromPtr(vat.promises.ptr);
        if (offset < vat.promises.len * @sizeOf(PromiseEntry)) {
            p = @intCast(offset / @sizeOf(PromiseEntry));
            assert(&vat.promises[p].queued == queue);
        } else {
            const entry: *ClientEntry = @alignCast(@fieldParentPtr("queued", queue));
            const offset_node = @intFromPtr(entry) - @intFromPtr(vat.clients.ptr);
            const at: u32 = @intCast(offset_node / @sizeOf(ClientEntry));
            if (node != none and vat.leads_to(at, node)) return true;
            p = vat.pipeline_promise(at) orelse return false;
        }
    }
    unreachable;
}

/// The promise of the pipeline node `index` leads to, if it leads to one.
fn pipeline_promise(vat: *Vat, index: u32) ?u32 {
    const e = &vat.clients[vat.follow(index, none, true)];
    return if (e.kind == .pipeline) e.kind.pipeline.promise else null;
}

/// How a message to `session` names `c`, exporting it if the peer does not
/// host it.
fn descriptor(vat: *Vat, session: u16, c: Client) Error!Descriptor {
    if (c.is_null()) return .none;
    const at = vat.walk(c.index);
    const e = &vat.clients[at];
    // As `rpc.c++`'s `writeDescriptor` marks a promise: calls the receiver
    // makes on it must not be overtaken once it resolves.
    e.received_call = true;
    if (e.embargo != null) return vat.export_descriptor(session, at, true);
    switch (e.kind) {
        .import => |imp| {
            if (imp.session != session) return vat.export_descriptor(session, at, imp.promise);
            return .{ .receiver_hosted = imp.id };
        },
        .pipeline => |pl| {
            switch (vat.promises[pl.promise].route) {
                .question => |q| if (q.session == session) {
                    return .{ .receiver_answer = .{ .question = pl.promise, .ops = pl.ops } };
                },
                else => {},
            }
            return vat.export_descriptor(session, at, true);
        },
        .local, .broken => return vat.export_descriptor(session, at, false),
        .promise => return vat.export_descriptor(session, at, true),
        .free, .forward => unreachable,
    }
}

fn write_promised(b: wire.PromisedAnswer.Builder, question: u32, ops: Ops) layout.Error!void {
    b.set_question_id(question);
    const transform = try b.init_transform(ops.count);
    for (ops.slice(), 0..) |field, i| transform.get(@intCast(i)).set_get_pointer_field(field);
}

fn export_descriptor(vat: *Vat, session: u16, index: u32, promise: bool) Error!Descriptor {
    const id = try vat.export_cap(session, index, promise);
    return if (promise) .{ .sender_promise = id } else .{ .sender_hosted = id };
}

/// Exports node `index` to the peer under its index: later exports add a
/// reference to the same id, as the peer expects.
fn export_cap(vat: *Vat, session: u16, index: u32, promise: bool) Error!u32 {
    const s = &vat.sessions[session];
    if (s.state != .open) return error.Disconnected;
    const x = s.exports.getPtr(index) orelse blk: {
        if (s.exports.count() == vat.options.caps_max) return error.Overloaded;
        _ = vat.client_dup_index(index);
        const e = &vat.clients[index];
        s.exports.putAssumeCapacityNoClobber(index, .{ .promise = promise, .next = e.exporters });
        if (e.exporters != no_owner) vat.export_of(e.exporters, index).prev = session;
        e.exporters = session;
        e.exported += 1;
        break :blk s.exports.getPtr(index).?;
    };
    // Only a peer that never releases what it is sent gets here, after
    // billions of messages: end its session rather than wrap the count.
    x.refs = std.math.add(u32, x.refs, 1) catch {
        vat.abort_later(session, .init(.failed, "export reference count overflow"));
        return error.Overloaded;
    };
    return index;
}

// ---------------------------------------------------------------------------
// Promise resolution and embargoes

/// The client a promise's results hold at `ops`, with a new reference: or
/// its pipeline's, until the results come.
fn follow_ops(vat: *Vat, p_index: u32, ops: Ops) Error!Client {
    const p = &vat.promises[p_index];
    assert(!p.failed);
    const from = if (p.state == .done) p.result else p.pipeline;
    assert(p.state == .done or from != none);
    if (from == none) return .{};
    var reader = vat.slots[from].reader;
    const ret = try (try reader.get_root(wire.Message)).get_return();
    var ptr = (try ret.get_results()).get_content();
    for (ops.slice()) |field| {
        const s = try ptr.get_struct(null);
        if (field >= s.ptr_count) return .{};
        ptr = s.get_pointer(field);
    }
    const c = try ptr.get_capability();
    return c.dup();
}

/// Turns a pipeline client whose promise is done, or has a pipeline, into
/// what it resolved to.
/// When calls already went to the peer through it and the resolution is not
/// on that peer, new calls wait behind an embargo until the peer has
/// delivered the earlier ones.
fn resolve_pipeline(vat: *Vat, index: u32) void {
    const e = &vat.clients[index];
    const pl = e.kind.pipeline;
    vat.pipeline_unlink(index);
    const p = &vat.promises[pl.promise];
    assert(p.state == .done or p.pipeline != none);
    // The promise's reference goes at the end, or with the embargo.
    defer if (e.embargo == null) vat.promise_unref(pl.promise);
    defer if (e.embargo == null) vat.export_resolved(index);
    if (p.failed) {
        e.kind = .{ .broken = p.failure };
        return;
    }
    const c = vat.follow_ops(pl.promise, pl.ops) catch |err| {
        e.kind = .{ .broken = .from_error(err) };
        return;
    };
    if (c.is_null()) {
        e.kind = .{ .broken = .init(.failed, "pipelined capability is null") };
        return;
    }
    // A peer can answer with a capability that leads back to this pipeline.
    if (!vat.link(index, c.index)) return;
    if (e.received_call) switch (p.route) {
        .question => |q| if (vat.reaches_session(c.index, q.session)) {
            vat.pass_received_call(index);
        } else if (q.embargo != none and q.embargo_ops.eql(pl.ops)) {
            // One `Disembargo` along a path follows every call made on it:
            // later nodes on the path wait behind the first one's embargo,
            // as in `embargo_forwarded`, instead of each taking one.
            vat.follow_embargo(index, q.embargo);
        } else {
            const target: WireTarget = .{ .promised = .{ .question = pl.promise, .ops = pl.ops } };
            // The embargo keeps the promise, and so its question, open.
            if (vat.start_embargo(q.session, index, pl.promise, target) and q.embargo == none) {
                const question = &p.route.question;
                question.embargo = index;
                question.embargo_ops = pl.ops;
            }
        },
        .none, .local => {},
    };
}

/// Whether calls to client `index` travel over `session`, the same path as
/// calls made before it resolved.
fn reaches_session(vat: *Vat, index: u32, session: u16) bool {
    const at = vat.walk(index);
    return switch (vat.clients[at].kind) {
        .import => |imp| imp.session == session,
        .pipeline => |pl| switch (vat.promises[pl.promise].route) {
            .question => |q| q.session == session,
            else => false,
        },
        else => false,
    };
}

/// Node `index` resolved to a promise on the peer its calls went to, where
/// they wait: when that promise resolves elsewhere, its resolution must
/// wait for them too.
fn pass_received_call(vat: *Vat, index: u32) void {
    vat.clients[vat.walk(index)].received_call = true;
}

/// Moves node `index`, which just linked to a path's capability, behind
/// `embargo`, the path's first node, which forwards to the same one. The
/// link holds as the first did: it walks the same forwards. `embargo` is
/// not `index`, and nothing relinks it while its embargo, which holds a
/// reference to it, lasts.
fn follow_embargo(vat: *Vat, index: u32, embargo: u32) void {
    const to = vat.clients[index].kind.forward;
    assert(embargo != index);
    assert(vat.clients[embargo].embargo != null);
    assert(vat.clients[embargo].kind.forward == to);
    vat.client_unref_index(to);
    assert(vat.link(index, vat.client_dup_index(embargo).index));
}

/// Holds calls to `client` until the peer reflects a disembargo sent along
/// `target`. Returns false when there is no room for one: the session
/// aborts.
fn start_embargo(vat: *Vat, session: u16, client: u32, promise: u32, target: WireTarget) bool {
    const s = &vat.sessions[session];
    if (s.state != .open) return false;
    // One per promise import or pipeline that resolved back: bounded by
    // the nodes the peer may make, as `rpc.c++` bounds them by nothing.
    if (s.embargoes == nodes_per_session(vat.options)) {
        vat.abort_later(session, .init(.overloaded, "too many embargoes"));
        return false;
    }
    s.embargoes += 1;
    // A task may have released the node's last reference, which the actor
    // has not drained yet.
    _ = vat.client_revive(client);
    assert(vat.clients[client].embargo == null);
    vat.clients[client].embargo = .{ .session = session, .promise = promise };
    vat.embargoed_link(session, client);
    vat.send_disembargo(session, client, target);
    return true;
}

/// Sends the `Disembargo` that lifts node `client`'s embargo once the peer
/// on `session` reflects it.
fn send_disembargo(vat: *Vat, session: u16, client: u32, target: WireTarget) void {
    vat.queue_record_ordered(session, .{ .disembargo = .{
        .target = target,
        .context = .{ .sender_loopback = client },
    } });
}

/// Adds node `client`, embargoed on `session`, to the session's list.
fn embargoed_link(vat: *Vat, session: u16, client: u32) void {
    const s = &vat.sessions[session];
    const emb = &vat.clients[client].embargo.?;
    emb.next = s.embargoed;
    if (s.embargoed != none) vat.clients[s.embargoed].embargo.?.prev = client;
    s.embargoed = client;
}

fn lift_embargo(vat: *Vat, client: u32) void {
    const e = &vat.clients[client];
    const emb = e.embargo.?;
    e.embargo = null;
    const s = &vat.sessions[emb.session];
    if (emb.prev == none) {
        s.embargoed = emb.next;
    } else {
        vat.clients[emb.prev].embargo.?.next = emb.next;
    }
    if (emb.next != none) vat.clients[emb.next].embargo.?.prev = emb.prev;
    if (emb.forwarded) s.embargoes_forwarded -= 1 else s.embargoes -= 1;
    if (emb.promise != none) switch (vat.promises[emb.promise].route) {
        .question => |*q| if (q.embargo == client) {
            q.embargo = none;
        },
        else => {},
    };
    vat.redeliver(&e.queued);
    vat.export_resolved(client);
    if (emb.promise != none) vat.promise_unref(emb.promise);
    vat.client_unref_index(client);
}

fn handle_disembargo(vat: *Vat, session: u16, d: wire.Disembargo.Reader) (Error || Violation)!void {
    const ctx = d.get_context();
    switch (ctx.which()) {
        .sender_loopback => {
            const c = try vat.read_target(session, try d.get_target(), none);
            defer vat.client_unref(c);
            const id = ctx.get_sender_loopback();
            // The reflection must not overtake calls made to the target
            // before: it waits where they wait in this vat, behind an
            // embargo or a promise, as `rpc.c++` waits for the target to
            // resolve. A target on an answer this vat forwarded waits
            // behind the embargo `embargo_forwarded` put it behind.
            const at = vat.walk(c.index);
            const list = vat.calls_wait_at(at) orelse {
                if (!vat.reflect(session, at, id)) return vat.violate(reflect_violation);
                return;
            };
            const s = &vat.sessions[session];
            if (s.reflections == reflections_per_session_max(vat.options) or
                vat.reflections == reflections_max(vat.options))
            {
                return vat.violate("too many disembargoes waiting");
            }
            // The share of probes for reflections is free: see
            // `probes_count`.
            const i = vat.probe_take().?;
            s.reflections += 1;
            vat.reflections += 1;
            const probe = &vat.probes[i];
            probe.target = c.dup();
            probe.then = .{ .reflect = .{ .session = session, .id = id, .next = s.reflecting } };
            if (s.reflecting != none) vat.probes[s.reflecting].then.reflect.prev = i;
            s.reflecting = i;
            vat.list_push(list, @intCast(vat.slots.len + i));
        },
        .receiver_loopback => {
            const id = ctx.get_receiver_loopback();
            const emb = if (id < vat.clients.len) vat.clients[id].embargo else null;
            if (emb == null or emb.?.session != session) {
                return vat.violate("disembargo for an unknown embargo");
            }
            vat.lift_embargo(id);
        },
        else => return vat.violate("unsupported disembargo"),
    }
}

const reflect_violation = "disembargo target does not point back to the sender";

/// Sends `session` the reflection of its disembargo `id` through node
/// `at`, the end of a walk. Returns false when `at` does not lead back to
/// the peer.
fn reflect(vat: *Vat, session: u16, at: u32, id: u32) bool {
    const target = vat.loopback_target(session, at) orelse return false;
    vat.queue_record_ordered(session, .{ .disembargo = .{
        .target = target,
        .context = .{ .receiver_loopback = id },
    } });
    return true;
}

/// Holds calls through node `index`, a new pipeline on promise `p` with
/// `ops` that resolved at once, behind an embargo when the answer was a
/// call this vat forwarded to another peer and pipelined calls on: those
/// calls come back through this vat, and must not be overtaken. As
/// `rpc.c++` keeps one pipeline client per answer, the first such node
/// starts the embargo and later ones on the same path forward to it.
/// These embargoes have their own share of the far session's, `calls_max`;
/// past it, calls through the path go on unordered. Any holder of the path
/// may see that: the peer that asked, a local server, or a third peer it
/// handed the path to. The far peer is never aborted for it.
fn embargo_forwarded(vat: *Vat, session: u16, index: u32, p: u32, ops: Ops) void {
    const promise = &vat.promises[p];
    if (promise.state != .done or promise.failed or promise.route != .question) return;
    const q = &promise.route.question;
    if (q.session == session) return;
    // A broken or null result orders nothing.
    const e = &vat.clients[index];
    if (e.kind != .forward) return;
    if (q.embargo != none and q.embargo_ops.eql(ops)) return vat.follow_embargo(index, q.embargo);
    if (q.embargo == none and !q.pipelined) return;
    if (vat.clients[vat.walk(index)].embargo != null) return;
    // Calls that go back over the far session follow the earlier ones.
    if (vat.reaches_session(index, q.session)) return;
    const s = &vat.sessions[q.session];
    if (s.state != .open or s.embargoes_forwarded == vat.options.calls_max) return;
    s.embargoes_forwarded += 1;
    vat.promise_ref(p);
    _ = vat.client_dup_index(index);
    vat.clients[index].embargo = .{ .session = q.session, .promise = p, .forwarded = true };
    vat.embargoed_link(q.session, index);
    vat.send_disembargo(q.session, index, .{ .promised = .{ .question = p, .ops = ops } });
    if (q.embargo != none) return;
    // The `Disembargo` goes after every call pipelined so far.
    q.pipelined = false;
    q.embargo = index;
    q.embargo_ops = ops;
}

/// Where a capability the peer resolved into one of its own lives on the
/// peer, for reflecting a disembargo there.
fn loopback_target(vat: *Vat, session: u16, index: u32) ?WireTarget {
    const at = vat.walk(index);
    switch (vat.clients[at].kind) {
        .import => |imp| if (imp.session == session) {
            return .{ .imported = imp.id };
        },
        .pipeline => |pl| switch (vat.promises[pl.promise].route) {
            .question => |q| if (q.session == session) {
                return .{ .promised = .{ .question = pl.promise, .ops = pl.ops } };
            },
            else => {},
        },
        else => {},
    }
    return null;
}

/// A promise the peer exported to this vat resolved.
fn handle_resolve(vat: *Vat, session: u16, r: wire.Resolve.Reader) (Error || Violation)!void {
    const s = &vat.sessions[session];
    const id = r.get_promise_id();
    var resolution: Client = .{};
    var failure: ?Failure = null;
    switch (r.which()) {
        .cap => resolution = try vat.read_descriptor(session, try r.get_cap(), none),
        .exception => failure = failure_of(try r.get_exception()),
        _ => return vat.violate("unknown resolution"),
    }
    // A promise this vat already released resolves to nothing it needs.
    const index = s.imports.getContext(id, vat.ids) orelse return vat.client_unref(resolution);
    const imp = vat.clients[index].kind.import;
    // Held while it changes, even if a task just released it.
    const held = vat.client_revive(index);
    defer vat.client_unref(held);
    if (!imp.promise) {
        vat.client_unref(resolution);
        return vat.violate("resolve for an import that is not a promise");
    }
    // A promise cannot resolve to itself, directly or through others: the
    // forward would loop.
    if (!resolution.is_null() and vat.leads_to(resolution.index, index)) {
        vat.client_unref(resolution);
        return vat.violate("promise resolved to itself");
    }
    assert(s.state == .open);
    const e = &vat.clients[index];
    if (failure) |f| {
        e.kind = .{ .broken = f };
    } else if (resolution.is_null()) {
        e.kind = .{ .broken = .init(.failed, "promise resolved to null") };
    } else if (!vat.link(index, resolution.index)) {
        // The link broke the promise: it resolved to the result of a call
        // that waits for it, which the peer cannot see.
    } else if (e.received_call) {
        if (vat.reaches_session(resolution.index, session)) {
            vat.pass_received_call(index);
        } else {
            _ = vat.start_embargo(session, index, none, .{ .imported = id });
        }
    }
    // The entry no longer refers to the import, so return it to the peer.
    vat.import_drop(imp);
    if (e.embargo != null) return;
    // Probes waited here for the resolution: see `deliver_probe`.
    vat.redeliver(&e.queued);
    vat.export_resolved(index);
}

/// Client `index` resolved: exports of it as a promise tell their peers.
fn export_resolved(vat: *Vat, index: u32) void {
    var session = vat.clients[index].exporters;
    while (session != no_owner) {
        const x = vat.export_of(session, index);
        const next = x.next;
        // A session ending keeps its exports until the end of `teardown`.
        const open = vat.sessions[session].state == .open;
        if (open and x.promise and !x.resolved) vat.send_resolve(session, index);
        session = next;
    }
}

fn send_resolve(vat: *Vat, session: u16, id: u32) void {
    const x = vat.sessions[session].exports.getPtr(id).?;
    assert(x.promise and !x.resolved);
    x.resolved = true;
    const index = vat.walk(id);
    const to: @FieldType(@FieldType(Record, "resolve"), "to") = switch (vat.clients[index].kind) {
        .broken => |f| .{ .failure = vat.record_failure(session, f) },
        else => if (vat.descriptor(session, vat.client_handle(index))) |d|
            .{ .cap = d }
        else |err|
            .{ .failure = vat.record_failure(session, .from_error(err)) },
    };
    vat.queue_record(session, .{ .resolve = .{ .id = id, .to = to } });
}

// ---------------------------------------------------------------------------
// Sessions

/// Takes a free session for a new connection, waiting while
/// `sessions_max` are open. Any task. Post `.open` next.
pub fn session_take(vat: *Vat, io: Io) Error!u16 {
    return vat.session_free.getOne(io) catch |err| map_queue_error(err);
}

/// As `session_take`, but fails `Overloaded` while `sessions_max` are open.
pub fn session_try_take(vat: *Vat, io: Io) Error!u16 {
    var buffer: [1]u16 = undefined;
    const n = vat.session_free.getUncancelable(io, &buffer, 0) catch |err| {
        return map_queue_error(err);
    };
    if (n == 1) return buffer[0];
    _ = vat.sessions_refused.fetchAdd(1, .monotonic);
    return error.Overloaded;
}

fn open_session(vat: *Vat, session: u16, context: ?*anyopaque) void {
    const s = &vat.sessions[session];
    assert(s.state == .free);
    s.state = .open;
    s.context = context;
    vat.live += 1;
    vat.live_moved();
    vat.counted.sessions_accepted += 1;
    vat.session_event(.{ .session = session, .event = .open });
    // Attached as the vat shut down: its bootstrap and calls fail now, as
    // nothing would end the session later. `shutdown` closed its outbox,
    // so its driver ends the connection, and may have closed the stream.
    if (vat.stopping) vat.teardown(session, .init(.disconnected, "vat shut down"));
}

/// Sends `Abort`, then fails everything that depended on the session.
fn abort_session(vat: *Vat, session: u16, failure: Failure) void {
    const s = &vat.sessions[session];
    if (s.state != .open) return;
    vat.counted.count_abort(.local, failure.kind);
    vat.session_event(.{ .session = session, .event = .abort, .reason = failure });
    // Admitted always: `records` and `outbox_count` keep room for it.
    _ = vat.outbox_put(s, .{ .record = .{ .abort = vat.record_failure(session, failure) } });
    vat.teardown(session, .init(.disconnected, failure.reason()));
}

/// The session is over: its questions fail, its answers are canceled, its
/// imports break, and its exports are released.
fn teardown(vat: *Vat, session: u16, failure: Failure) void {
    const s = &vat.sessions[session];
    if (s.state != .open) return;
    s.state = .closed;
    s.outbox.close(vat.io);
    vat.touch(s);
    vat.parked_drop(session);
    while (s.questions_head != none) {
        const i = s.questions_head;
        const p = &vat.promises[i];
        const q = p.route.question;
        assert(q.session == session);
        vat.question_unlink(i);
        // A question's promise outlives the session: unroute it, so
        // dropping it later finds no question on a reused session.
        p.route = .none;
        // A returned question still pending is a tail call whose results
        // went elsewhere, and its pipelined calls break now.
        if (!q.returned and p.refs.load(.acquire) == 0) {
            vat.promise_free_now(@intCast(i));
        } else if (p.state == .pending) {
            vat.complete(@intCast(i), none, failure);
        }
    }
    while (!s.waiting.is_empty()) {
        const node = vat.waiting_pop(s);
        if (node < vat.slots.len) {
            vat.fail_call(node, failure);
        } else switch (vat.waiting_record_pop(s, node)) {
            .bootstrap => |p_index| {
                vat.fail_bootstrap(p_index, failure);
                vat.promise_unref(p_index);
            },
            else => {},
        }
    }
    // Each answer leaves the map before it is released: releasing one can
    // end another of this session's answers, which `answer_end` removes.
    while (s.answers_head != none) {
        const index = s.answers_head;
        vat.answer_remove(index);
        const p = &vat.promises[index];
        if (p.state == .pending) @atomicStore(bool, &p.canceled, true, .monotonic);
        vat.promise_unref(index);
    }
    // Their answers are gone, so no completion counts them down.
    s.answers_pending = 0;
    vat.teardown_tables(session, failure);
}

fn teardown_tables(vat: *Vat, session: u16, failure: Failure) void {
    const s = &vat.sessions[session];
    // Its disembargoes wait for nothing now.
    while (s.reflecting != none) vat.drop_probe(s.reflecting);
    assert(s.reflections == 0);
    for (s.imports.values()) |c| vat.clients[c].kind = .{ .broken = failure };
    // Probes waiting for a promise now see it broken, and peers it was
    // passed on to hear so, as `rpc.c++` rejects each import's promise.
    // Each import is broken first, so a node freed here never removes one
    // from the map.
    for (s.imports.values()) |c| {
        vat.redeliver(&vat.clients[c].queued);
        vat.export_resolved(c);
    }
    s.imports.clearRetainingCapacity();
    // Lifting an embargo or dropping an export can free other nodes, but
    // never adds one to this session. Nodes its messages made may outlive
    // it, still charged to peers as a whole.
    while (s.embargoed != none) vat.lift_embargo(s.embargoed);
    while (s.owned != none) {
        const e = &vat.clients[s.owned];
        assert(e.owner == session);
        e.owner = orphan_owner;
        s.owned = e.owned_next;
        e.owned_prev = none;
        e.owned_next = none;
    }
    // A node freed here must find no export of it.
    for (s.exports.values()) |*x| x.refs = 0;
    for (s.exports.keys()) |index| {
        vat.exporters_unlink(session, index);
        vat.clients[index].exported -= 1;
    }
    for (s.exports.keys()) |index| vat.client_unref_index(index);
    s.exports.clearRetainingCapacity();
    assert(s.embargoes == 0);
}

/// The inbox closed at shutdown, so the `.closed` of each std.Io connection
/// still running finds it closed: the sessions they ended close now, for
/// the session hook. Actor only.
pub fn close_ended_sessions(vat: *Vat) void {
    for (vat.sessions, 0..) |*s, i| {
        assert(s.state != .open);
        if (s.state == .closed) vat.session_event(.{ .session = @intCast(i), .event = .close });
    }
}

fn free_session(vat: *Vat, session: u16) void {
    const s = &vat.sessions[session];
    if (s.state == .open) vat.teardown(session, .init(.disconnected, "connection closed"));
    assert(s.state == .closed);
    vat.session_event(.{ .session = session, .event = .close });
    vat.live -= 1;
    vat.live_moved();
    reset_session(s);
    // Closed at shutdown.
    vat.session_free.putOneUncancelable(vat.io, session) catch {};
}
