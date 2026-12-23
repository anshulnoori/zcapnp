//! A port of the C++ calculator sample (`c++/samples/calculator-*.c++` in
//! capnproto), server and client, for live interop with the C++ one.
//!
//!     calculator server [--uring] 127.0.0.1:0   prints "Listening on port N..."
//!     calculator client [--uring] 127.0.0.1:N   prints PASS for each step
//!
//! Server methods run on the vat's actor and must not wait, so a method that
//! needs another call's result defers its return and finishes in a task.

const std = @import("std");
const builtin = @import("builtin");
const assert = std.debug.assert;
const Io = std.Io;
const capnp = @import("capnp");
const rpc = capnp.rpc;

/// Sends `request`, discarding it when the send fails.
fn send_now(request: anytype, io: Io) rpc.Error!rpc.Promise(@TypeOf(request).Method) {
    var r = request;
    errdefer r.deinit(io);
    return r.send(io);
}
const Calculator = @import("calculator").Calculator;
const Expression = Calculator.Expression;
const Value = Calculator.Value;
const Function = Calculator.Function;

/// How deep an expression may nest. The evaluator recurses once per level.
const depth_max = 32;
/// Parameters of one call in an expression.
const params_max = 16;
const values_max = 256;
const functions_max = 64;
const function_body_bytes = 8 * 1024;
const function_caps_max = 16;

const options: rpc.Options = .{
    .sessions_max = 4,
    .calls_max = 8,
    .message_bytes_max = 64 * 1024,
};

const Driver = enum { io, uring };

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 3 or args.len > 4) return usage();
    const uring = args.len == 4 and std.mem.eql(u8, args[2], "--uring");
    const driver: Driver = if (uring) .uring else .io;
    if (args.len == 4 and driver != .uring) return usage();
    const address = try parse_address(args[args.len - 1]);
    if (std.mem.eql(u8, args[1], "server")) return serve(io, address, driver);
    if (std.mem.eql(u8, args[1], "client")) return run_client(io, address, driver);
    return usage();
}

fn usage() error{Usage} {
    std.debug.print("usage: calculator (server|client) [--uring] HOST:PORT\n", .{});
    return error.Usage;
}

fn parse_address(text: []const u8) !Io.net.IpAddress {
    const colon = std.mem.findScalarLast(u8, text, ':') orelse return error.Usage;
    const port = try std.fmt.parseInt(u16, text[colon + 1 ..], 10);
    return Io.net.IpAddress.parse(text[0..colon], port);
}

/// A vat run by either driver.
const Node = struct {
    vat: rpc.Vat = undefined,
    driver: Driver,
    uring: if (builtin.os.tag == .linux) rpc.UringDriver else void = undefined,
    actors: Io.Group = .init,
    connections: Io.Group = .init,

    fn start(node: *Node, io: Io, o: rpc.Options) !void {
        try node.vat.init(std.heap.page_allocator, io, o);
        switch (node.driver) {
            .io => try node.actors.concurrent(io, rpc.IoDriver.run, .{&node.vat}),
            .uring => if (builtin.os.tag == .linux) {
                try node.uring.init(&node.vat, std.heap.page_allocator);
                try node.actors.concurrent(io, run_uring, .{&node.uring});
            } else return error.Unsupported,
        }
    }

    fn run_uring(driver: *rpc.UringDriver) void {
        driver.run() catch |err| std.debug.panic("io_uring driver failed: {t}", .{err});
    }

    /// Ends every connection and the driver, so the process exits with no
    /// task still using the vat.
    fn stop(node: *Node, io: Io) void {
        if (builtin.os.tag == .linux and node.driver == .uring) node.uring.shutdown(io);
        node.connections.cancel(io);
        node.actors.cancel(io);
    }

    fn attach(node: *Node, io: Io, stream: Io.net.Stream) !u16 {
        return switch (node.driver) {
            .io => rpc.IoDriver.attach(&node.vat, io, &node.connections, stream),
            .uring => if (builtin.os.tag == .linux) node.uring.attach(io, stream) else unreachable,
        };
    }
};

// ---------------------------------------------------------------------------
// Server

fn serve(io: Io, address: Io.net.IpAddress, driver: Driver) !void {
    var calculator: CalculatorImpl = .{ .io = io };
    try calculator.init();
    var o = options;
    o.bootstrap = rpc.Server.of(Calculator, &calculator);
    var node: Node = .{ .driver = driver };
    try node.start(io, o);
    calculator.vat = &node.vat;
    var listener = try address.listen(io, .{ .reuse_address = true });
    defer listener.deinit(io);
    var out_buffer: [64]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    try out.interface.print("Listening on port {d}...\n", .{listener.socket.address.getPort()});
    try out.interface.flush();
    // A server: it runs until the process is killed.
    while (true) {
        const stream = try listener.accept(io);
        _ = node.attach(io, stream) catch |err| {
            std.debug.print("refused a connection: {t}\n", .{err});
            stream.close(io);
        };
    }
}

const ValueImpl = struct {
    pool: *CalculatorImpl,
    value: f64 = 0,

    pub fn read(self: *ValueImpl, call: rpc.Call(Value.Methods.read)) rpc.Error!void {
        (try call.results()).set_value(self.value);
    }

    pub fn release(self: *ValueImpl) void {
        const index: u32 = @intCast(self - &self.pool.values[0]);
        self.pool.value_free.putOneUncancelable(self.pool.io, index) catch unreachable;
    }
};

const OperatorImpl = struct {
    op: Calculator.Operator,

    pub fn call(self: *OperatorImpl, c: rpc.Call(Function.Methods.call)) rpc.Error!void {
        const params = try (try c.params()).get_params();
        if (params.len() != 2) return error.Failed;
        const a = params.get(0);
        const b = params.get(1);
        (try c.results()).set_value(switch (self.op) {
            .add => a + b,
            .subtract => a - b,
            .multiply => a * b,
            .divide => a / b,
            _ => return error.Failed,
        });
    }
};

/// A function defined by an expression: `defFunction`. It keeps a copy of
/// the body, with the capabilities it names.
const FunctionImpl = struct {
    pool: *CalculatorImpl,
    param_count: u32 = 0,
    /// The body's one segment. A larger body fails to define.
    bytes: [function_body_bytes]u8 align(8) = undefined,
    /// The builder's state and list of segments.
    list_bytes: [512]u8 align(8) = undefined,
    fba: std.heap.FixedBufferAllocator = undefined,
    builder: capnp.MessageBuilder = undefined,
    caps_buffer: [function_caps_max]rpc.Client = undefined,
    caps: capnp.CapTable = undefined,

    const M = Function.Methods.call;

    fn define(
        self: *FunctionImpl,
        param_count: u32,
        expression: Expression.Reader,
    ) capnp.Error!void {
        self.param_count = param_count;
        self.fba = .init(&self.list_bytes);
        self.builder = try .init_buffer(self.fba.allocator(), &self.bytes);
        self.caps = .{ .clients = &self.caps_buffer };
        self.builder.set_cap_table(&self.caps);
        try self.builder.set_root(Expression, expression);
    }

    /// The stored body, read through a reader of its own.
    fn body_reader(self: *FunctionImpl, segments: [][]const u8) !capnp.MessageReader {
        const count = self.builder.segment_count();
        assert(count <= segments.len);
        for (0..count) |i| segments[i] = self.builder.segment(i);
        var reader = try capnp.MessageReader.init(segments[0..count], .{});
        reader.cap_table = &self.caps;
        return reader;
    }

    pub fn call(self: *FunctionImpl, c: rpc.Call(M)) rpc.Error!void {
        const params = try (try c.params()).get_params();
        if (params.len() != self.param_count) return error.Failed;
        const pool = self.pool;
        var deferred = c.defer_return();
        pool.tasks.concurrent(pool.io, call_task, .{ self, deferred }) catch
            return deferred.fail(pool.io, .init(.overloaded, "no task"));
    }

    fn call_task(self: *FunctionImpl, deferred: rpc.Deferred(M)) void {
        const io = self.pool.io;
        var d = deferred;
        const value = self.evaluate_body(io, &d) catch |err| {
            return d.fail(io, .init(.failed, @errorName(err)));
        };
        const results = d.results(io) catch |err|
            return d.fail(io, .init(.failed, @errorName(err)));
        results.set_value(value);
        d.finish(io);
    }

    fn evaluate_body(self: *FunctionImpl, io: Io, d: *rpc.Deferred(M)) !f64 {
        const list = try (try d.params()).get_params();
        var params: [params_max]f64 = undefined;
        if (list.len() > params_max) return error.TooManyParams;
        for (0..list.len()) |i| params[i] = list.get(@intCast(i));
        var segments: [16][]const u8 = undefined;
        var reader = try self.body_reader(&segments);
        const root = try reader.get_root(Expression);
        return evaluate_expression(io, root, params[0..list.len()], 0);
    }

    pub fn release(self: *FunctionImpl) void {
        const pool = self.pool;
        for (self.caps.items()) |cap| cap.release(pool.io);
        self.caps.count = 0;
        const index: u32 = @intCast(self - &pool.functions[0]);
        pool.function_free.putOneUncancelable(pool.io, index) catch unreachable;
    }
};

const CalculatorImpl = struct {
    io: Io,
    vat: *rpc.Vat = undefined,
    tasks: Io.Group = .init,
    values: [values_max]ValueImpl = undefined,
    value_free_buffer: [values_max]u32 = undefined,
    value_free: Io.Queue(u32) = undefined,
    functions: [functions_max]FunctionImpl = undefined,
    function_free_buffer: [functions_max]u32 = undefined,
    function_free: Io.Queue(u32) = undefined,
    operators: [4]OperatorImpl = .{
        .{ .op = .add },
        .{ .op = .subtract },
        .{ .op = .multiply },
        .{ .op = .divide },
    },

    fn init(self: *CalculatorImpl) !void {
        self.value_free = .init(&self.value_free_buffer);
        for (&self.values, 0..) |*v, i| {
            v.* = .{ .pool = self };
            try self.value_free.putOne(self.io, @intCast(i));
        }
        self.function_free = .init(&self.function_free_buffer);
        for (&self.functions, 0..) |*f, i| {
            f.* = .{ .pool = self };
            try self.function_free.putOne(self.io, @intCast(i));
        }
    }

    /// A free entry of `queue`, without waiting: methods run on the actor.
    fn take(self: *CalculatorImpl, queue: *Io.Queue(u32)) rpc.Error!u32 {
        var buffer: [1]u32 = undefined;
        const n = queue.getUncancelable(self.io, &buffer, 0) catch return error.Closed;
        if (n == 0) return error.Overloaded;
        return buffer[0];
    }

    const Evaluate = Calculator.Methods.evaluate;

    pub fn evaluate(self: *CalculatorImpl, call: rpc.Call(Evaluate)) rpc.Error!void {
        var deferred = call.defer_return();
        self.tasks.concurrent(self.io, evaluate_task, .{ self, deferred }) catch
            return deferred.fail(self.io, .init(.overloaded, "no task"));
    }

    fn evaluate_task(self: *CalculatorImpl, deferred: rpc.Deferred(Evaluate)) void {
        const io = self.io;
        var d = deferred;
        const value = blk: {
            const params = d.params() catch |err| break :blk err;
            const expression = params.get_expression() catch |err| break :blk err;
            break :blk evaluate_expression(io, expression, &.{}, 0);
        } catch |err| return d.fail(io, .init(.failed, @errorName(err)));
        const index = self.take(&self.value_free) catch
            return d.fail(io, .init(.overloaded, "values"));
        self.values[index].value = value;
        const server = rpc.Server.of(Value, &self.values[index]);
        const client = self.vat.local_client(io, server) catch |err|
            return d.fail(io, .init(.failed, @errorName(err)));
        defer client.release(io);
        const results = d.results(io) catch |err|
            return d.fail(io, .init(.failed, @errorName(err)));
        results.set_value(.{ .raw = client }) catch |err|
            return d.fail(io, .init(.failed, @errorName(err)));
        d.finish(io);
    }

    pub fn def_function(
        self: *CalculatorImpl,
        call: rpc.Call(Calculator.Methods.def_function),
    ) rpc.Error!void {
        const params = try call.params();
        if (params.get_param_count() < 0) return error.Failed;
        const index = try self.take(&self.function_free);
        const f = &self.functions[index];
        f.define(@intCast(params.get_param_count()), try params.get_body()) catch |err| {
            f.release();
            return err;
        };
        const client = try self.vat.local_client(self.io, rpc.Server.of(Function, f));
        defer client.release(self.io);
        try (try call.results()).set_func(.{ .raw = client });
    }

    pub fn get_operator(
        self: *CalculatorImpl,
        call: rpc.Call(Calculator.Methods.get_operator),
    ) rpc.Error!void {
        const op = (try call.params()).get_op();
        const index = @backingInt(op);
        if (index >= self.operators.len) return error.Failed;
        const server = rpc.Server.of(Function, &self.operators[index]);
        const client = try self.vat.local_client(self.io, server);
        defer client.release(self.io);
        try (try call.results()).set_func(.{ .raw = client });
    }
};

/// `evaluateImpl` in the C++ sample. Runs in a task, never on the actor.
fn evaluate_expression(
    io: Io,
    expression: Expression.Reader,
    params: []const f64,
    depth: u32,
) !f64 {
    if (depth == depth_max) return error.TooDeep;
    switch (expression.which()) {
        .literal => return expression.get_literal(),
        .previous_result => return read_value(io, try expression.get_previous_result()),
        .parameter => {
            const i = expression.get_parameter();
            if (i >= params.len) return error.ParameterOutOfRange;
            return params[i];
        },
        .call => {
            const call = expression.get_call();
            const list = try call.get_params();
            if (list.len() > params_max) return error.TooManyParams;
            var values: [params_max]f64 = undefined;
            for (0..list.len()) |i| {
                values[i] = try evaluate_expression(io, list.get(@intCast(i)), params, depth + 1);
            }
            return call_function(io, try call.get_function(), values[0..list.len()]);
        },
        _ => return error.UnknownExpression,
    }
}

fn read_value(io: Io, value: Value.Client) !f64 {
    var promise = try send_now(try value.read(io), io);
    defer promise.deinit(io);
    var response = promise.wait(io) catch |err| {
        if (promise.failure()) |f| std.debug.print("read failed: {s}\n", .{f.reason()});
        return err;
    };
    return (try response.results()).get_value();
}

fn call_function(io: Io, function: Function.Client, values: []const f64) !f64 {
    var request = try function.call(io);
    const list = try (try request.params()).init_params(@intCast(values.len));
    for (values, 0..) |v, i| list.set(@intCast(i), v);
    var promise = try request.send(io);
    defer promise.deinit(io);
    const response = try promise.wait(io);
    return (try response.results()).get_value();
}

// ---------------------------------------------------------------------------
// Client

/// `PowerFunction` in the C++ sample: a function the server calls back.
const PowerFunction = struct {
    pub fn call(self: *PowerFunction, c: rpc.Call(Function.Methods.call)) rpc.Error!void {
        _ = self;
        const params = try (try c.params()).get_params();
        if (params.len() != 2) return error.Failed;
        (try c.results()).set_value(std.math.pow(f64, params.get(0), params.get(1)));
    }
};

fn run_client(io: Io, address: Io.net.IpAddress, driver: Driver) !void {
    var node: Node = .{ .driver = driver };
    try node.start(io, options);
    defer node.stop(io);
    const stream = try address.connect(io, .{ .mode = .stream });
    const session = try node.attach(io, stream);
    const calculator: Calculator.Client = .{ .raw = try node.vat.bootstrap(io, session) };
    defer calculator.raw.release(io);
    var out_buffer: [256]u8 = undefined;
    var out = Io.File.stdout().writer(io, &out_buffer);
    const w = &out.interface;
    const Step = struct {
        name: []const u8,
        run: *const fn (*Node, Io, Calculator.Client) anyerror!void,
    };
    const steps = [_]Step{
        .{ .name = "Evaluating a literal... ", .run = literal },
        .{ .name = "Using add and subtract... ", .run = add_and_subtract },
        .{ .name = "Pipelining eval() calls... ", .run = pipelining },
        .{ .name = "Defining functions... ", .run = defining_functions },
        .{ .name = "Using a callback... ", .run = callback },
    };
    for (steps) |step| {
        try w.writeAll(step.name);
        try w.flush();
        try step.run(&node, io, calculator);
        try w.writeAll("PASS\n");
        try w.flush();
    }
}

fn expect_value(io: Io, value: Value.Client, expected: f64) !void {
    const got = try read_value(io, value);
    if (got != expected) {
        std.debug.print("expected {d}, got {d}\n", .{ expected, got });
        return error.WrongValue;
    }
}

/// Sends an `evaluate` and returns the pipelined `Value`, dropping the
/// promise: the pipeline keeps what it needs.
fn send_evaluate(io: Io, request: *rpc.Request(Calculator.Methods.evaluate)) !Value.Client {
    var promise = try request.send(io);
    defer promise.deinit(io);
    return promise.pipeline().get_value(io);
}

fn get_operator(io: Io, calculator: Calculator.Client, op: Calculator.Operator) !Function.Client {
    var request = try calculator.get_operator(io);
    (try request.params()).set_op(op);
    var promise = try request.send(io);
    defer promise.deinit(io);
    return promise.pipeline().get_func(io);
}

fn literal(_: *Node, io: Io, calculator: Calculator.Client) !void {
    var request = try calculator.evaluate(io);
    (try (try request.params()).init_expression()).set_literal(123);
    const value = try send_evaluate(io, &request);
    defer value.raw.release(io);
    try expect_value(io, value, 123);
}

fn add_and_subtract(_: *Node, io: Io, calculator: Calculator.Client) !void {
    const add = try get_operator(io, calculator, .add);
    defer add.raw.release(io);
    const subtract = try get_operator(io, calculator, .subtract);
    defer subtract.raw.release(io);

    var request = try calculator.evaluate(io);
    const subtract_call = (try (try request.params()).init_expression()).init_call();
    try subtract_call.set_function(subtract);
    const subtract_params = try subtract_call.init_params(2);
    subtract_params.get(1).set_literal(67);
    const add_call = subtract_params.get(0).init_call();
    try add_call.set_function(add);
    const add_params = try add_call.init_params(2);
    add_params.get(0).set_literal(123);
    add_params.get(1).set_literal(45);

    const value = try send_evaluate(io, &request);
    defer value.raw.release(io);
    try expect_value(io, value, 101);
}

fn pipelining(_: *Node, io: Io, calculator: Calculator.Client) !void {
    const add = try get_operator(io, calculator, .add);
    defer add.raw.release(io);
    const multiply = try get_operator(io, calculator, .multiply);
    defer multiply.raw.release(io);

    var request = try calculator.evaluate(io);
    const multiply_call = (try (try request.params()).init_expression()).init_call();
    try multiply_call.set_function(multiply);
    const multiply_params = try multiply_call.init_params(2);
    multiply_params.get(0).set_literal(4);
    multiply_params.get(1).set_literal(6);
    const product = try send_evaluate(io, &request);
    defer product.raw.release(io);

    var sums: [2]Value.Client = undefined;
    for (&sums, [_]f64{ 3, 5 }) |*sum, addend| {
        var add_request = try calculator.evaluate(io);
        const add_call = (try (try add_request.params()).init_expression()).init_call();
        try add_call.set_function(add);
        const add_params = try add_call.init_params(2);
        try add_params.get(0).set_previous_result(product);
        add_params.get(1).set_literal(addend);
        sum.* = try send_evaluate(io, &add_request);
    }
    defer for (sums) |sum| sum.raw.release(io);
    try expect_value(io, sums[0], 27);
    try expect_value(io, sums[1], 29);
}

fn def_function(
    io: Io,
    calculator: Calculator.Client,
    param_count: i32,
    body: *const fn (Expression.Builder, [3]Function.Client) anyerror!void,
    funcs: [3]Function.Client,
) !Function.Client {
    var request = try calculator.def_function(io);
    const params = try request.params();
    params.set_param_count(param_count);
    try body(try params.init_body(), funcs);
    var promise = try request.send(io);
    defer promise.deinit(io);
    return promise.pipeline().get_func(io);
}

/// f(x, y) = x * 100 + y, with funcs = .{ add, multiply, _ }.
fn f_body(body: Expression.Builder, funcs: [3]Function.Client) !void {
    const add_call = body.init_call();
    try add_call.set_function(funcs[0]);
    const add_params = try add_call.init_params(2);
    add_params.get(1).set_parameter(1);
    const multiply_call = add_params.get(0).init_call();
    try multiply_call.set_function(funcs[1]);
    const multiply_params = try multiply_call.init_params(2);
    multiply_params.get(0).set_parameter(0);
    multiply_params.get(1).set_literal(100);
}

/// g(x) = f(x, x + 1) * 2, with funcs = .{ add, multiply, f }.
fn g_body(body: Expression.Builder, funcs: [3]Function.Client) !void {
    const multiply_call = body.init_call();
    try multiply_call.set_function(funcs[1]);
    const multiply_params = try multiply_call.init_params(2);
    multiply_params.get(1).set_literal(2);
    const f_call = multiply_params.get(0).init_call();
    try f_call.set_function(funcs[2]);
    const f_params = try f_call.init_params(2);
    f_params.get(0).set_parameter(0);
    const add_call = f_params.get(1).init_call();
    try add_call.set_function(funcs[0]);
    const add_params = try add_call.init_params(2);
    add_params.get(0).set_parameter(0);
    add_params.get(1).set_literal(1);
}

fn defining_functions(_: *Node, io: Io, calculator: Calculator.Client) !void {
    const add = try get_operator(io, calculator, .add);
    defer add.raw.release(io);
    const multiply = try get_operator(io, calculator, .multiply);
    defer multiply.raw.release(io);
    const f = try def_function(io, calculator, 2, f_body, .{ add, multiply, .{} });
    defer f.raw.release(io);
    const g = try def_function(io, calculator, 1, g_body, .{ add, multiply, f });
    defer g.raw.release(io);

    var f_request = try calculator.evaluate(io);
    const f_call = (try (try f_request.params()).init_expression()).init_call();
    try f_call.set_function(f);
    const f_params = try f_call.init_params(2);
    f_params.get(0).set_literal(12);
    f_params.get(1).set_literal(34);
    const f_value = try send_evaluate(io, &f_request);
    defer f_value.raw.release(io);

    var g_request = try calculator.evaluate(io);
    const g_call = (try (try g_request.params()).init_expression()).init_call();
    try g_call.set_function(g);
    (try g_call.init_params(1)).get(0).set_literal(21);
    const g_value = try send_evaluate(io, &g_request);
    defer g_value.raw.release(io);

    try expect_value(io, f_value, 1234);
    try expect_value(io, g_value, 4244);
}

fn callback(node: *Node, io: Io, calculator: Calculator.Client) !void {
    const add = try get_operator(io, calculator, .add);
    defer add.raw.release(io);
    var power: PowerFunction = .{};
    const pow: Function.Client = .{
        .raw = try node.vat.local_client(io, rpc.Server.of(Function, &power)),
    };
    defer pow.raw.release(io);

    var request = try calculator.evaluate(io);
    const pow_call = (try (try request.params()).init_expression()).init_call();
    try pow_call.set_function(pow);
    const pow_params = try pow_call.init_params(2);
    pow_params.get(0).set_literal(2);
    const add_call = pow_params.get(1).init_call();
    try add_call.set_function(add);
    const add_params = try add_call.init_params(2);
    add_params.get(0).set_literal(4);
    add_params.get(1).set_literal(5);

    const value = try send_evaluate(io, &request);
    defer value.raw.release(io);
    try expect_value(io, value, 512);
}
