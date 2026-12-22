// Command testpeer is the Go side of test/interop/testpeer.c++ and
// testpeer.zig, for the scenarios go-capnp supports: it serves
// TestMoreStuff as the C++ reference's TestMoreStuffImpl does, for the
// methods the scenarios use, or runs those scenarios as a client.
//
//	testpeer server 127.0.0.1:0       prints "Listening on port N..."
//	testpeer client 127.0.0.1:N       prints PASS for each scenario
//	testpeer pipeline-client 127.0.0.1:N   the same, against TestPipelineImpl
//	testpeer stream-server, testpeer stream-client   the same, for
//	                                  TestStreaming
//
// There is no tail-server, tail-client, or pipeline-server: go-capnp has no
// tail calls and no way for a method to set its pipeline before it returns.
// test/interop/go.sh says where.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"capnproto.org/go/capnp/v3"
	"capnproto.org/go/capnp/v3/exc"
	"capnproto.org/go/capnp/v3/flowcontrol"

	test "zcapnp/interop/gen/test"
	"zcapnp/interop/internal/peer"
)

func main() {
	mode, address := peer.Args()
	var err error
	switch mode {
	case "server":
		err = peer.Serve(address, capnp.Client(test.TestMoreStuff_ServerToClient(&moreStuffImpl{})))
	case "client":
		err = runClient(address)
	case "pipeline-client":
		err = runPipelineClient(address)
	case "stream-server":
		err = peer.Serve(address, capnp.Client(test.TestStreaming_ServerToClient(&streamingServer{})))
	case "stream-client":
		err = runStreamClient(address)
	default:
		err = errors.New("usage: testpeer MODE HOST:PORT")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

var errUnimplemented = capnp.Unimplemented("not used by the interop scenarios")

// testInterfaceImpl is TestInterfaceImpl in test-util.c++, for foo.
type testInterfaceImpl struct{ count *atomic.Int32 }

func (t testInterfaceImpl) Foo(ctx context.Context, call test.TestInterface_foo) error {
	t.count.Add(1)
	params := call.Args()
	if params.I() != 123 || !params.J() {
		return errors.New("foo: wrong params")
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetX("foo")
}

func (testInterfaceImpl) Bar(context.Context, test.TestInterface_bar) error { return errUnimplemented }
func (testInterfaceImpl) Baz(context.Context, test.TestInterface_baz) error { return errUnimplemented }

// testCallOrderImpl is TestCallOrderImpl in test-util.c++. A server takes
// one call at a time, so the count needs no lock.
type testCallOrderImpl struct{ count uint32 }

func (t *testCallOrderImpl) GetCallSequence(ctx context.Context, call test.TestCallOrder_getCallSequence) error {
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetN(t.count)
	t.count++
	return nil
}

// ---------------------------------------------------------------------------
// Server

// moreStuffImpl is TestMoreStuffImpl in test-util.c++, for the methods the
// scenarios use. A method that calls another capability calls call.Go
// first, so the calls after it run meanwhile, as they do in C++.
type moreStuffImpl struct {
	callCount atomic.Uint32
	mu        sync.Mutex
	held      test.TestInterface
}

func (m *moreStuffImpl) GetCallSequence(ctx context.Context, call test.TestCallOrder_getCallSequence) error {
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetN(m.callCount.Add(1) - 1)
	return nil
}

// callFooOn calls foo(123, true) on cap and expects "foo".
func callFooOn(ctx context.Context, cap test.TestInterface) error {
	f, release := cap.Foo(ctx, func(p test.TestInterface_foo_Params) error {
		p.SetI(123)
		p.SetJ(true)
		return nil
	})
	defer release()
	r, err := f.Struct()
	if err != nil {
		return err
	}
	x, err := r.X()
	if err != nil {
		return err
	}
	if x != "foo" {
		return fmt.Errorf("foo returned %q", x)
	}
	return nil
}

func (m *moreStuffImpl) CallFoo(ctx context.Context, call test.TestMoreStuff_callFoo) error {
	m.callCount.Add(1)
	call.Go()
	if err := callFooOn(ctx, call.Args().Cap()); err != nil {
		return err
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetS("bar")
}

func (m *moreStuffImpl) CallFooWhenResolved(ctx context.Context, call test.TestMoreStuff_callFooWhenResolved) error {
	m.callCount.Add(1)
	call.Go()
	cap := call.Args().Cap()
	if err := cap.Resolve(ctx); err != nil {
		return err
	}
	if err := callFooOn(ctx, cap); err != nil {
		return err
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetS("bar")
}

func (m *moreStuffImpl) Hold(ctx context.Context, call test.TestMoreStuff_hold) error {
	m.callCount.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.held.Release()
	m.held = call.Args().Cap().AddRef()
	return nil
}

func (m *moreStuffImpl) heldRef() test.TestInterface {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.held.AddRef()
}

func (m *moreStuffImpl) CallHeld(ctx context.Context, call test.TestMoreStuff_callHeld) error {
	m.callCount.Add(1)
	call.Go()
	held := m.heldRef()
	defer held.Release()
	if err := callFooOn(ctx, held); err != nil {
		return err
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetS("bar")
}

func (m *moreStuffImpl) GetHeld(ctx context.Context, call test.TestMoreStuff_getHeld) error {
	m.callCount.Add(1)
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetCap(m.heldRef())
}

func (m *moreStuffImpl) Echo(ctx context.Context, call test.TestMoreStuff_echo) error {
	m.callCount.Add(1)
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	return r.SetCap(call.Args().Cap().AddRef())
}

func (m *moreStuffImpl) GetNull(ctx context.Context, call test.TestMoreStuff_getNull) error {
	_, err := call.AllocResults()
	return err
}

func (m *moreStuffImpl) ThrowException(ctx context.Context, call test.TestMoreStuff_throwException) error {
	return errors.New("test exception")
}

func (m *moreStuffImpl) NeverReturn(context.Context, test.TestMoreStuff_neverReturn) error {
	return errUnimplemented
}

func (m *moreStuffImpl) ExpectCancel(context.Context, test.TestMoreStuff_expectCancel) error {
	return errUnimplemented
}

func (m *moreStuffImpl) MethodWithDefaults(context.Context, test.TestMoreStuff_methodWithDefaults) error {
	return errUnimplemented
}

func (m *moreStuffImpl) GetHandle(context.Context, test.TestMoreStuff_getHandle) error {
	return errUnimplemented
}

func (m *moreStuffImpl) GetEnormousString(context.Context, test.TestMoreStuff_getEnormousString) error {
	return errUnimplemented
}

func (m *moreStuffImpl) MethodWithNullDefault(context.Context, test.TestMoreStuff_methodWithNullDefault) error {
	return errUnimplemented
}

func (m *moreStuffImpl) WriteToFd(context.Context, test.TestMoreStuff_writeToFd) error {
	return errUnimplemented
}

func (m *moreStuffImpl) ThrowRemoteException(context.Context, test.TestMoreStuff_throwRemoteException) error {
	return errUnimplemented
}

// ---------------------------------------------------------------------------
// Client

// callSequence sends getCallSequence(expected) to cap.
func callSequence(ctx context.Context, cap test.TestCallOrder, expected uint32) (test.TestCallOrder_getCallSequence_Results_Future, capnp.ReleaseFunc) {
	return cap.GetCallSequence(ctx, func(p test.TestCallOrder_getCallSequence_Params) error {
		p.SetExpected(expected)
		return nil
	})
}

func sequenceOf(f test.TestCallOrder_getCallSequence_Results_Future) (uint32, error) {
	r, err := f.Struct()
	if err != nil {
		return 0, err
	}
	return r.N(), nil
}

// roundTrip waits for a getCallSequence on the bootstrap: everything sent
// before it has reached the server.
func roundTrip(ctx context.Context, client test.TestMoreStuff) error {
	f, release := callSequence(ctx, test.TestCallOrder(client), 0)
	defer release()
	_, err := f.Struct()
	return err
}

// expectBar waits for a result whose s is "bar".
func expectBar(f interface {
	Struct() (test.TestMoreStuff_callFoo_Results, error)
}) error {
	r, err := f.Struct()
	if err != nil {
		return err
	}
	s, err := r.S()
	if err != nil {
		return err
	}
	if s != "bar" {
		return fmt.Errorf("got %q, want \"bar\"", s)
	}
	return nil
}

// fails reports whether waiting on f fails, as it must.
func fails(err error) error {
	if err == nil {
		return errors.New("call succeeded; it must fail")
	}
	if exc.TypeOf(err) != exc.Failed {
		return fmt.Errorf("failed with %v, want type failed", err)
	}
	return nil
}

func runClient(address string) error {
	ctx := context.Background()
	conn, boot, err := peer.Dial(ctx, address)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := test.TestMoreStuff(boot)
	defer client.Release()
	scenarios := []struct {
		name string
		run  func(context.Context, test.TestMoreStuff) error
	}{
		{"basic", basic},
		{"embargo", embargo},
		{"promise resolve", promiseResolve},
		{"broken promise", brokenPromise},
		{"embargo null", embargoNull},
		{"send twice", sendTwice},
		{"exception", exception},
	}
	for _, s := range scenarios {
		if err := s.run(ctx, client); err != nil {
			peer.Fail(s.name, err)
		}
		peer.Pass(s.name)
	}
	return nil
}

func callFoo(ctx context.Context, client test.TestMoreStuff, cap test.TestInterface) (test.TestMoreStuff_callFoo_Results_Future, capnp.ReleaseFunc) {
	return client.CallFoo(ctx, func(p test.TestMoreStuff_callFoo_Params) error {
		return p.SetCap(cap)
	})
}

func basic(ctx context.Context, client test.TestMoreStuff) error {
	var count atomic.Int32
	cap := test.TestInterface_ServerToClient(testInterfaceImpl{&count})
	f, release := callFoo(ctx, client, cap)
	defer release()
	if err := expectBar(f); err != nil {
		return err
	}
	if n := count.Load(); n != 1 {
		return fmt.Errorf("foo called %d times", n)
	}
	return nil
}

func embargo(ctx context.Context, client test.TestMoreStuff) error {
	cap := test.TestCallOrder_ServerToClient(&testCallOrderImpl{})
	early, releaseEarly := callSequence(ctx, test.TestCallOrder(client), 0)
	defer releaseEarly()
	echo, releaseEcho := client.Echo(ctx, func(p test.TestMoreStuff_echo_Params) error {
		return p.SetCap(cap)
	})
	defer releaseEcho()
	pipeline := echo.Cap().AddRef()
	defer pipeline.Release()
	var calls [6]test.TestCallOrder_getCallSequence_Results_Future
	var releases [6]capnp.ReleaseFunc
	send := func(i int) {
		calls[i], releases[i] = callSequence(ctx, pipeline, uint32(i))
	}
	defer func() {
		for _, release := range releases {
			if release != nil {
				release()
			}
		}
	}()
	send(0)
	send(1)
	if _, err := sequenceOf(early); err != nil {
		return err
	}
	send(2)
	if _, err := echo.Struct(); err != nil {
		return err
	}
	send(3)
	send(4)
	send(5)
	for i, f := range calls {
		n, err := sequenceOf(f)
		if err != nil {
			return err
		}
		if n != uint32(i) {
			return fmt.Errorf("call %d ran as %d", i, n)
		}
	}
	return nil
}

func promiseResolve(ctx context.Context, client test.TestMoreStuff) error {
	promise, resolver := capnp.NewLocalPromise[test.TestInterface]()
	call, release := callFoo(ctx, client, promise.AddRef())
	defer release()
	call2, release2 := client.CallFooWhenResolved(ctx, func(p test.TestMoreStuff_callFooWhenResolved_Params) error {
		return p.SetCap(promise.AddRef())
	})
	defer release2()
	promise.Release()
	if err := roundTrip(ctx, client); err != nil {
		return err
	}
	var chained atomic.Int32
	resolver.Fulfill(test.TestInterface_ServerToClient(testInterfaceImpl{&chained}))
	if err := expectBar(call); err != nil {
		return err
	}
	r2, err := call2.Struct()
	if err != nil {
		return err
	}
	if s, _ := r2.S(); s != "bar" {
		return fmt.Errorf("callFooWhenResolved returned %q", s)
	}
	if n := chained.Load(); n != 2 {
		return fmt.Errorf("foo called %d times", n)
	}
	return nil
}

func brokenPromise(ctx context.Context, client test.TestMoreStuff) error {
	promise, resolver := capnp.NewLocalPromise[test.TestInterface]()
	hold, releaseHold := client.Hold(ctx, func(p test.TestMoreStuff_hold_Params) error {
		return p.SetCap(promise)
	})
	_, err := hold.Struct()
	releaseHold()
	if err != nil {
		return err
	}
	held, release := client.CallHeld(ctx, nil)
	defer release()
	if err := roundTrip(ctx, client); err != nil {
		return err
	}
	resolver.Reject(errors.New("foo"))
	_, err = held.Struct()
	if err := fails(err); err != nil {
		return err
	}
	return roundTrip(ctx, client)
}

func embargoNull(ctx context.Context, client test.TestMoreStuff) error {
	f, release := client.GetNull(ctx, nil)
	defer release()
	cap := test.TestCallOrder(f.NullCap().AddRef())
	defer cap.Release()
	call0, release0 := callSequence(ctx, cap, 0)
	defer release0()
	if _, err := f.Struct(); err != nil {
		return err
	}
	call1, release1 := callSequence(ctx, cap, 1)
	defer release1()
	if _, err := sequenceOf(call0); fails(err) != nil {
		return fmt.Errorf("call0: %w", fails(err))
	}
	if _, err := sequenceOf(call1); fails(err) != nil {
		return fmt.Errorf("call1: %w", fails(err))
	}
	return roundTrip(ctx, client)
}

func sendTwice(ctx context.Context, client test.TestMoreStuff) error {
	var count atomic.Int32
	cap := test.TestInterface_ServerToClient(testInterfaceImpl{&count})
	call, release := callFoo(ctx, client, cap.AddRef())
	defer release()
	call2, release2 := callFoo(ctx, client, cap)
	defer release2()
	if err := expectBar(call); err != nil {
		return err
	}
	if err := expectBar(call2); err != nil {
		return err
	}
	if n := count.Load(); n != 2 {
		return fmt.Errorf("foo called %d times", n)
	}
	return nil
}

func exception(ctx context.Context, client test.TestMoreStuff) error {
	f, release := client.ThrowException(ctx, nil)
	defer release()
	if _, err := f.Struct(); fails(err) != nil {
		return fails(err)
	}
	return roundTrip(ctx, client)
}

// ---------------------------------------------------------------------------
// Pipeline client

// runPipelineClient is "RPC context.setPipeline" in rpc-test.c++: calls
// pipelined on a call that never returns reach the capability its method
// put in the pipeline.
func runPipelineClient(address string) error {
	ctx := context.Background()
	conn, boot, err := peer.Dial(ctx, address)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := test.TestPipeline(boot)
	defer client.Release()
	// Not released: the call goes out pipelined on the bootstrap, and
	// go-capnp's release of a pipelined call waits for its Return
	// (rpc/question.go, the func PipelineSend returns), which never comes.
	f, _ := client.GetCapPipelineOnly(ctx, nil)
	cap := f.OutBox().Cap()
	foo, releaseFoo := cap.Foo(ctx, func(p test.TestInterface_foo_Params) error {
		p.SetI(321)
		return nil
	})
	defer releaseFoo()
	grault, releaseGrault := test.TestExtends(cap).Grault(ctx, nil)
	defer releaseGrault()
	r, err := foo.Struct()
	if err != nil {
		peer.Fail("set pipeline", err)
	}
	if x, _ := r.X(); x != "bar" {
		peer.Fail("set pipeline", fmt.Errorf("foo returned %q", x))
	}
	g, err := grault.Struct()
	if err != nil {
		peer.Fail("set pipeline", err)
	}
	if g.Int32Field() != -12345678 {
		peer.Fail("set pipeline", fmt.Errorf("grault returned %d", g.Int32Field()))
	}
	// The original call never completes.
	select {
	case <-f.Done():
		peer.Fail("set pipeline", errors.New("getCapPipelineOnly returned"))
	default:
	}
	peer.Pass("set pipeline")
	return nil
}

// ---------------------------------------------------------------------------
// Streaming

// streamingServer is testpeer.c++'s StreamingServer: doStreamJ(0) fails,
// which fails every later call. In C++ and Zig the runtime does that last
// part (a streaming call that fails breaks the capability, as C++'s
// LocalClient does); go-capnp's server package has no such rule, so this
// server keeps the failure itself. A server takes one call at a time, so
// the fields need no lock.
type streamingServer struct {
	iSum, jSum uint32
	broken     error
}

func (s *streamingServer) DoStreamI(ctx context.Context, call test.TestStreaming_doStreamI) error {
	if s.broken != nil {
		return s.broken
	}
	s.iSum += call.Args().I()
	return nil
}

func (s *streamingServer) DoStreamJ(ctx context.Context, call test.TestStreaming_doStreamJ) error {
	if s.broken != nil {
		return s.broken
	}
	j := call.Args().J()
	if j == 0 {
		s.broken = errors.New("stream failure requested")
		return s.broken
	}
	s.jSum += j
	return nil
}

func (s *streamingServer) FinishStream(ctx context.Context, call test.TestStreaming_finishStream) error {
	if s.broken != nil {
		return s.broken
	}
	r, err := call.AllocResults()
	if err != nil {
		return err
	}
	r.SetTotalI(s.iSum)
	r.SetTotalJ(s.jSum)
	return nil
}

// Stream calls in the long stream, as in testpeer.c++.
const streamCount = 1000

func runStreamClient(address string) error {
	ctx := context.Background()
	conn, boot, err := peer.Dial(ctx, address)
	if err != nil {
		return err
	}
	defer conn.Close()
	client := test.TestStreaming(boot)
	defer client.Release()
	// A window of 64 KiB, as C++'s fixed window.
	client.SetFlowLimiter(flowcontrol.NewFixedLimiter(64 * 1024))
	// The failure breaks the server's capability, so it goes last.
	scenarios := []struct {
		name string
		run  func(context.Context, test.TestStreaming) error
	}{
		{"stream", streamAll},
		{"stream failure", streamFailure},
	}
	for _, s := range scenarios {
		if err := s.run(ctx, client); err != nil {
			peer.Fail(s.name, err)
		}
		peer.Pass(s.name)
	}
	return nil
}

// streamAll streams doStreamI(1) to doStreamI(streamCount) under flow
// control, then checks the server ran them all before finishStream.
func streamAll(ctx context.Context, client test.TestStreaming) error {
	var total uint32
	for i := uint32(1); i <= streamCount; i++ {
		if err := client.DoStreamI(ctx, func(p test.TestStreaming_doStreamI_Params) error {
			p.SetI(i)
			return nil
		}); err != nil {
			return err
		}
		total += i
	}
	f, release := client.FinishStream(ctx, nil)
	defer release()
	r, err := f.Struct()
	if err != nil {
		return err
	}
	if r.TotalI() != total || r.TotalJ() != 0 {
		return fmt.Errorf("totals %d, %d; want %d, 0", r.TotalI(), r.TotalJ(), total)
	}
	return client.WaitStreaming()
}

// streamFailure: doStreamJ(0) fails on the server, and so do the calls
// after it.
func streamFailure(ctx context.Context, client test.TestStreaming) error {
	// The window may let it go on before the server fails it.
	_ = client.DoStreamJ(ctx, func(p test.TestStreaming_doStreamJ_Params) error {
		p.SetJ(0)
		return nil
	})
	f, release := client.FinishStream(ctx, nil)
	defer release()
	if _, err := f.Struct(); fails(err) != nil {
		return fmt.Errorf("finishStream: %w", fails(err))
	}
	err := client.DoStreamI(ctx, func(p test.TestStreaming_doStreamI_Params) error {
		p.SetI(1)
		return nil
	})
	if err == nil {
		err = client.WaitStreaming()
	}
	if fails(err) != nil {
		return fmt.Errorf("doStreamI: %w", fails(err))
	}
	return nil
}
