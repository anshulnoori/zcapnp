// A C++ peer for live interop beyond the calculator: it serves, or calls,
// the reference implementation's TestMoreStuffImpl from test-util.c++, as
// rpc-test.c++ does.
//
//   testpeer server 127.0.0.1:0   prints "Listening on port N..."
//   testpeer client 127.0.0.1:N   prints PASS for each scenario
//   testpeer tail-server 127.0.0.1:0, testpeer tail-client 127.0.0.1:N
//                                 the same, for TestTailCallerImpl
//   testpeer pipeline-server, testpeer pipeline-client
//                                 the same, for TestPipelineImpl
//   testpeer stream-server, testpeer stream-client
//                                 the same, for TestStreaming
//
// The client's scenarios are ports of rpc-test.c++ cases that a TestMoreStuff
// bootstrap can carry; test/interop/testpeer.zig runs the same ones.

#include <capnp/ez-rpc.h>
#include <kj/async-io.h>
#include <kj/debug.h>
#include <iostream>
#include "test-util.h"

namespace {

using capnp::_::TestCallOrderImpl;
using capnp::_::TestInterfaceImpl;
using capnp::_::TestMoreStuffImpl;
using capnp::_::TestPipelineImpl;
using capnp::_::TestTailCalleeImpl;
using capnp::_::TestTailCallerImpl;
namespace test = capnp::_::test;

capnp::RemotePromise<test::TestCallOrder::GetCallSequenceResults> getCallSequence(
    test::TestCallOrder::Client& client, uint expected) {
  auto req = client.getCallSequenceRequest();
  req.setExpected(expected);
  return req.send();
}

// True when the promise fails with type FAILED: a dropped connection or a
// wrong exception type is no pass.
template <typename T>
bool throws(kj::Promise<T>&& promise, kj::WaitScope& waitScope) {
  return promise
      .then([](T&&) { return false; },
            [](kj::Exception&& e) { return e.getType() == kj::Exception::Type::FAILED; })
      .wait(waitScope);
}

void pass(const char* name) {
  std::cout << "PASS " << name << std::endl;
}

int runClient(const char* address) {
  capnp::EzRpcClient rpc(address);
  auto& waitScope = rpc.getWaitScope();
  auto client = rpc.getMain<test::TestMoreStuff>();

  {
    int count = 0;
    auto req = client.callFooRequest();
    req.setCap(kj::heap<TestInterfaceImpl>(count));
    KJ_ASSERT(req.send().wait(waitScope).getS() == "bar");
    KJ_ASSERT(count == 1);
    pass("basic");
  }

  {
    test::TestCallOrder::Client cap = kj::heap<TestCallOrderImpl>();
    auto early = client.getCallSequenceRequest().send();
    auto echoRequest = client.echoRequest();
    echoRequest.setCap(cap);
    auto echo = echoRequest.send();
    auto pipeline = echo.getCap();
    auto call0 = getCallSequence(pipeline, 0);
    auto call1 = getCallSequence(pipeline, 1);
    early.wait(waitScope);
    auto call2 = getCallSequence(pipeline, 2);
    auto resolved = echo.wait(waitScope).getCap();
    auto call3 = getCallSequence(pipeline, 3);
    auto call4 = getCallSequence(pipeline, 4);
    auto call5 = getCallSequence(pipeline, 5);
    KJ_ASSERT(call0.wait(waitScope).getN() == 0);
    KJ_ASSERT(call1.wait(waitScope).getN() == 1);
    KJ_ASSERT(call2.wait(waitScope).getN() == 2);
    KJ_ASSERT(call3.wait(waitScope).getN() == 3);
    KJ_ASSERT(call4.wait(waitScope).getN() == 4);
    KJ_ASSERT(call5.wait(waitScope).getN() == 5);
    pass("embargo");
  }

  {
    int chained = 0;
    auto paf = kj::newPromiseAndFulfiller<test::TestInterface::Client>();
    auto fork = paf.promise.fork();
    auto req = client.callFooRequest();
    req.setCap(fork.addBranch());
    auto req2 = client.callFooWhenResolvedRequest();
    req2.setCap(fork.addBranch());
    auto promise = req.send();
    auto promise2 = req2.send();
    client.getCallSequenceRequest().send().wait(waitScope);
    paf.fulfiller->fulfill(kj::heap<TestInterfaceImpl>(chained));
    KJ_ASSERT(promise.wait(waitScope).getS() == "bar");
    KJ_ASSERT(promise2.wait(waitScope).getS() == "bar");
    KJ_ASSERT(chained == 2);
    pass("promise resolve");
  }

  {
    auto paf = kj::newPromiseAndFulfiller<test::TestInterface::Client>();
    {
      auto req = client.holdRequest();
      req.setCap(kj::mv(paf.promise));
      req.send().wait(waitScope);
    }
    auto held = client.callHeldRequest().send();
    client.getCallSequenceRequest().send().wait(waitScope);
    paf.fulfiller->rejectIfThrows([]() { KJ_FAIL_ASSERT("foo") { break; } });
    KJ_ASSERT(throws(kj::mv(held), waitScope));
    client.getCallSequenceRequest().send().wait(waitScope);
    pass("broken promise");
  }

  {
    auto promise = client.getNullRequest().send();
    auto cap = promise.getNullCap();
    auto call0 = cap.getCallSequenceRequest().send();
    promise.wait(waitScope);
    auto call1 = cap.getCallSequenceRequest().send();
    KJ_ASSERT(throws(kj::mv(call0), waitScope));
    KJ_ASSERT(throws(kj::mv(call1), waitScope));
    client.getCallSequenceRequest().send().wait(waitScope);
    pass("embargo null");
  }

  {
    int count = 0;
    test::TestInterface::Client cap = kj::heap<TestInterfaceImpl>(count);
    auto req = client.callFooRequest();
    auto req2 = client.callFooRequest();
    req.setCap(cap);
    req2.setCap(cap);
    auto promise = req.send();
    auto promise2 = req2.send();
    KJ_ASSERT(promise.wait(waitScope).getS() == "bar");
    KJ_ASSERT(promise2.wait(waitScope).getS() == "bar");
    KJ_ASSERT(count == 2);
    pass("send twice");
  }

  {
    KJ_ASSERT(throws(client.throwExceptionRequest().send(), waitScope));
    client.getCallSequenceRequest().send().wait(waitScope);
    pass("exception");
  }
  return 0;
}

// `TestHangingTailCallee` in rpc-test.c++.
class TestHangingTailCallee final: public test::TestTailCallee::Server {
public:
  TestHangingTailCallee(int& callCount, int& cancelCount)
      : callCount(callCount), cancelCount(cancelCount) {}

  kj::Promise<void> foo(FooContext context) override {
    ++callCount;
    return kj::Promise<void>(kj::NEVER_DONE)
        .attach(kj::defer([&cancelCount = cancelCount]() { ++cancelCount; }));
  }

private:
  int& callCount;
  int& cancelCount;
};

// Runs the event loop until `done` holds, for up to ten seconds.
template <typename F>
void waitUntil(capnp::EzRpcClient& rpc, F done) {
  auto& timer = rpc.getIoProvider().getTimer();
  for (int i = 0; i < 10000 && !done(); ++i) {
    timer.afterDelay(1 * kj::MILLISECONDS).wait(rpc.getWaitScope());
  }
  KJ_ASSERT(done());
}

// The rpc-test.c++ cases TailCall and TailCallCancel, against a peer
// serving TestTailCallerImpl.
int runTailClient(const char* address) {
  capnp::EzRpcClient rpc(address);
  auto& waitScope = rpc.getWaitScope();
  auto caller = rpc.getMain<test::TestTailCaller>();

  {
    int calleeCount = 0;
    test::TestTailCallee::Client callee(kj::heap<TestTailCalleeImpl>(calleeCount));
    auto request = caller.fooRequest();
    request.setI(456);
    request.setCallee(callee);
    auto promise = request.send();
    auto call0 = promise.getC().getCallSequenceRequest().send();
    auto response = promise.wait(waitScope);
    KJ_ASSERT(response.getI() == 456);
    KJ_ASSERT(response.getT() == "from TestTailCaller");
    auto call1 = promise.getC().getCallSequenceRequest().send();
    KJ_ASSERT(call0.wait(waitScope).getN() == 0);
    KJ_ASSERT(call1.wait(waitScope).getN() == 1);
    auto call2 = response.getC().getCallSequenceRequest().send();
    KJ_ASSERT(call2.wait(waitScope).getN() == 2);
    KJ_ASSERT(calleeCount == 1);
    pass("tail call");
  }

  {
    int callCount = 0, cancelCount = 0;
    test::TestTailCallee::Client callee(
        kj::heap<TestHangingTailCallee>(callCount, cancelCount));
    {
      auto request = caller.fooRequest();
      request.setCallee(callee);
      auto promise = request.send();
      waitUntil(rpc, [&]() { return callCount == 1; });
      KJ_ASSERT(cancelCount == 0);
    }
    waitUntil(rpc, [&]() { return cancelCount == 1; });
    KJ_ASSERT(callCount == 1);
    pass("tail call cancel");
  }
  return 0;
}

// The rpc-test.c++ case "RPC context.setPipeline", against a peer serving
// TestPipelineImpl.
int runPipelineClient(const char* address) {
  capnp::EzRpcClient rpc(address);
  auto& waitScope = rpc.getWaitScope();
  auto client = rpc.getMain<test::TestPipeline>();
  auto promise = client.getCapPipelineOnlyRequest().send();
  auto pipelineRequest = promise.getOutBox().getCap().fooRequest();
  pipelineRequest.setI(321);
  auto pipelinePromise = pipelineRequest.send();
  auto extends = promise.getOutBox().getCap().castAs<test::TestExtends>();
  auto pipelinePromise2 = extends.graultRequest().send();
  KJ_ASSERT(pipelinePromise.wait(waitScope).getX() == "bar");
  KJ_ASSERT(pipelinePromise2.wait(waitScope).getInt32Field() == -12345678);
  // The original call never completes.
  KJ_ASSERT(!promise.poll(waitScope));
  pass("set pipeline");
  return 0;
}

// Serves TestStreaming: each stream call ends on a later turn, so the calls
// after it wait, and doStreamJ(0) fails, which fails every later call.
class StreamingServer final: public test::TestStreaming::Server {
public:
  kj::Promise<void> doStreamI(DoStreamIContext context) override {
    uint i = context.getParams().getI();
    return kj::evalLater([this, i]() { iSum += i; });
  }

  kj::Promise<void> doStreamJ(DoStreamJContext context) override {
    uint j = context.getParams().getJ();
    if (j == 0) return KJ_EXCEPTION(FAILED, "stream failure requested");
    return kj::evalLater([this, j]() { jSum += j; });
  }

  kj::Promise<void> finishStream(FinishStreamContext context) override {
    auto results = context.getResults();
    results.setTotalI(iSum);
    results.setTotalJ(jSum);
    return kj::READY_NOW;
  }

private:
  uint iSum = 0;
  uint jSum = 0;
};

constexpr uint streamCount = 1000;

bool streamThrows(kj::Promise<void>&& promise, kj::WaitScope& waitScope) {
  return promise
      .then([]() { return false; },
            [](kj::Exception&& e) { return e.getType() == kj::Exception::Type::FAILED; })
      .wait(waitScope);
}

// Streams doStreamI(1) to doStreamI(streamCount) under flow control, then
// checks the server ran them all, in order, before finishStream. Then
// doStreamJ(0) fails, and so do the calls after it.
int runStreamClient(const char* address) {
  capnp::EzRpcClient rpc(address);
  auto& waitScope = rpc.getWaitScope();
  auto client = rpc.getMain<test::TestStreaming>();
  {
    uint total = 0;
    for (uint i = 1; i <= streamCount; i++) {
      auto req = client.doStreamIRequest();
      req.setI(i);
      req.send().wait(waitScope);
      total += i;
    }
    auto response = client.finishStreamRequest().send().wait(waitScope);
    KJ_ASSERT(response.getTotalI() == total, response.getTotalI(), total);
    KJ_ASSERT(response.getTotalJ() == 0);
    pass("stream");
  }
  {
    auto req = client.doStreamJRequest();
    req.setJ(0);
    // The window may let it go on before the server fails it.
    streamThrows(req.send(), waitScope);
    kj::Promise<capnp::Response<test::TestStreaming::FinishStreamResults>> finish =
        client.finishStreamRequest().send();
    KJ_ASSERT(throws(kj::mv(finish), waitScope));
    auto again = client.doStreamIRequest();
    again.setI(1);
    KJ_ASSERT(streamThrows(again.send(), waitScope));
    pass("stream failure");
  }
  return 0;
}

int runServer(const char* address, kj::Own<capnp::Capability::Server> main) {
  capnp::EzRpcServer server(kj::mv(main), address);
  auto& waitScope = server.getWaitScope();
  uint port = server.getPort().wait(waitScope);
  std::cout << "Listening on port " << port << "..." << std::endl;
  kj::NEVER_DONE.wait(waitScope);
}

}  // namespace

int main(int argc, const char* argv[]) {
  if (argc != 3) {
    std::cerr << "usage: testpeer MODE HOST:PORT" << std::endl;
    return 1;
  }
  int callCount = 0;
  int handleCount = 0;
  auto mode = kj::StringPtr(argv[1]);
  if (mode == "server") {
    return runServer(argv[2], kj::heap<TestMoreStuffImpl>(callCount, handleCount));
  }
  if (mode == "client") return runClient(argv[2]);
  if (mode == "tail-server") return runServer(argv[2], kj::heap<TestTailCallerImpl>(callCount));
  if (mode == "tail-client") return runTailClient(argv[2]);
  if (mode == "pipeline-server") {
    return runServer(argv[2], kj::heap<TestPipelineImpl>(callCount));
  }
  if (mode == "pipeline-client") return runPipelineClient(argv[2]);
  if (mode == "stream-server") return runServer(argv[2], kj::heap<StreamingServer>());
  if (mode == "stream-client") return runStreamClient(argv[2]);
  std::cerr << "usage: testpeer MODE HOST:PORT" << std::endl;
  return 1;
}
