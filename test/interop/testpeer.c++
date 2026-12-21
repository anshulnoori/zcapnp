// A C++ peer for live interop beyond the calculator: it serves, or calls,
// the reference implementation's TestMoreStuffImpl from test-util.c++, as
// rpc-test.c++ does.
//
//   testpeer server 127.0.0.1:0   prints "Listening on port N..."
//   testpeer client 127.0.0.1:N   prints PASS for each scenario
//
// The client's scenarios are ports of rpc-test.c++ cases that a TestMoreStuff
// bootstrap can carry; test/interop/testpeer.zig runs the same ones.

#include <capnp/ez-rpc.h>
#include <kj/debug.h>
#include <iostream>
#include "test-util.h"

namespace {

using capnp::_::TestCallOrderImpl;
using capnp::_::TestInterfaceImpl;
using capnp::_::TestMoreStuffImpl;
namespace test = capnp::_::test;

capnp::RemotePromise<test::TestCallOrder::GetCallSequenceResults> getCallSequence(
    test::TestCallOrder::Client& client, uint expected) {
  auto req = client.getCallSequenceRequest();
  req.setExpected(expected);
  return req.send();
}

template <typename T>
bool throws(kj::Promise<T>&& promise, kj::WaitScope& waitScope) {
  return promise.then([](T&&) { return false; }, [](kj::Exception&&) { return true; })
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

int runServer(const char* address) {
  int callCount = 0;
  int handleCount = 0;
  capnp::EzRpcServer server(kj::heap<TestMoreStuffImpl>(callCount, handleCount), address);
  auto& waitScope = server.getWaitScope();
  uint port = server.getPort().wait(waitScope);
  std::cout << "Listening on port " << port << "..." << std::endl;
  kj::NEVER_DONE.wait(waitScope);
}

}  // namespace

int main(int argc, const char* argv[]) {
  if (argc != 3) {
    std::cerr << "usage: testpeer (server|client) HOST:PORT" << std::endl;
    return 1;
  }
  if (kj::StringPtr(argv[1]) == "server") return runServer(argv[2]);
  if (kj::StringPtr(argv[1]) == "client") return runClient(argv[2]);
  std::cerr << "usage: testpeer (server|client) HOST:PORT" << std::endl;
  return 1;
}
