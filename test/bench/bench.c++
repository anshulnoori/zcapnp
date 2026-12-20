// The C++ reference peer of the RPC benchmark, with the same command line
// and output as bench.zig:
//
//   bench-cpp server ADDRESS
//   bench-cpp client ADDRESS latency CALLS
//   bench-cpp client ADDRESS rate DEPTH CALLS
//   bench-cpp client ADDRESS payload BYTES DEPTH CALLS
//
// ADDRESS is HOST:PORT or unix:PATH. It uses EzRpc, the C++ library's
// two-party setup over its own event loop. `--uring` and `--large` are
// accepted and ignored, so one script drives both peers.

#include "bench.capnp.h"
#include <capnp/ez-rpc.h>
#include <kj/debug.h>
#include <kj/vector.h>
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

namespace {

class BenchImpl final : public Bench::Server {
public:
  kj::Promise<void> ping(PingContext context) override {
    context.getResults().setN(context.getParams().getN());
    return kj::READY_NOW;
  }

  kj::Promise<void> push(PushContext context) override {
    context.getResults().setSize(context.getParams().getData().size());
    return kj::READY_NOW;
  }
};

uint64_t nowNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
}

capnp::RemotePromise<Bench::PingResults> pingSend(Bench::Client& bench, uint64_t n) {
  auto request = bench.pingRequest();
  request.setN(n);
  return request.send();
}

void warmUp(Bench::Client& bench, kj::WaitScope& waitScope) {
  for (uint64_t i = 0; i < 1000; i++) {
    KJ_ASSERT(pingSend(bench, i).wait(waitScope).getN() == i);
  }
}

void latency(Bench::Client& bench, kj::WaitScope& waitScope, uint32_t calls) {
  warmUp(bench, waitScope);
  std::vector<uint64_t> samples(calls);
  unsigned __int128 total = 0;
  for (uint32_t i = 0; i < calls; i++) {
    uint64_t start = nowNs();
    KJ_ASSERT(pingSend(bench, i).wait(waitScope).getN() == i);
    samples[i] = nowNs() - start;
    total += samples[i];
  }
  std::sort(samples.begin(), samples.end());
  std::cout << "latency calls=" << calls << " p50_ns=" << samples[calls / 2]
            << " p99_ns=" << samples[uint64_t(calls) * 99 / 100]
            << " mean_ns=" << uint64_t(total / calls) << std::endl;
}

void rate(Bench::Client& bench, kj::WaitScope& waitScope, uint32_t depth, uint32_t calls) {
  KJ_REQUIRE(depth > 0 && calls >= depth);
  warmUp(bench, waitScope);
  std::vector<kj::Maybe<capnp::RemotePromise<Bench::PingResults>>> window(depth);
  uint64_t start = nowNs();
  for (uint64_t i = 0; i < calls; i++) {
    auto& slot = window[i % depth];
    if (i >= depth) {
      KJ_ASSERT(KJ_ASSERT_NONNULL(slot).wait(waitScope).getN() == i - depth);
    }
    slot = pingSend(bench, i);
  }
  for (uint64_t i = calls - depth; i < calls; i++) {
    KJ_ASSERT(KJ_ASSERT_NONNULL(window[i % depth]).wait(waitScope).getN() == i);
  }
  uint64_t elapsed = nowNs() - start;
  std::cout << "rate depth=" << depth << " calls=" << calls
            << " calls_per_s=" << uint64_t(calls) * 1000000000ull / elapsed << std::endl;
}

void payload(Bench::Client& bench, kj::WaitScope& waitScope, uint32_t bytes, uint32_t depth,
             uint32_t calls) {
  KJ_REQUIRE(depth > 0 && calls >= depth);
  std::vector<kj::byte> data(bytes);
  for (uint32_t i = 0; i < bytes; i++) data[i] = kj::byte(i);
  warmUp(bench, waitScope);
  std::vector<kj::Maybe<capnp::RemotePromise<Bench::PushResults>>> window(depth);
  uint64_t start = nowNs();
  for (uint64_t i = 0; i < calls; i++) {
    auto& slot = window[i % depth];
    if (i >= depth) KJ_ASSERT(KJ_ASSERT_NONNULL(slot).wait(waitScope).getSize() == bytes);
    auto request = bench.pushRequest();
    request.setData(kj::arrayPtr(data.data(), data.size()));
    slot = request.send();
  }
  for (uint64_t i = calls - depth; i < calls; i++) {
    KJ_ASSERT(KJ_ASSERT_NONNULL(window[i % depth]).wait(waitScope).getSize() == bytes);
  }
  uint64_t elapsed = nowNs() - start;
  std::cout << "payload bytes=" << bytes << " depth=" << depth << " calls=" << calls
            << " mib_per_s=" << uint64_t(bytes) * calls * 1000000000ull / elapsed / (1024 * 1024)
            << std::endl;
}

int usage() {
  std::cerr << "usage: see the comment at the top of test/bench/bench.c++" << std::endl;
  return 1;
}

}  // namespace

int main(int argc, const char* argv[]) {
  std::vector<std::string> args;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if (a == "--uring" || a == "--large") continue;
    args.push_back(a);
  }
  if (args.size() < 2) return usage();
  // Large payloads: lift the default 64 MiB traversal limit's per-message
  // reading cost out of the way, as the Zig peer's limit is per message too.
  capnp::ReaderOptions readerOptions;
  readerOptions.traversalLimitInWords = 1ull << 30;
  if (args[0] == "server") {
    capnp::EzRpcServer server(kj::heap<BenchImpl>(), args[1], 0, readerOptions);
    auto& waitScope = server.getWaitScope();
    uint port = server.getPort().wait(waitScope);
    if (port == 0) {
      std::cout << "Listening..." << std::endl;
    } else {
      std::cout << "Listening on port " << port << "..." << std::endl;
    }
    kj::NEVER_DONE.wait(waitScope);
  }
  if (args[0] != "client" || args.size() < 4) return usage();
  capnp::EzRpcClient client(args[1], 0, readerOptions);
  auto& waitScope = client.getWaitScope();
  Bench::Client bench = client.getMain<Bench>();
  auto n = [&](size_t i) { return uint32_t(std::stoul(args[i])); };
  if (args[2] == "latency") {
    latency(bench, waitScope, n(3));
  } else if (args[2] == "rate" && args.size() == 5) {
    rate(bench, waitScope, n(3), n(4));
  } else if (args[2] == "payload" && args.size() == 6) {
    payload(bench, waitScope, n(3), n(4), n(5));
  } else {
    return usage();
  }
  return 0;
}
