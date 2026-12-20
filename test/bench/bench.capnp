@0xd6a5d4a9a8c4f3e1;

# The RPC benchmark's one interface, shared by the Zig and C++ peers.
interface Bench {
  ping @0 (n :UInt64) -> (n :UInt64);
  # Returns `n`: a small call for latency and call rate.

  push @1 (data :Data) -> (size :UInt64);
  # Returns the size of `data`: a large call for throughput.
}
