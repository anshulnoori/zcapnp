@0xb1f0c6a5e2d94a17;

# The RPC soak test's one interface.
interface Soak {
  ping @0 (n :UInt64) -> (n :UInt64);
  # Returns `n`.

  getCap @1 () -> (cap :Soak);
  # Returns a new capability to the same server: for promise pipelining.

  put @2 (data :Data) -> stream;
  # Counts `data`'s bytes: a streaming call with flow control.

  total @3 () -> (bytes :UInt64);
  # The bytes `put` counted on this server, over all connections.
}
