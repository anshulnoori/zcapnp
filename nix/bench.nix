{inputs, ...}: {
  perSystem = {
    config,
    lib,
    pkgs,
    system,
    ...
  }: {
    # The C++ peer of the RPC benchmark in test/bench, built -O2 against
    # nixpkgs' capnproto, as its own samples are.
    packages.bench-cpp = pkgs.stdenv.mkDerivation {
      pname = "zcapnp-bench-cpp";
      inherit (pkgs.capnproto) version;
      src = ../test/bench;
      nativeBuildInputs = [pkgs.capnproto pkgs.pkg-config];
      buildInputs = [pkgs.capnproto];
      buildPhase = ''
        capnp compile -oc++ bench.capnp
        $CXX -std=c++20 -O2 bench.c++ bench.capnp.c++ -o bench-cpp \
          $(pkg-config --cflags --libs capnp-rpc)
      '';
      installPhase = "install -Dm755 bench-cpp -t $out/bin";
    };

    # Everything test/bench/run.sh needs. perf and strace are Linux-only, so
    # on other systems the shell can build the peers but not measure them.
    devShells.bench = pkgs.mkShellNoCC {
      packages =
        [
          inputs.zig.packages.${system}."0.17.1"
          pkgs.capnproto
          config.packages.bench-cpp
          pkgs.procps
          pkgs.bc
          pkgs.util-linux
          pkgs.gawk
        ]
        ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [pkgs.perf pkgs.strace];
    };
  };
}
