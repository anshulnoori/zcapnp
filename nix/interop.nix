{inputs, ...}: {
  perSystem = {
    lib,
    pkgs,
    system,
    ...
  }: let
    zig = inputs.zig.packages.${system}."0.17.1";
    inherit (pkgs) capnproto;

    # The C++ reference's calculator sample, built from capnproto's own
    # sources, for live interop with the Zig port in test/interop.
    calculator-cpp = pkgs.stdenv.mkDerivation {
      pname = "capnp-calculator-cpp";
      inherit (capnproto) version;
      src = "${capnproto.src}/c++/samples";
      nativeBuildInputs = [capnproto pkgs.pkg-config];
      buildInputs = [capnproto];
      buildPhase = ''
        capnp compile -oc++ calculator.capnp
        flags="-std=c++20 -O2 $(pkg-config --cflags --libs capnp-rpc)"
        for prog in calculator-server calculator-client; do
          $CXX $prog.c++ calculator.capnp.c++ -o $prog $flags
        done
      '';
      installPhase = ''
        install -Dm755 calculator-server calculator-client -t $out/bin
      '';
    };

    # A peer built on the C++ reference's test-util.c++, which serves or
    # calls its TestMoreStuffImpl as rpc-test.c++ does.
    testpeer-cpp = pkgs.stdenv.mkDerivation {
      pname = "zcapnp-testpeer-cpp";
      inherit (capnproto) version;
      src = "${capnproto.src}/c++/src";
      nativeBuildInputs = [capnproto pkgs.pkg-config];
      buildInputs = [capnproto];
      buildPhase = ''
        cp ${../test/interop/testpeer.c++} capnp/testpeer.c++
        capnp compile -I. --src-prefix=. -oc++ capnp/test.capnp
        flags="-std=c++20 -O2 -I. $(pkg-config --cflags --libs capnp-rpc capnp-websocket kj-tls kj-test)"
        $CXX capnp/testpeer.c++ capnp/test-util.c++ capnp/test.capnp.c++ -o testpeer $flags
      '';
      installPhase = "install -Dm755 testpeer -t $out/bin";
    };

    src = lib.fileset.toSource {
      root = ../.;
      fileset = lib.fileset.unions [../src ../test];
    };
  in {
    packages = {inherit calculator-cpp testpeer-cpp;};

    # Runs each client against each server, Zig and C++, over loopback TCP,
    # with the Zig side on both of its drivers.
    checks.zcapnp-interop = pkgs.stdenvNoCC.mkDerivation {
      name = "zcapnp-interop";
      inherit src;
      nativeBuildInputs = [zig capnproto calculator-cpp testpeer-cpp pkgs.openssl];
      buildPhase = ''
        export ZIG_GLOBAL_CACHE_DIR=$TMPDIR/zig-cache ZIG_LOCAL_CACHE_DIR=$TMPDIR/zig-local
        patchShebangs test/interop/run.sh
        test/interop/run.sh ${calculator-cpp}/bin ${testpeer-cpp}/bin
      '';
      installPhase = "touch $out";
    };
  };
}
