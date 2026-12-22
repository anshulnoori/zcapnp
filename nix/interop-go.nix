{inputs, ...}: {
  perSystem = {
    lib,
    pkgs,
    system,
    ...
  }: let
    zig = inputs.zig.packages.${system}."0.17.1";
    inherit (pkgs) capnproto;

    # The Go peers in test/interop/go, built on go-capnp
    # (capnproto.org/go/capnp/v3), for live interop with the Zig ones. Their
    # bindings come from the shared schemas, through go-capnp's capnpc-go, at
    # build time: see test/interop/go/gen.sh.
    interop-go = pkgs.buildGoModule {
      pname = "zcapnp-interop-go-peers";
      version = "0";
      src = lib.fileset.toSource {
        root = ../.;
        fileset = lib.fileset.unions [
          ../test/interop/go
          ../test/interop/calculator.capnp
          ../test/conformance/test.capnp
          ../test/conformance/testdata
        ];
      };
      modRoot = "test/interop/go";
      # The module imports the packages gen.sh generates, which `go mod
      # vendor` would look for, so the modules are fetched whole instead.
      proxyVendor = true;
      vendorHash = "sha256-p/LbEMTdzerTXwBjzDywaayMXysexnH3Agqd0oroQX0=";
      subPackages = ["calculator" "testpeer" "serial"];
      nativeBuildInputs = [capnproto];
      preBuild = ''
        patchShebangs gen.sh
        ./gen.sh
      '';
      # Fetching the modules needs no bindings.
      overrideModAttrs = _: _: {preBuild = "";};
    };

    src = lib.fileset.toSource {
      root = ../.;
      fileset = lib.fileset.unions [../src ../test];
    };
  in {
    packages = {inherit interop-go;};

    # Runs the Go peers against the Zig ones over loopback TCP, each way,
    # with the Zig side on both of its drivers, and checks each side reads
    # the message the other wrote.
    checks.zcapnp-interop-go = pkgs.stdenvNoCC.mkDerivation {
      name = "zcapnp-interop-go";
      inherit src;
      nativeBuildInputs = [zig capnproto];
      buildPhase = ''
        export ZIG_GLOBAL_CACHE_DIR=$TMPDIR/zig-cache ZIG_LOCAL_CACHE_DIR=$TMPDIR/zig-local
        patchShebangs test/interop/go.sh
        test/interop/go.sh ${interop-go}/bin
      '';
      installPhase = "touch $out";
    };
  };
}
