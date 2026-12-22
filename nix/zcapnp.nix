{inputs, ...}: {
  perSystem = {
    config,
    lib,
    pkgs,
    system,
    ...
  }: let
    zig = inputs.zig.packages.${system}."0.17.1";
    src = lib.fileset.toSource {
      root = ../.;
      fileset = lib.fileset.unions [../src ../test];
    };
    zigBuild = name: args:
      pkgs.stdenvNoCC.mkDerivation {
        inherit name src;
        nativeBuildInputs = [zig];
        buildPhase = ''
          export ZIG_GLOBAL_CACHE_DIR=$TMPDIR/zig-cache
          zig build-exe ${args}
        '';
        installPhase = ''
          install -Dm755 capnpc-zig "$out/bin/capnpc-zig"
        '';
        meta.mainProgram = "capnpc-zig";
      };
  in {
    packages = {
      default = zigBuild "capnpc-zig" "-OReleaseSafe --dep capnp -Mcapnpc-zig=src/capnpc-zig/main.zig -Mcapnp=src/capnp.zig";
    };

    checks.zcapnp-test = pkgs.stdenvNoCC.mkDerivation {
      name = "zcapnp-test";
      inherit src;
      nativeBuildInputs = [zig pkgs.capnproto pkgs.file];
      # The sandbox has no /usr/bin/env for zig to find the host's libc
      # by: ThreadSanitizer's test links glibc's, which it runs with.
      TSAN_FLAGS =
        lib.optionalString pkgs.stdenv.hostPlatform.isLinux
        "-target ${pkgs.stdenv.hostPlatform.parsed.cpu.name}-linux-gnu --dynamic-linker ${pkgs.stdenv.cc.bintools.dynamicLinker}";
      buildPhase = ''
        export ZIG_GLOBAL_CACHE_DIR=$TMPDIR/zig-cache ZIG_LOCAL_CACHE_DIR=$TMPDIR/zig-local
        patchShebangs test/run.sh
        test/run.sh
      '';
      installPhase = "touch $out";
    };

    # pre-commit.devShell installs the Git hooks and their tools.
    devShells.default = pkgs.mkShellNoCC {
      inputsFrom = [config.pre-commit.devShell];
      packages = [zig pkgs.capnproto];
    };
  };
}
