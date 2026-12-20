{inputs, ...}: {
  perSystem = {
    config,
    lib,
    system,
    ...
  }: {
    treefmt = {
      flakeCheck = false;
      programs = {
        alejandra.enable = true;
        shfmt = {
          enable = true;
          indent_size = 2;
          simplify = true;
        };
      };
      settings.formatter.zig = {
        command = lib.getExe inputs.zig.packages.${system}."0.17.1";
        options = ["fmt"];
        includes = ["*.zig"];
      };
    };

    checks.treefmt = (config.treefmt.build.check config.treefmt.projectRoot).overrideAttrs {
      GIT_CONFIG_NOSYSTEM = "1";
      GIT_CONFIG_COUNT = "1";
      GIT_CONFIG_KEY_0 = "core.hooksPath";
      GIT_CONFIG_VALUE_0 = "/dev/null";
      PRE_COMMIT_ALLOW_NO_CONFIG = "1";
    };
  };
}
