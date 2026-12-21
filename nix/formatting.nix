{inputs, ...}: {
  perSystem = {
    lib,
    system,
    ...
  }: {
    treefmt.settings.formatter.zig = {
      command = lib.getExe inputs.zig.packages.${system}."0.17.1";
      options = ["fmt"];
      includes = ["*.zig"];
    };
  };
}
