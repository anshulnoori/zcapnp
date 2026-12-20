{lib, ...}: {
  perSystem = {
    config,
    pkgs,
    ...
  }: let
    branchNameCheck = pkgs.writeShellApplication {
      name = "check-branch-name";
      runtimeInputs = [pkgs.gitMinimal];
      text = builtins.readFile ./check-branch-name.sh;
    };
    gitleaksStaged = pkgs.writeShellApplication {
      name = "gitleaks-staged";
      runtimeInputs = [pkgs.gitleaks pkgs.gitMinimal];
      text = "exec gitleaks git --staged --redact=100 --no-banner --no-color";
    };
  in {
    pre-commit.check.enable = false;
    pre-commit.settings.hooks = {
      commitizen = {
        enable = true;
        package = pkgs.commitizen;
        entry = "${lib.getExe pkgs.commitizen} check --allow-abort --allowed-prefixes Merge Revert --commit-msg-file";
        stages = ["commit-msg"];
      };
      branch-name = {
        enable = true;
        name = "branch name";
        entry = lib.getExe branchNameCheck;
        pass_filenames = false;
        always_run = true;
        stages = ["pre-push"];
      };
      treefmt = {
        enable = true;
        stages = ["pre-commit"];
      };
      statix = {
        enable = true;
        stages = ["pre-commit"];
      };
      deadnix = {
        enable = true;
        stages = ["pre-commit"];
      };
      gitleaks = {
        enable = true;
        name = "Gitleaks";
        package = gitleaksStaged;
        entry = lib.getExe gitleaksStaged;
        pass_filenames = false;
        always_run = true;
        stages = ["pre-commit"];
      };
      shellcheck = {
        enable = true;
        files = "^(nix/.*\\.sh|test/run\\.sh)$";
        stages = ["pre-commit"];
      };
      nix-flake-eval = {
        enable = true;
        name = "Nix flake evaluation";
        entry = "nix flake check --no-build .";
        pass_filenames = false;
        always_run = true;
        stages = ["pre-push"];
      };
    };

    checks.pre-commit = config.pre-commit.settings.run.overrideAttrs {
      GIT_CONFIG_NOSYSTEM = "1";
    };

    devShells.default = pkgs.mkShellNoCC {
      inputsFrom = [config.devShells.zcapnp];
      packages = config.pre-commit.settings.enabledPackages ++ [pkgs.pre-commit];
      shellHook = config.pre-commit.installationScript;
    };
  };
}
