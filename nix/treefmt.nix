{ pkgs }:
pkgs.treefmt.withConfig {
  runtimeInputs = [
    pkgs.deadnix
    pkgs.nixfmt-rs
    pkgs.rustfmt
    pkgs.taplo
  ];
  settings.formatter = {
    deadnix = {
      command = "deadnix";
      options = [
        "--edit"
      ];
      includes = [ "*.nix" ];
    };
    nixfmt = {
      command = "nixfmt";
      includes = [ "*.nix" ];
    };
    rustfmt = {
      command = "rustfmt";
      options = [
        "--config"
        "skip_children=true"
        "--edition"
        "2024"
      ];
      includes = [ "*.rs" ];
    };
    taplo = {
      command = "taplo";
      options = [
        "format"
      ];
      includes = [ "*.toml" ];
    };
  };
}
