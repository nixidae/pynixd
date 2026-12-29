{ pkgs, ... }:
let
  pynixd = import (builtins.fetchTarball "https://github.com/nixidae/pynixd/archive/main.tar.gz") {
    inherit pkgs;
  };
in
{
  services.pynixd = {
    package = pkgs.lib.mkForce pynixd.packages.pynixd-nel;
    settings.rules = {
      plugin.factory = "pynixd_nel:Nel";
      files = [ ./chromium-pool.nix ];
    };
  };
}
