{ pkgs, ... }:
let
  pynixd = import (builtins.fetchTarball "https://github.com/nixidae/pynixd/archive/main.tar.gz") {
    inherit pkgs;
  };
in
{
  services.pynixd = {
    package = pkgs.lib.mkForce pynixd.packages.pynixd-nel;
    settings.provisioning.route_plugin.factory = "pynixd_nel:open_rules";
  };
}
