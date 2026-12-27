{ pkgs, ... }:
let
  pynixd = import (builtins.fetchTarball "https://github.com/nixidae/pynixd/archive/main.tar.gz") {
    inherit pkgs;
  };
in
{
  imports = [ pynixd.nixosModules.default ];
  services.pynixd = {
    enable = true;
    package = pynixd.packages.pynixd;
    mode = "replace";
    fallback = true;
  };
}
