# Siso in a sandboxed derivation, over pynixd's REAPI socket for that build
# (nixidae/nixidae#1599): what a change of the source tree compiles again, what
# an action may read, and that one build slot is enough. No Nix daemon.
# `nix run --file . internal.tests.reapi-session.driver -- --out <abs>`.
{
  vivariumLib,
  package,
  pkgs,
  nix,
  runner,
  siso,
}:
vivariumLib.mkTest {
  name = "pynixd-reapi-session";
  backend = "qemu";
  defaults = vivariumLib.settingsClosure;
  pythonPath = [ ../../reapi/helpers ];
  settings = {
    nix = "${nix}";
    runner = "${runner}";
    python = "${pkgs.python3Minimal}";
    builder = "${../../reapi/siso_builder.py}";
    siso = "${siso}";
    cc = "${pkgs.stdenv.cc}";
  };
  nodes.machine = {
    vivarium.memory = "4096M";
    vivarium.disks = [
      {
        name = "store";
        size = 8192;
      }
    ];
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = pkgs.lib.mkForce [ ];
      sandbox = true;
    };
    environment.systemPackages = [
      package
      pkgs.e2fsprogs
      pkgs.sqlite
    ];
  };
  phases.session = {
    script = ../../reapi/session.py;
    after = [ "boot" ];
    timeout = 1200;
    description = "Siso inside derivations, over a REAPI socket per build";
  };
  phases.random = {
    script = ../../reapi/random_edits.py;
    after = [ "session" ];
    timeout = 1800;
    description = "random edits of random projects compile what a model says";
  };
  phases.collected = {
    script = ../../reapi/collected.py;
    after = [ "random" ];
    timeout = 900;
    description = "pynixd's collector keeps the results that builds use";
  };
}
