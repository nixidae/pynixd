# What pynixd's REAPI server costs per action (nixidae/nixidae#1599), in a QEMU
# guest with no Nix daemon. The actions are a Chromium build's, recorded on the
# host by `tests/benchmark/reapi_record.py`: Siso and the 21 GB tree stay out.
# `REAPI_RECORD=<dir> REAPI_TOOLCHAIN=<store path> nix run --impure --file .
# internal.tests.reapi.driver -- --out <abs>`. Not a gate.
{
  vivariumLib,
  src,
  package,
  pkgs,
  nix,
  runner,
}:
let
  record = builtins.path {
    name = "reapi-record";
    path = builtins.getEnv "REAPI_RECORD";
  };
  toolchain = builtins.storePath (builtins.getEnv "REAPI_TOOLCHAIN");
in
vivariumLib.mkTest {
  name = "pynixd-reapi";
  backend = "qemu";
  defaults = vivariumLib.settingsClosure;
  settings = {
    src = "${src}";
    nix = "${nix}";
    runner = "${runner}";
    record = "${record}";
    toolchain = "${toolchain}";
    python = "${package.venv}/lib/venv/bin/python";
    # In the toolchain's closure already.
    true = builtins.getEnv "REAPI_TRUE";
    # `NAME:JOBS` words, in place of every storm.
    storms = builtins.getEnv "REAPI_STORMS";
  };
  nodes.machine = {
    vivarium.memory = "8192M";
    vivarium.diskFlush = true; # a benchmark's commits wait for the disk, as on a real machine
    vivarium.disks = [
      {
        name = "bench";
        size = 24576;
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
    ];
  };
  phases.replay = {
    script = ../../benchmark/reapi_phase.py;
    after = [ "boot" ];
    timeout = 5400;
    description = "recorded compiles through pynixd's REAPI server";
  };
}
