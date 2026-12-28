# What a compile costs when a builder runs it (nixidae/nixidae#1599): the REAPI
# server and its store in one QEMU guest, which builds nothing itself, and a
# builder in a second guest that registers over reverse SSH. No Nix daemon.
# `REAPI_RECORD=<dir> REAPI_TOOLCHAIN=<store path> REAPI_TRUE=<program> nix run
# --impure --file . internal.tests.reapi-remote.driver -- --out <abs>`. Not a gate.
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
  # Any value profiles both daemons over null actions, in place of the arms.
  profile = builtins.getEnv "REAPI_PROFILE";

  node =
    {
      address,
      cpus,
      disk,
    }:
    {
      vivarium.memory = "8192M";
      vivarium.diskFlush = true; # a benchmark's commits wait for the disk, as on a real machine
      vivarium.cpus = cpus;
      vivarium.lan = {
        network = "bench";
        inherit address;
      };
      vivarium.disks = [
        {
          name = "bench";
          size = disk;
        }
      ];
      networking.firewall.enable = false;
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = pkgs.lib.mkForce [ ];
        sandbox = true;
      };
      environment.systemPackages = [
        package
        pkgs.e2fsprogs
        pkgs.iproute2
      ]
      ++ pkgs.lib.optionals (profile != "") [
        pkgs.perf
        pkgs.py-spy
      ];
    };
  builderKey = pkgs.runCommand "reapi-remote-builder-key" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C builder -f $out/id_ed25519
  '';
in
vivariumLib.mkTest {
  name = "pynixd-reapi-remote";
  backend = "qemu";
  defaults = vivariumLib.settingsClosure;
  settings = {
    src = "${src}";
    nix = "${nix}";
    runner = "${runner}";
    builderKey = "${builderKey}/id_ed25519";
    record = "${record}";
    toolchain = "${toolchain}";
    python = "${package.venv}/lib/venv/bin/python";
    true = builtins.getEnv "REAPI_TRUE";
    inherit profile;
  };
  # 16 processors on the host that makes the measurements: the two guests do not compete for them.
  nodes.controller = node {
    address = "10.44.2.1/24";
    cpus = 6;
    disk = 24576;
  };
  nodes.builder = node {
    address = "10.44.2.2/24";
    cpus = 8;
    disk = 24576;
  };
  phases.remote = {
    script = ../../benchmark/reapi_remote_phase.py;
    after = [ "boot" ];
    timeout = 7200;
    description = "recorded compiles through pynixd's REAPI server, on a builder";
  };
}
