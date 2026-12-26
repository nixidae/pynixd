# Each REAPI client, in a sandboxed derivation, on one project: what a change of
# the source runs again (nixidae/nixidae#1599), tests/reapi/clients.
# `nix run --file . internal.tests.reapi-clients.driver -- --out <abs>`.
# `REAPI_CLIENTS="siso recc"` (with --impure) takes those alone.
{
  lib,
  vivariumLib,
  package,
  pkgs,
  nix,
  runner,
  siso,
  reapiProto,
}:
let
  fixtures = {
    inherit lib pkgs siso;
    toolchain = import ../../../nix/reapi/toolchain.nix { inherit lib; };
  };
  clients = import ../../reapi/clients fixtures // import ../../reapi/clients/real.nix fixtures;
  python = pkgs.python3.withPackages (_: [
    reapiProto
    pkgs.python3Packages.anyio
  ]);
  protocol = derivation {
    name = "reapi-protocol";
    inherit (pkgs.stdenv.hostPlatform) system;
    KEPT = "${builtins.toFile "kept" "kept\n"}";
    # Nix gives a builder the base name as its name, and Python does not find its environment with that.
    builder = "${pkgs.bash}/bin/bash";
    args = [
      "-c"
      "RESULT=$out exec ${python}/bin/python3 ${../../reapi/protocol_builder.py}"
    ];
    SHELL_PROGRAM = "${pkgs.bash}/bin/bash";
    TOOLS_PATH = lib.makeBinPath [
      (pkgs.symlinkJoin {
        name = "tools";
        paths = [
          pkgs.coreutils
          pkgs.gnugrep
          pkgs.gnutar
        ];
      })
    ];
    requiredSystemFeatures = [ "reapi" ];
  };
  only = lib.filter (name: name != "") (lib.splitString " " (builtins.getEnv "REAPI_CLIENTS"));
  node = address: {
    vivarium.memory = "6144M";
    vivarium.lan = {
      network = "reapi";
      inherit address;
    };
    vivarium.disks = [
      {
        name = "store";
        size = 16384;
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
      pkgs.diffutils
    ];
  };
  builderKey =
    pkgs.runCommand "reapi-clients-builder-key" { nativeBuildInputs = [ pkgs.openssh ]; }
      ''
        mkdir $out
        ssh-keygen -q -t ed25519 -N "" -C builder -f $out/id_ed25519
      '';
in
vivariumLib.mkTest {
  name = "pynixd-reapi-clients";
  backend = "qemu";
  defaults = vivariumLib.settingsClosure;
  pythonPath = [ ../../reapi/helpers ];
  settings = {
    protocol = "${pkgs.writeText "protocol.json" (builtins.toJSON protocol.drvAttrs)}";
    nix = "${nix}";
    runner = "${runner}";
    builderKey = "${builderKey}/id_ed25519";
    clients = lib.mapAttrs (_: client: {
      inherit (client) outputs;
      arms = map (
        name:
        let
          arm = client.arms.${name};
        in
        {
          inherit name;
          ran = "${arm.ran}";
          drv = "${arm.drv}";
          local = "${arm.local}";
        }
      ) client.order;
    }) (if only == [ ] then clients else lib.getAttrs only clients);
  };
  nodes = {
    machine = node "10.44.3.1/24";
    builder = node "10.44.3.2/24";
  };
  phases.serve = {
    script = ../../reapi/serve.py;
    after = [ "boot" ];
    timeout = 300;
    description = "a daemonless pynixd over a store on a disk of its own";
  };
  phases.protocol = {
    script = ../../reapi/protocol.py;
    after = [ "serve" ];
    timeout = 600;
    description = "what the server does with each field of the protocol";
  };
  phases.clients = {
    script = ../../reapi/clients.py;
    after = [ "protocol" ];
    timeout = 3600;
    description = "what each REAPI client runs again after a change of the source";
  };
  phases.copied = {
    script = ../../reapi/copied.py;
    after = [ "clients" ];
    timeout = 1200;
    description = "another store that got the results runs no action";
  };
  phases.remote = {
    script = ../../reapi/remote.py;
    after = [ "copied" ];
    timeout = 1800;
    description = "the actions of a build run on a builder that serves no REAPI";
  };
}
