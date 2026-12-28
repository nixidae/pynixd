# The machine loses its power while the files of new paths are in memory only: docs/design/unsynced-paths.md.
#
# A QEMU guest, because the store needs a file system of its own that stops as at a power loss: ext4's shutdown drops
# all that is not on the disk, and the next mount finds what a boot would find.
# `nix run --file . internal.tests.power-loss.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  mount = "/mnt/data";
in
vivariumLib.mkTest {
  name = "pynixd-power-loss";
  backend = "qemu";

  pythonPath = [ ../../daemon/helpers ];

  defaults = vivariumLib.settingsClosure;
  settings = { inherit mount; };

  nodes.machine = {
    vivarium.memory = "1536M";
    vivarium.disks = [
      {
        name = "data";
        size = 1024;
      }
    ];
    environment.systemPackages = [
      pkgs.e2fsprogs
      pkgs.sqlite
      pkgs.xfsprogs
    ];
    systemd.services.pynixd-lost = {
      description = "pynixd on a store that loses its power";
      path = [ pkgs.nix ];
      environment.PYNIXD_CONFIG = pkgs.writeText "pynixd-lost.json" (
        builtins.toJSON {
          unix_path = "/run/pynixd-lost/pynixd.sock";
          instance_db = "/var/lib/pynixd-lost/instance.sqlite";
          ssh_port = null;
          http_port = null;
          log_level = "INFO";
          gc_enabled = false;
          stores.local = {
            type = "local-socket";
            store_path = "${mount}/root";
            managed = true;
            sync = "background";
          };
        }
      );
      serviceConfig = {
        Type = "notify";
        ExecStart = "${lib.getExe package} daemon";
        RuntimeDirectory = "pynixd-lost";
        StateDirectory = "pynixd-lost";
        Delegate = true;
      };
    };
  };

  phases.lost = {
    script = ../../power_loss/check.py;
    after = [ "boot" ];
    description = "a start after a power loss drops the damaged paths, and keeps the others";
  };
}
