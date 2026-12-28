# What builds take from work outside their pod, and what each moving limit changes: nixidae/nixidae#1544.
#
# A QEMU guest, never a container: a build takes the memory, the cores and the disk of its kernel.
# `tests/benchmark/best_effort.py` measures one case. A phase fails when a case without its limit does not hurt the
# other work, or when one with it does.
# `nix run --file . internal.tests.best-effort.driver -- --out <abs>`.
{
  vivariumLib,
  src,
  devEnv,
  pkgs,
}:

vivariumLib.mkTest {
  name = "pynixd-best-effort";
  backend = "qemu";

  defaults = vivariumLib.settingsClosure;
  settings.src = "${src}";

  nodes.machine = {
    vivarium.memory = "4096M";
    vivarium.cpus = 4;
    # The `disk` phase measures etcd's `fdatasync`.
    vivarium.diskFlush = true;
    vivarium.disks = [
      {
        name = "data";
        size = 6144;
      }
      {
        name = "swap";
        size = 2048;
      }
    ];
    environment.systemPackages = [
      devEnv
      pkgs.cryptsetup
      pkgs.e2fsprogs
      pkgs.lvm2
      pkgs.util-linux
      pkgs.xfsprogs
    ];
  };

  phases =
    let
      script = ../../benchmark/best_effort_phase.py;
    in
    {
      cpu = {
        inherit script;
        after = [ "boot" ];
        description = "builds beside a pod and a service that want every core";
      };
      memory = {
        inherit script;
        after = [ "cpu" ];
        description = "builds that take memory, tmpfs and page cache beside an idle service, with swap, and a service that grows";
      };
      disk = {
        inherit script;
        after = [ "boot" ];
        description = "a build that writes beside etcd's log, on a disk with no I/O scheduler";
      };
      luks = {
        inherit script;
        after = [ "disk" ];
        description = "the same with two LVM volumes on LUKS on that disk";
      };
    };
}
