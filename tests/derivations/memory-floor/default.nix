# Which cgroup mechanism ends a memory-eating build before its machine stalls: nixidae/nixidae#1544.
#
# A QEMU guest, never a container: the eater takes all the memory its kernel has.
# `tests/benchmark/memory_floor.py` does the measuring. Not a gate on speed: a phase fails when the
# control does not hurt the machine, or when `floor-max` does.
# `nix run --file . internal.tests.memory-floor.driver -- --out <abs>`.
{
  vivariumLib,
  pkgs,
}:

vivariumLib.mkTest {
  name = "pynixd-memory-floor";
  backend = "qemu";

  defaults = vivariumLib.settingsClosure;
  settings.script = "${../../benchmark/memory_floor.py}";

  nodes.machine = {
    vivarium.memory = "6144M";
    vivarium.disks = [
      {
        name = "data";
        size = 4096;
      }
      {
        name = "swap";
        size = 4096;
      }
    ];
    environment.systemPackages = [
      pkgs.python3
      pkgs.e2fsprogs
    ];
  };

  phases =
    let
      script = ../../benchmark/memory_floor_phase.py;
    in
    {
      noswap = {
        inherit script;
        after = [ "boot" ];
        description = "each variant against an eater and a growing neighbour, without swap";
      };
      swap = {
        inherit script;
        after = [ "noswap" ];
        description = "the same with 4 GiB of swap on the machine";
      };
    };
}
