# Whether page cache gives way in time for a build that grows fast: nixidae/nixidae#2522.
#
# A QEMU guest, never a container: a build takes the memory of its kernel.
# `tests/benchmark/free_ahead.py` measures one case.
# `nix run --file . internal.tests.free-ahead.driver -- --out <abs>`.
{
  vivariumLib,
  src,
  devEnv,
  pkgs,
}:

vivariumLib.mkTest {
  name = "pynixd-free-ahead";
  backend = "qemu";

  defaults = vivariumLib.settingsClosure;
  settings.src = "${src}";

  nodes.machine = {
    # A pause is some seconds whatever the machine's size, so the floor must last longer than a short one.
    vivarium.memory = "10240M";
    vivarium.cpus = 4;
    vivarium.disks = [
      {
        name = "data";
        size = 8192;
      }
    ];
    environment.systemPackages = [
      devEnv
      pkgs.e2fsprogs
      pkgs.util-linux
    ];
  };

  phases.ahead = {
    script = ../../benchmark/free_ahead_phase.py;
    after = [ "boot" ];
    description = "a build that grows beside page cache: unused, in use, and read below a limit of its own";
  };
}
