# A machine that is the only one for its builds takes them however busy it is, up to its build limit.
# nixidae/nixidae#2023.
#
# `shipped` has pynixd's own ranking. `minimum` is the control: the same machine with a minimum score of 0, which
# holds the same builds back. It shows that the load of each phase is enough to tell the two apart.
#
# QEMU, for a processor count of the guest's own: a build limit starts at it, and a UML guest has one processor.
#
# `nix run --file . internal.tests.busy-machine.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  # Fewer than a GitHub runner's four. virtiofsd on the host serves the guest's store, and the busy loops of a guest
  # with every processor starve it: `pynixd state` then took 76 s to start, and 8 s of them ran (nixidae/nixidae#2322).
  cores = 3;
  # A build waits here until the phase opens the gate, so the builds of a burst run at the same time.
  gate = "/run/gate";

  machine = ranking: {
    imports = [ ../../../nix/nixos/default.nix ];
    # The build limit rises only with 2 GiB free (`min_available_memory_mb`); 1536M held it at 1.
    vivarium.memory = "4096M";
    vivarium.cpus = cores;
    services.pynixd = {
      enable = true;
      mode = "replace";
      inherit package;
      settings.ranking = {
        # The guest's store is smaller than the 2 GiB floor.
        min_free_bytes = 0;
      }
      // ranking;
    };
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
      extra-sandbox-paths = [ gate ];
    };
    systemd.tmpfiles.rules = [ "d ${gate} 0755 root root -" ];
    # pynixd adds cache.nixos.org whatever nix.conf says; a refused
    # connection answers at once, a DNS timeout holds each build.
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    environment.systemPackages = [ pkgs.busybox ];
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
  };

  phase = node: script: after: {
    inherit script after;
    nodes = [ node ];
  };
in
vivariumLib.mkTest {
  name = "pynixd-busy-machine";
  backend = "qemu";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../busy_machine
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = pkgs.stdenv.hostPlatform.system;
    # `cloud_helpers.feature_drv` reads it.
    feature = "";
    cores = toString cores;
    inherit gate;
  };

  nodes.shipped = machine { };
  nodes.minimum = machine { min_schedule_score = 0; };

  # One at a time: the load of one guest takes processors from the other on a small host.
  phases.burst = phase "shipped" ../../busy_machine/burst.py [ "boot" ];
  phases.busy = phase "shipped" ../../busy_machine/busy.py [ "burst" ];
  phases.burst-control = phase "minimum" ../../busy_machine/burst_control.py [ "busy" ];
  phases.busy-control = phase "minimum" ../../busy_machine/busy_control.py [ "burst-control" ];
}
