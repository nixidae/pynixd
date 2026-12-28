# nix-daemon, two pynixd and root's own Nix on one store, as several nix-daemon may run on one
# (nixidae/nixidae#2317, #2310).
#
# Each pynixd is in a pid namespace of its own, as in a pod, and both have the same pid there: nothing may tell two
# processes apart by it. `nix run --file . internal.tests.shared-store.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  # `pynixd-a` opens the store first, and `pynixd-b` has one schema step more: it runs the step on a store in use, and
  # `pynixd-a` starts again on the result. By hand, a released pynixd for `pynixd-a`, with this one's schema version:
  # `PYNIXD_OLDER=/nix/store/...-pynixd-0.1.0`, a path of this store.
  olderPath = builtins.getEnv "PYNIXD_OLDER";
  older = if olderPath == "" then package else builtins.storePath olderPath;

  ahead = "${package.venv}/lib/venv/bin/python ${../../shared_store/one_step_ahead.py}";

  pynixd = name: program: settings: {
    description = "pynixd ${name}, one of two on the machine's store";
    # The phase `beside` starts them, one after the other.
    after = [ "nix-daemon.socket" ];
    path = [ pkgs.nix ];
    environment.PYNIXD_CONFIG = pkgs.writeText "pynixd-${name}.json" (
      builtins.toJSON {
        unix_path = "/run/pynixd-${name}/pynixd.sock";
        instance_db = "/var/lib/pynixd-${name}/instance.sqlite";
        ssh_port = null;
        http_port = settings.http_port or null;
        log_level = "INFO";
        # A phase collects when it says so.
        gc_enabled = false;
        # The guest's store is smaller than the 2 GiB floor.
        ranking.min_free_bytes = 0;
        stores.local = {
          type = "local-socket";
          managed = true;
          gc_allow_execute = true;
          gc_max_age = 1;
        }
        # Not for `pynixd-a`: an older pynixd refuses a setting that it does not know.
        // lib.optionalAttrs (settings ? migrate) { inherit (settings) migrate; };
      }
    );
    serviceConfig = {
      Type = "notify";
      # `unshare` is the main process, and pynixd its child.
      NotifyAccess = "all";
      ExecStart = "${lib.getExe' pkgs.util-linux "unshare"} --pid --fork --kill-child --mount-proc ${program} daemon";
      RuntimeDirectory = "pynixd-${name}";
      StateDirectory = "pynixd-${name}";
      Delegate = true;
    };
  };

  phases = [
    "beside"
    "stepped"
    "together"
    "churn"
    "killed"
    "optimised"
    "min-free"
    "asked"
  ];
in
vivariumLib.mkTest {
  name = "pynixd-shared-store";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../handover
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    older = olderPath;
    inherit (pkgs.stdenv.hostPlatform) system;
  };

  phases = lib.listToAttrs (
    lib.imap0 (
      index: name:
      lib.nameValuePair name {
        script = ../../shared_store/check.py;
        after = [ (if index == 0 then "boot" else lib.elemAt phases (index - 1)) ];
      }
    ) phases
  );

  nodes.machine = {
    vivarium.memory = "1536M";
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
    # The two sockets let every user in; the phases build as one.
    nix.settings = {
      experimental-features = [ "nix-command" ];
      # Every path that any of the four adds is linked into `.links` while others sweep it. Not a pass over the whole
      # store: the guest's overlay refuses, to Nix too, a rename over a file of its lower layer.
      auto-optimise-store = true;
      substituters = lib.mkForce [ ];
    };
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    environment.systemPackages = [
      package
      # Rooted by the system: every build here runs busybox.
      pkgs.busybox
      pkgs.sqlite
      pkgs.curl
    ];
    systemd.services.pynixd-a = pynixd "a" "${older}/bin/pynixd" { };
    # As a builder on the host's store: it leaves each step that `pynixd-a` cannot ignore to `pynixd-a`.
    systemd.services.pynixd-b = pynixd "b" ahead {
      migrate = false;
      http_port = 8080;
    };
  };
}
