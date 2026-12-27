{
  config,
  pkgs,
  lib,
  ...
}:

let
  cfg = config.services.pynixd;

  # The option block and the settings defaults are shared with the darwin
  # module. `../common.nix` says why, and holds the reason `package` has no
  # default.
  common = import ../common.nix { inherit lib pkgs; };

  configFile = common.configFileFor { inherit (cfg) package settings; };

  replace = cfg.mode == "replace";
  # The machine's own store has its database on a PostgreSQL server: no Nix can open it itself. A store under
  # another root (tests.ha-build-pods: /var/lib/pynixd-ha) leaves the machine's store to Nix.
  local = cfg.settings.stores.local or { };
  machineStore = (local.store_path or "/") == "/" && (local.store_dir or null) == null;
  onServer = (local.postgres or null) != null && machineStore;
  # `LocalSocketStoreSpec.owned`: pynixd serves the store and builds for it, with no daemon.
  managed = local.managed or null;
  owned = if managed == null then !machineStore else managed;
  nixPackage = config.nix.package.out;
  daemon = config.systemd.services.nix-daemon;

  # Nix's own unit under the name the upstream socket activates; see
  # `replace` below. The settings NixOS adds come over as overrides.
  upstreamUnit = pkgs.runCommand "nix-daemon-upstream-unit" { } ''
    mkdir -p $out/lib/systemd/system
    cp ${nixPackage}/lib/systemd/system/nix-daemon.service \
      $out/lib/systemd/system/nix-daemon-upstream.service
  '';
in
{
  options.services.pynixd = common.options // {
    fallback = lib.mkOption {
      type = lib.types.bool;
      default = false;
      description = ''
        Add the specialisation `nix-daemon`: this system with pynixd off, and
        Nix's own daemon on the machine's socket. It is in the system's
        closure, so it needs no build and no daemon to switch to:

            /run/current-system/specialisation/nix-daemon/bin/switch-to-configuration test

        `test` keeps the boot entry; the next boot is the system with
        pynixd again. The boot menu lists it too. Nix reads a store that
        pynixd wrote, daemonless too: pynixd keeps Nix's tables as Nix
        writes them, and adds only its own `Pynixd*` tables, which Nix never
        reads (`pynixd_store/db_migrations.py`).

        Off by default: a specialisation evaluates the system a second time.
      '';
    };
  };

  # One `mkIf`, and not a `mkMerge` with a branch outside it.
  # `environment.systemPackages` sat in a second element of that merge, so
  # importing this module installed pynixd on every system that read it,
  # whether or not the service was enabled. A module that does something when
  # it is disabled is a module that cannot be imported and left alone.
  config = lib.mkIf cfg.enable {
    # `store = daemon` below reaches every Nix on the machine. In `beside`
    # nix-daemon.service reads it too, and connects to its own socket.
    assertions = [
      {
        assertion = replace || !onServer;
        message = ''services.pynixd: the machine's store has its database on PostgreSQL (settings.stores.local.postgres), so it needs mode = "replace". In "beside", nix-daemon reads store = daemon and connects to itself.'';
      }
    ];
    services.pynixd.settings = common.settingsDefaultsFor cfg // {
      # `pynixd handover`, the reload below, takes the listeners through it.
      handover_path = lib.mkDefault "/run/pynixd/handover.sock";
      # A relay builds nothing itself: every build runs in the daemon's unit,
      # whose memory limit bounds the builds (nixidae/nixidae#1568). For a store
      # that pynixd serves, pynixd knows the cgroup of its own builds. A null and
      # not an `mkIf`: the condition would read the settings that it is a part of.
      pressure.build_cgroup = lib.mkDefault (
        if owned then
          null
        else
          "/sys/fs/cgroup/system.slice/${if replace then "nix-daemon-upstream" else "nix-daemon"}.service"
      );
    };

    /*
      `replace`: nix-daemon listens behind pynixd, under other unit names,
      and Nix's own two units are masked.

      Not a changed `ListenStream` on nix-daemon.socket.
      switch-to-configuration never restarts a changed socket
      (switch-to-configuration-ng `main.rs`: "FIXME: do something?"), so the
      socket stayed on the default path and pynixd could not start (#60).
      It does stop a unit that is gone or masked, and starts a new one, in
      either direction.

      Both units, not the socket alone: a socket for a service that is
      already running refuses to start ("Socket service nix-daemon.service
      already active, refusing"), and stopping a socket leaves its service
      up on the old descriptor. Both measured on a `tests.switch` guest.
    */
    systemd.sockets.nix-daemon.enable = lib.mkIf replace false;
    systemd.services.nix-daemon.enable = lib.mkIf replace false;
    systemd.packages = lib.mkIf replace [ upstreamUnit ];
    systemd.sockets.nix-daemon-upstream = lib.mkIf replace {
      wantedBy = [ "sockets.target" ];
      before = [ "multi-user.target" ];
      unitConfig = {
        RequiresMountsFor = "/nix/store";
        ConditionPathIsReadWrite = "/nix/var/nix/daemon-socket";
      };
      listenStreams = [ common.upstreamSocket ];
      # Nix 2.35 takes only a descriptor named `nix-daemon.socket` in
      # LISTEN_FDNAMES (`serveUnixSocket`, `activationName`); under this
      # unit's own name it listened on nothing and every client hung.
      socketConfig.FileDescriptorName = "nix-daemon.socket";
    };
    systemd.services.nix-daemon-upstream = lib.mkIf replace {
      inherit (daemon)
        path
        serviceConfig
        restartTriggers
        stopIfChanged
        ;
      # PATH is made from `path` again here. A local store on PostgreSQL settings: never pynixd (`store` below).
      environment =
        removeAttrs daemon.environment [ "PATH" ]
        // lib.optionalAttrs onServer { NIX_CONFIG = "store = local"; };
    };
    /*
      The default socket is bound in `sockets.target`, before any ordinary
      service, and pynixd takes it over (`inherited_listener`). A client
      that comes before pynixd is ready waits in the backlog. Without it, a
      unit ordered only `After=nix-daemon.socket`, such as home-manager's,
      finds no daemon. Nix then opens the store directly, which a user
      cannot: "opening lock file .../big-lock: Permission denied" (#59).
    */
    systemd.sockets.pynixd = lib.mkIf replace {
      wantedBy = [ "sockets.target" ];
      before = [ "multi-user.target" ];
      listenStreams = [ common.daemonSocket ];
      socketConfig.SocketMode = "0666";
    };

    # Without build users, the roots daemon starts with the daemon.
    systemd.sockets.nix-roots-daemon.wantedBy = lib.mkIf (replace && config.nix.daemonUser != "root") [
      "nix-daemon-upstream.service"
    ];

    environment.etc."pynixd/pynixd.json".source = configFile;

    /*
      A store whose database is on PostgreSQL has no `db.sqlite` that Nix can
      open, so root's Nix (`nix path-info`, `nixos-rebuild` through sudo) goes
      to pynixd as every other user's does. `store` in nix.conf, not
      `NIX_REMOTE`: sudo drops the variable. Nix's own daemon keeps a local
      store, so it never dials itself. docs/design/database-move.md.

      Not `nix.settings.store`: a machine's `stores.local.system_features` may
      read `nix.settings`, which would then depend on itself.
    */
    nix.extraOptions = lib.mkIf onServer "store = daemon";

    specialisation = lib.mkIf cfg.fallback {
      nix-daemon.configuration.services.pynixd.enable = lib.mkForce false;
    };

    systemd.services.pynixd = {
      description = "pynixd - Python Nix daemon protocol proxy";
      wantedBy = [ "multi-user.target" ];
      # No `wants` on the daemon service: its socket starts it, and a
      # service started on its own takes the socket's path itself (#60).
      # `pynixd.socket` as a requirement, not only through sockets.target:
      # switch-to-configuration starts a new service before a new socket,
      # and the socket of a running service refuses to start.
      # The upstream socket for a relay alone: a switch that removes a unit
      # stops it before systemd reads the new units, and that stops every
      # running unit that requires it, with its builds.
      after =
        if replace then
          [ "pynixd.socket" ] ++ lib.optional (!owned) "nix-daemon-upstream.socket"
        else
          [
            "nix-daemon.socket"
            "nix-daemon.service"
          ];
      requires = lib.mkIf replace (
        [ "pynixd.socket" ] ++ lib.optional (!owned) "nix-daemon-upstream.socket"
      );
      # In `replace` mode this is the daemon, so it is up before anything
      # that uses one.
      before = lib.mkIf replace [ "multi-user.target" ];
      restartTriggers = [ configFile ];
      # One restart job, not stop then start: a stop takes `pynixd.socket`
      # down with the service, and the machine's daemon socket refused
      # clients for 4 s of a switch (8 of 14 queries, `tests.handover`).
      # nixpkgs sets the same on nix-daemon, for the same reason; pynixd has
      # no `ExecStop` either.
      stopIfChanged = false;
      /*
        A change reloads: `ExecReload=` comes from the new unit file, after
        switch-to-configuration's daemon-reload, so it runs the new pynixd. That
        one starts beside the old, takes its listeners and the main pid, and the
        old one drains its sessions and builds (docs/design/upgrade-handover.md).
        A running pynixd that cannot hand over is restarted, as without this.
      */
      reloadIfChanged = true;
      # pynixd reads `trusted-users` and `allowed-users` with `nix config
      # show`, from the same Nix as nix-daemon.
      path = [ config.nix.package ];

      serviceConfig = {
        # pynixd says READY=1 once its listeners are bound. `simple` called
        # it active two seconds before the socket existed.
        Type = "notify";
        ExecStart = "${lib.getExe cfg.package} daemon";
        ExecReload = "${lib.getExe cfg.package} handover --unit %n -- ${lib.getExe cfg.package} daemon";
        # The successor, a child of the reload, sends `MAINPID=` itself.
        NotifyAccess = "all";
        User = "root";
        Group = "root";
        RuntimeDirectory = "pynixd";
        RuntimeDirectoryMode = "755";
        Environment = "PYNIXD_CONFIG=${configFile}";
        Restart = "on-failure";
        RestartSec = "5s";
        NoNewPrivileges = true;
        # pynixd makes a cgroup per build below its own, to measure each build
        # (`pynixd_store/builder/cgroup.py`).
        Delegate = true;
      };
    };

    networking.firewall.allowedTCPPorts = lib.mkIf (cfg.metrics.enable && cfg.metrics.openFirewall) [
      cfg.metrics.port
    ];

    environment.systemPackages = [ cfg.package ];
  };
}
