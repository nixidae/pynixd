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
  # `onServer`: the machine's own store has its database on a PostgreSQL server, and no Nix can open it itself.
  # `owned`: pynixd serves the store and builds for it, with no daemon.
  inherit (common.localStoreOf cfg) onServer owned;
  # nix-daemon behind pynixd: for a relay alone.
  upstream = replace && !owned;
  nixPackage = config.nix.package.out;
  daemon = config.systemd.services.nix-daemon;

  # Nix's own daemon beside a pynixd that manages the store, for when pynixd fails: nothing starts it.
  # Not for a store on a PostgreSQL server, which no Nix can open.
  standby = replace && owned && !onServer;

  # Nix's own unit under the name the socket of the same name activates; see
  # `replace` below. The settings NixOS adds come over as overrides.
  renamedUnit =
    name:
    pkgs.runCommand "${name}-unit" { } ''
      mkdir -p $out/lib/systemd/system
      cp ${nixPackage}/lib/systemd/system/nix-daemon.service \
        $out/lib/systemd/system/${name}.service
    '';
  # Nix's socket unit, on the path beside pynixd's.
  renamedSocket = {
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
  # PATH is made from `path` again where this is used.
  daemonEnvironment = removeAttrs daemon.environment [ "PATH" ];

  # A cache on this machine can be pynixd's own HTTP server, and a substituter that fails or hangs fails the build.
  # `fallback = true` in the unit does not help: the client's value replaces it (Nix's `ClientSettings::apply`).
  onLoopback = url: builtins.match "https?://(localhost|127\\.[0-9.]+|\\[::1])([:/?].*)?" url != null;
  hostSubstituters = lib.concatMap (name: lib.toList (config.nix.settings.${name} or [ ])) [
    "substituters"
    "extra-substituters"
  ];
  # The caches that pynixd reads for its clients, which then need name none but pynixd.
  pynixdSubstituters = lib.catAttrs "url" (
    lib.filter (store: store.type or null == "http-binary-cache") (lib.attrValues cfg.settings.stores)
  );
  standbySubstituters =
    let
      reachable = lib.unique (lib.filter (url: !onLoopback url) (hostSubstituters ++ pynixdSubstituters));
    in
    # Every cache was pynixd: without one, an emergency starts with a compiler from source.
    if reachable == [ ] && hostSubstituters != [ ] then [ "https://cache.nixos.org" ] else reachable;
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

    fallbackSubstituters = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = standbySubstituters;
      defaultText = lib.literalExpression "config.nix.settings.substituters ++ [ /* the caches in settings.stores */ ]";
      description = ''
        The substituters of `nix-daemon-fallback.service`, Nix's own daemon
        beside a store that pynixd manages. Nothing starts it: an operator
        does, when pynixd fails, with

            systemctl start nix-daemon-fallback.socket

        It must not read pynixd's own HTTP cache, which fails with pynixd. So
        the default leaves out each cache on localhost, and is
        `https://cache.nixos.org` when no other cache is left.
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
      (common.decidedAssertion cfg)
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
      `replace`: Nix's own two units are masked. Behind a relay, nix-daemon
      listens under other unit names (`upstream`).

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
    systemd.packages =
      lib.optional upstream (renamedUnit "nix-daemon-upstream")
      ++ lib.optional standby (renamedUnit "nix-daemon-fallback");
    systemd.sockets.nix-daemon-upstream = lib.mkIf upstream (
      renamedSocket
      // {
        wantedBy = [ "sockets.target" ];
        before = [ "multi-user.target" ];
      }
    );
    systemd.services.nix-daemon-upstream = lib.mkIf upstream {
      inherit (daemon)
        path
        serviceConfig
        restartTriggers
        stopIfChanged
        ;
      environment = daemonEnvironment;
    };
    /*
      An operator starts the socket when pynixd fails or hangs, and stops it
      after. Nothing else may start it, and pynixd must never require it: a
      switch that removes a required unit stops pynixd with its builds.

      Not under the relay's names: a switch from the relay leaves a socket
      unit that it finds under the same name running (see above).
    */
    systemd.sockets.nix-daemon-fallback = lib.mkIf standby (
      lib.recursiveUpdate renamedSocket {
        description = "Nix's own daemon, for when pynixd fails (started by hand)";
        # A dead file makes a script that tests for the socket fail with "Connection refused".
        socketConfig.RemoveOnStop = true;
      }
    );
    systemd.services.nix-daemon-fallback = lib.mkIf standby {
      inherit (daemon) path serviceConfig;
      environment = daemonEnvironment // {
        # systemd reads `%` as a specifier.
        NIX_CONFIG = "substituters = ${
          lib.replaceStrings [ "%" ] [ "%%" ] (toString cfg.fallbackSubstituters)
        }";
      };
      # A stopped socket leaves its service up. With `KillMode=process`, a build that runs still ends by itself.
      partOf = [ "nix-daemon-fallback.socket" ];
      # A switch leaves the daemon that an operator uses alone.
      restartIfChanged = false;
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
    systemd.sockets.nix-roots-daemon.wantedBy = lib.mkIf (config.nix.daemonUser != "root") (
      lib.optional upstream "nix-daemon-upstream.service"
      ++ lib.optional standby "nix-daemon-fallback.service"
    );

    environment.etc."pynixd/pynixd.json".source = configFile;

    /*
      A store whose database is on PostgreSQL has no `db.sqlite` that Nix can
      open, so root's Nix (`nix path-info`, `nixos-rebuild` through sudo) goes
      to pynixd as every other user's does. `store` in nix.conf, not
      `NIX_REMOTE`: sudo drops the variable. docs/design/database-move.md.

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
      # Never the upstream socket of a managed store: a switch that removes a unit
      # stops it before systemd reads the new units, and that stops every
      # running unit that requires it, with its builds.
      after =
        if replace then
          [ "pynixd.socket" ] ++ lib.optional upstream "nix-daemon-upstream.socket"
        else
          [
            "nix-daemon.socket"
            "nix-daemon.service"
          ];
      requires = lib.mkIf replace (
        [ "pynixd.socket" ] ++ lib.optional upstream "nix-daemon-upstream.socket"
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
      # The others pack the trees of `impure-cache` for its `bucket`.
      path = [
        config.nix.package
        pkgs.curl
        pkgs.gnutar
        pkgs.zstd
      ];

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
