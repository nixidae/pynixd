# An upgrade of pynixd by `switch-to-configuration` keeps the work in flight.
#
# docs/design/upgrade-handover.md, "Implementation (B)", lists what this
# session checks. `nix run --file . internal.tests.upgrade.driver -- --out <abs>`.
#
# The guest boots configuration A. Each phase switches it to the next
# configuration with a user's build running and checks what happened to it.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  # The same program under another store path: what an upgrade changes.
  pynixdB = pkgs.symlinkJoin {
    name = "pynixd-b";
    paths = [ package ];
    meta.mainProgram = "pynixd";
  };

  # The builder guest's host key. An acceptor that pins no key refuses a builder that is not on loopback.
  builderKey = pkgs.runCommand "upgrade-builder-key" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C upgrade-builder -f $out/id_ed25519
  '';

  # A successor that cannot start: `pynixd handover` works, `pynixd daemon` exits at once.
  pynixdBroken = pkgs.writeShellScriptBin "pynixd" ''
    if [ "$1" = daemon ]; then
      echo "pynixd-broken: refusing to start" >&2
      exit 1
    fi
    exec ${lib.getExe package} "$@"
  '';

  upgrade =
    { config, ... }:
    let
      cfg = config.upgrade;
    in
    {
      imports = [ ../../../nix/nixos/default.nix ];

      options.upgrade = {
        tag = lib.mkOption {
          type = lib.types.str;
          default = "A";
        };
        pynixd = lib.mkOption {
          type = lib.types.package;
          default = package;
        };
        reload = lib.mkOption {
          type = lib.types.bool;
          default = true;
        };
      };

      config = {
        services.pynixd = {
          enable = true;
          mode = "replace";
          package = cfg.pynixd;
          settings = {
            # The guest's store is smaller than the 2 GiB floor.
            ranking.min_free_bytes = 0;
            # The tag changes the settings file, as a configuration change does.
            stall_traceback_path = "/var/lib/pynixd/stall-${cfg.tag}.txt";
            # A keep-alive client holds a connection here across a switch.
            http_port = 8080;
            reverse_acceptor = {
              enabled = true;
              port = acceptorPort;
              authorized_builder_keys = [ "${builderKey}/id_ed25519.pub" ];
            };
          };
        };
        # The control: the same switch, restarting as before the hand-over.
        systemd.services.pynixd.reloadIfChanged = lib.mkIf (!cfg.reload) (lib.mkForce false);
      };
    };

  remoteFeature = "upgrade-remote";
  acceptorPort = 2235;

  phases = [
    "handover"
    "remote"
    "idle"
    "again"
    "refused"
    "rollout"
    "broken"
    "control"
    "stay"
  ];

  # The store pynixd manages itself (`managed = true`), as on dynhetz: two processes serve it during a drain.
  ownedPhases = [
    "owned-handover"
    "owned-idle"
    "owned-policy"
    "owned-stay"
    "owned-queued"
  ];

  # The same phases on a managed store whose database is on PostgreSQL, with no lease: one node, as dynhetz may run.
  # `pg-move` first moves the store NixOS filled from SQLite (docs/design/database-move.md).
  ownedPgPhases = [ "pg-move" ] ++ map (name: "pg-${name}") ownedPhases;

  # dynhetz's cell: `replace`, and pynixd serves the store itself with no daemon.
  ownedNode = {
    imports = [ upgrade ];
    vivarium.memory = "1024M";
    services.pynixd.settings = {
      stores.local.managed = true;
      # As on dynhetz: `owned-policy` runs pynixd's own collection.
      stores.local.gc_allow_execute = true;
      pressure.build_cgroup = "/sys/fs/cgroup/system.slice/pynixd.service";
      # Off: the reverse acceptor is the relay guest's subject. No builder dials this guest.
      reverse_acceptor.enabled = lib.mkForce false;
    };
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
    environment.systemPackages = [
      pkgs.iproute2
      pkgs.procps
      # Rooted by the system: the phases collect garbage, and every build here runs busybox.
      pkgs.busybox
    ];
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
    };
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    vivarium.configurations = {
      # The upstream units go too: the switch stops them with systemd still on the old units, and a
      # pynixd.service that requires one stops with it.
      b = {
        upgrade.tag = "B";
        upgrade.pynixd = pynixdB;
        systemd.sockets.nix-daemon-upstream.enable = false;
        systemd.services.nix-daemon-upstream.enable = false;
      };
      c.upgrade.tag = "C";
      # pynixd's own pass plans a dead path by age only with `gc_max_age` (dynhetz: 86400). A store setting the switch
      # changes: the hand-over must not refuse it as a moved store.
      d = {
        upgrade.tag = "D";
        services.pynixd.settings.stores.local.gc_max_age = 1;
      };
      # `owned-idle` moves its clients a second time.
      c2.upgrade.tag = "C2";
      stay = stays // {
        upgrade.tag = "stay";
      };
      e.upgrade.tag = "E";
      # `owned-queued`: one build slot, so a second build waits at the switch.
      q1 = oneSlot // {
        upgrade.tag = "Q1";
      };
      q2 = oneSlot // {
        upgrade.tag = "Q2";
      };
    };
  };

  oneSlot.services.pynixd.settings = {
    # Two connections leave the local store one build slot and one transfer slot (`ScheduledStore._pool_sizes`).
    stores.local.max_connections = 2;
    # The phase reads `drain_hands_off`.
    log_level = "INFO";
  };

  # The process that keeps its idle clients, as one that predates the move does: the `stay` phases.
  stays.services.pynixd.settings.drain_moves_sessions = false;

  bucketKey = pkgs.runCommand "upgrade-bucket-key" { nativeBuildInputs = [ pkgs.nix ]; } ''
    export NIX_STATE_DIR=$TMPDIR/state NIX_CONF_DIR=$TMPDIR
    nix --extra-experimental-features nix-command key generate-secret --key-name upgrade-bucket > $out
  '';

  # A bucket store with no lease, whose two processes share path locks during the hand-over (nixidae/nixidae#2154):
  # on SQLite, or with `postgres` on a local server.
  bucketNode = postgres: {
    imports = [ upgrade ];
    vivarium.memory = "1536M";
    services.pynixd.settings = {
      # The phase reads `gc_bucket_listed`.
      log_level = "INFO";
      reverse_acceptor.enabled = lib.mkForce false;
      stores.local = lib.mkForce (
        {
          type = "local-socket";
          store_path = "/var/lib/pynixd-bucket";
          managed = true;
          no_schedule = true;
          # The successor lists the bucket as it starts, only with a capacity.
          bucket_capacity = "1G";
          bucket = {
            type = "local-binary-cache";
            path = "/var/lib/pynixd-bucket-cache";
            secret_key = "${bucketKey}";
          };
        }
        // lib.optionalAttrs postgres {
          postgres.conninfo = "host=/run/postgresql dbname=store user=postgres";
        }
      );
    };
    systemd.tmpfiles.rules = [ "d /var/lib/pynixd-bucket-cache 0755 root root -" ];
    environment.systemPackages = [
      pkgs.procps
      pkgs.sqlite
    ];
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
    };
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    vivarium.configurations.b = {
      upgrade.tag = "B";
      upgrade.pynixd = pynixdB;
    };
  };

  chain =
    {
      names,
      script,
      nodes,
    }:
    lib.listToAttrs (
      lib.imap0 (
        index: name:
        lib.nameValuePair name {
          inherit script nodes;
          after = [ (if index == 0 then "boot" else lib.elemAt names (index - 1)) ];
        }
      ) names
    );
in
vivariumLib.mkTest {
  name = "pynixd-upgrade";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../handover
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = pkgs.stdenv.hostPlatform.system;
    pynixdB = "${pynixdB}";
    inherit remoteFeature;
  };

  segments.fleet = { };

  # The relay's phases and the owned store's run at once: no guest is in both.
  phases =
    chain {
      names = phases;
      script = ../../upgrade/check.py;
      nodes = [
        "machine"
        "builder"
      ];
    }
    // chain {
      names = ownedPhases;
      script = ../../upgrade/owned.py;
      nodes = [ "owned" ];
    }
    // chain {
      names = ownedPgPhases;
      script = ../../upgrade/owned.py;
      nodes = [ "ownedPg" ];
    }
    // chain {
      names = [ "bucket-handover" ];
      script = ../../upgrade/bucket.py;
      nodes = [ "bucket" ];
    }
    // chain {
      names = [ "pg-bucket-handover" ];
      script = ../../upgrade/bucket.py;
      nodes = [ "bucketPg" ];
    };

  # A reverse builder: the only store with `remoteFeature`, so a build that needs it runs here.
  nodes.builder = {
    imports = [ ../../../nix/nixos/default.nix ];
    vivarium.memory = "1024M";
    services.pynixd = {
      enable = true;
      mode = "replace";
      inherit package;
      settings = {
        ranking.min_free_bytes = 0;
        reverse_initiator = {
          enabled = true;
          acceptor_host = "10.9.0.1";
          acceptor_port = acceptorPort;
          server_host_key_paths = [ "${builderKey}/id_ed25519" ];
          systems = [ pkgs.stdenv.hostPlatform.system ];
          system_features = [ remoteFeature ];
          max_jobs = 1;
          reconnect_min_delay = 1.0;
          reconnect_max_delay = 2.0;
        };
      };
    };
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
      system-features = [ remoteFeature ];
    };
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    vivarium.interfaces.eth1 = {
      segment = "fleet";
      addresses = [ "10.9.0.2/24" ];
    };
    environment.systemPackages = [ pkgs.procps ];
    # A reverse initiator refuses the overlap, so a change restarts it.
    vivarium.configurations.changed.services.pynixd.settings.stall_traceback_path =
      "/var/lib/pynixd/stall-changed.txt";
  };

  nodes.machine = {
    imports = [ upgrade ];
    vivarium.memory = "1024M";
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
    environment.systemPackages = [
      pkgs.iproute2
      pkgs.procps
      pkgs.curl
      # Rooted by the system: `idle` collects garbage, and every build here runs busybox.
      pkgs.busybox
    ];
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
    };
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    vivarium.interfaces.eth1 = {
      segment = "fleet";
      addresses = [ "10.9.0.1/24" ];
    };
    networking.firewall.allowedTCPPorts = [ acceptorPort ];
    vivarium.configurations = {
      b = {
        upgrade.tag = "B";
        upgrade.pynixd = pynixdB;
      };
      c.upgrade.tag = "C";
      d.upgrade.tag = "D";
      # `idle` moves its clients a second time.
      d2.upgrade.tag = "D2";
      e.upgrade.tag = "E";
      f.upgrade.tag = "F";
      # As a pynixd from before the hand-over: no control socket.
      legacy = {
        upgrade.tag = "legacy";
        services.pynixd.settings.handover_path = lib.mkForce null;
      };
      g.upgrade.tag = "G";
      broken = {
        upgrade.tag = "broken";
        upgrade.pynixd = pynixdBroken;
      };
      control = {
        upgrade.tag = "control";
        upgrade.reload = false;
      };
      stay = stays // {
        upgrade.tag = "stay";
      };
      h.upgrade.tag = "H";
    };
  };

  # dynhetz's cell on PostgreSQL: the store database in a local server, with no lease. It boots on SQLite, as a host
  # that moves does; `pg-move` switches to `pg`, and every later configuration keeps the database.
  nodes.ownedPg = {
    imports = [ ownedNode ];
    vivarium.memory = lib.mkForce "1536M";
    services.postgresql = {
      enable = true;
      ensureDatabases = [
        "store"
        "other"
      ];
      authentication = lib.mkForce ''
        local all all trust
      '';
    };
    vivarium.configurations =
      lib.genAttrs
        [
          "pg"
          "b"
          "c"
          "d"
          "c2"
          "stay"
          "e"
          "q1"
          "q2"
        ]
        (_: {
          services.pynixd.settings.stores.local.postgres.conninfo =
            "host=/run/postgresql dbname=store user=postgres";
        })
      // {
        # The control: settings that name an empty database after the move.
        pgother.services.pynixd.settings.stores.local.postgres.conninfo =
          "host=/run/postgresql dbname=other user=postgres";
      };
    systemd.services.pynixd = {
      after = [ "postgresql.service" ];
      requires = [ "postgresql.service" ];
    };
  };

  nodes.owned = ownedNode;

  nodes.bucket = bucketNode false;

  nodes.bucketPg = {
    imports = [ (bucketNode true) ];
    services.postgresql = {
      enable = true;
      ensureDatabases = [ "store" ];
      authentication = lib.mkForce ''
        local all all trust
      '';
    };
    systemd.services.pynixd = {
      after = [ "postgresql.service" ];
      requires = [ "postgresql.service" ];
    };
  };

}
