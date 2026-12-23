# Two pynixd instances on one store: a bucket store whose database is on
# PostgreSQL, the HA shape of `docs/design/upgrade-handover.md`, "The lease".
#
# `a` and `b` have the same configuration; `db` runs PostgreSQL and RustFS.
# Each phase ends the holder of the lease in one way and checks the fence that
# must hold. `control = true` turns the fence under test off in `pause` and
# `partition`, and those phases then assert the outcome the fence prevents (a
# stale write lands; two instances are ready): `internal.tests.ha-lease-control`.
#
# `nix run --file . internal.tests.ha-lease.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
  control ? false,
}:

let
  dbAddress = "10.9.0.3";
  httpPort = 8080;
  s3Port = 9000;
  s3Endpoint = "http://${dbAddress}:${toString s3Port}";
  # S3 wants 3 to 63 characters.
  s3Bucket = "ha-store";
  # Test keys: they guard nothing outside the guests.
  s3AccessKey = "pynixdtestaccess";
  s3SecretKey = "pynixdtestsecretkey0123456789";

  # One signing key for both instances, as one Secret in both pods.
  signingKey = pkgs.runCommand "ha-lease-key" { nativeBuildInputs = [ pkgs.nix ]; } ''
    export NIX_STATE_DIR=$TMPDIR/state NIX_CONF_DIR=$TMPDIR
    nix --extra-experimental-features nix-command key generate-secret --key-name ha > $out
  '';

  # Short periods, so a takeover takes seconds: the same rules as the defaults.
  lease = {
    ttl = 6;
    renew = 2;
    grace = 4;
    bucket_seconds = 2;
  };

  pynixdNode =
    { address }:
    {
      imports = [ ../../../nix/nixos/default.nix ];
      vivarium.memory = "1024M";
      vivarium.interfaces.eth1 = {
        segment = "fleet";
        addresses = [ "${address}/24" ];
      };
      services.pynixd = {
        enable = true;
        mode = "replace";
        inherit package;
        settings = {
          log_level = "INFO";
          http_host = "0.0.0.0";
          http_port = httpPort;
          ranking.min_schedule_score = -1.0e9;
          ranking.min_free_bytes = 0;
          stores.local = lib.mkForce {
            type = "local-socket";
            store_path = "/var/lib/pynixd-ha";
            managed = true;
            no_schedule = true;
            postgres = {
              conninfo = "host=${dbAddress} dbname=store user=postgres";
              inherit lease;
            };
            bucket = {
              type = "s3-binary-cache";
              bucket = s3Bucket;
              endpoint = s3Endpoint;
              region = "us-east-1";
              addressing_style = "path";
              secret_key = "${signingKey}";
            };
          };
        };
      };
      systemd.services.pynixd = {
        environment = {
          AWS_ACCESS_KEY_ID = s3AccessKey;
          AWS_SECRET_ACCESS_KEY = s3SecretKey;
          AWS_EC2_METADATA_DISABLED = "true";
        };
        # A standby says READY=1 only when it takes the lease, which may be never: no start timeout, and no
        # part in the boot, which would wait for it. The `standby` phase starts it.
        serviceConfig.TimeoutStartSec = "infinity";
        wantedBy = lib.mkForce [ ];
      };
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
      };
      networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
      networking.firewall.allowedTCPPorts = [ httpPort ];
      environment.systemPackages = [
        pkgs.curl
        pkgs.jq
      ];
    };
in
vivariumLib.mkTest {
  name = if control then "pynixd-ha-lease-control" else "pynixd-ha-lease";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../ha_lease
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    inherit control lease httpPort;
  };

  nodes.a = pynixdNode { address = "10.9.0.1"; };
  nodes.b = pynixdNode { address = "10.9.0.2"; };

  nodes.db = {
    vivarium.memory = "1536M";
    vivarium.interfaces.eth1 = {
      segment = "fleet";
      addresses = [ "${dbAddress}/24" ];
    };
    services.postgresql = {
      enable = true;
      enableTCPIP = true;
      ensureDatabases = [ "store" ];
      authentication = ''
        host all all 10.9.0.0/24 trust
      '';
    };
    services.rustfs = {
      enable = true;
      settings = {
        RUSTFS_ADDRESS = "0.0.0.0:${toString s3Port}";
        RUSTFS_CONSOLE_ENABLE = "false";
      };
      environmentFile = toString (
        pkgs.writeText "rustfs-test-keys.env" ''
          RUSTFS_ACCESS_KEY=${s3AccessKey}
          RUSTFS_SECRET_KEY=${s3SecretKey}
        ''
      );
    };
    systemd.services.ha-bucket = {
      wantedBy = [ "multi-user.target" ];
      after = [ "rustfs.service" ];
      requires = [ "rustfs.service" ];
      path = [ pkgs.rustfs-cli ];
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
      };
      script = ''
        export HOME=/run/ha-bucket
        mkdir -p "$HOME"
        rc alias set rustfs http://127.0.0.1:${toString s3Port} ${s3AccessKey} ${s3SecretKey}
        rc bucket create --ignore-existing rustfs/${s3Bucket}
      '';
    };
    networking.firewall.allowedTCPPorts = [
      5432
      s3Port
    ];
  };

  # A hub, so `partition` can cut the holder off.
  segments.fleet.hub = true;

  phases.standby = {
    script = ../../ha_lease/standby.py;
    after = [ "boot" ];
    description = "one instance holds the lease and is ready; the other waits and is not";
  };
  phases.kill = {
    script = ../../ha_lease/kill.py;
    after = [ "standby" ];
    description = "SIGKILL of the holder: the other takes over and reads what the first added";
  };
  phases.release = {
    script = ../../ha_lease/release.py;
    after = [ "kill" ];
    description = "a clean stop of the holder releases the lease: the other takes over in less than its ttl";
  };
  phases.pause = {
    script = ../../ha_lease/pause.py;
    after = [ "release" ];
    description = "a frozen holder wakes after a takeover: its next write fails in the database";
  };
  phases.partition = {
    script = ../../ha_lease/partition.py;
    after = [ "pause" ];
    description = "the holder loses PostgreSQL: it stops by its local deadline, and the other takes over";
  };
  phases.frozen-writer = {
    script = ../../ha_lease/frozen_writer.py;
    after = [ "partition" ];
    description = "a holder frozen inside a write transaction: the take ends that backend and the other takes over";
  };
  phases.opening = {
    script = ../../ha_lease/opening.py;
    after = [ "frozen-writer" ];
    description = "a new holder's store open waits: its port answers /healthz 200 and /readyz 503 meanwhile";
  };
}
