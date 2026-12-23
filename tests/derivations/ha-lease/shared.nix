# What the HA tests share: an HA pynixd instance on a bucket store whose
# database is on PostgreSQL, and the guest that runs PostgreSQL and RustFS.
# `ha-lease` and `ha-builder-takeover` import it.
{
  pkgs,
  lib,
  package,
}:

rec {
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

  /**
    One HA instance at *address*. *settings* joins pynixd's settings recursively.
  */
  pynixdNode =
    {
      address,
      settings ? { },
    }:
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
        settings = lib.recursiveUpdate {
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
        } settings;
      };
      systemd.services.pynixd = {
        environment = {
          AWS_ACCESS_KEY_ID = s3AccessKey;
          AWS_SECRET_ACCESS_KEY = s3SecretKey;
          AWS_EC2_METADATA_DISABLED = "true";
        };
        # A standby says READY=1 only when it takes the lease, which may be never: no start timeout, and no
        # part in the boot, which would wait for it. The first phase starts it.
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

  /**
    PostgreSQL with the database `store`, and RustFS with the bucket.
  */
  dbNode = {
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
}
