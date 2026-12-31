# A build no store can take makes pynixd launch a builder through vivarium's
# cloud API; the builder registers by its join ticket, builds, idles and is
# ended. nixidae/nixidae#1198, nixidae/nixidae#1408.
#
# `nix run --file . internal.tests.provisioning.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  # pynixd with the plugin that reads a client's rule, for the controller. A builder asks no rule.
  nelPackage,
  vivariumLib,
  # A client on huggorm's Nix, which sends `SetOptions` over ssh-ng (`set-options-by-name`).
  pynix,
}:

let
  feature = "provisioned";
  # A feature the builder offers and the controller does not, outside the pool's mandatory ones: a build
  # that needs only it may neither launch a builder nor run on one (nixidae/nixidae#1425).
  spare = "spare";
  acceptorPort = 2235;
  # EC2's metadata service, as far as a builder reads it: a token, and the notice that a phase writes.
  metadataPort = 8181;
  metadata = pkgs.writers.writePython3Bin "fake-metadata" {
    doCheck = false;
  } ../../provisioning/fake_metadata.py;

  # Both guests: pynixd in front of the guest's nix-daemon, with no network
  # to substitute from.
  pynixdNode = package: settings: {
    imports = [ ../../../nix/nixos/default.nix ];
    vivarium.memory = "1024M";
    services.pynixd = {
      enable = true;
      mode = "replace";
      inherit package;
      settings = {
        # The guest's store is smaller than the 2 GiB floor.
        ranking.min_free_bytes = 0;
      }
      // settings;
    };
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
    };
    # pynixd adds cache.nixos.org whatever nix.conf says; a refused
    # connection answers at once, a DNS timeout holds each build.
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    environment.systemPackages = [
      pkgs.busybox
      pkgs.jq
    ];
  };
  builder = {
    imports = [
      (pynixdNode package {
        reverse_initiator = {
          enabled = true;
          join_ticket = "/run/vivarium/user-data";
          systems = [ pkgs.stdenv.hostPlatform.system ];
          system_features = [
            feature
            spare
          ];
          max_jobs = 1;
          reconnect_min_delay = 1.0;
          reconnect_max_delay = 5.0;
          end_notice_url = "http://10.9.0.1:${toString metadataPort}/latest";
        };
      })
    ];
    vivarium.interfaces.eth1.segment = "fleet";
    nix.settings.system-features = [
      feature
      spare
    ];
  };
in
vivariumLib.mkTest {
  name = "pynixd-provisioning";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = pkgs.stdenv.hostPlatform.system;
    inherit feature spare;
    # A daemon without `set-options-by-name`, for the client gate of `ssh-options`.
    stockDaemon = "${pkgs.nix}/bin/nix-daemon";
  };

  segments.fleet.instanceAddresses = [ "10.9.0.100/24" ];

  nodes.controller = {
    imports = [
      (pynixdNode nelPackage {
        # The `ssh-options` phase writes both files; the listener reads them at each login.
        # `nix/common.nix` turns the listener off by default.
        ssh_host = "127.0.0.1";
        ssh_port = 2234;
        ssh_admin_keys = [ "/etc/pynixd-ssh/admin" ];
        ssh_user_keys = [ "/etc/pynixd-ssh/users" ];
        reverse_acceptor = {
          enabled = true;
          port = acceptorPort;
          # Launched builders carry a join token; no other builder exists here.
          authorized_builder_keys = null;
        };
        rules = {
          plugin.factory = "pynixd_nel:Nel";
          files = [
            # The example of the guide: it has to open.
            ../../../docs/guides/chromium-pool.nix
            ../../provisioning/host-rule.nix
          ];
        };
        provisioning = {
          acceptor_host = "10.9.0.1";
          acceptor_port = acceptorPort;
          heartbeat = 5.0;
          pools = [
            {
              name = "big";
              template = "builder";
              systems = [ pkgs.stdenv.hostPlatform.system ];
              features = [
                feature
                spare
              ];
              mandatory_features = [ feature ];
              max_instances = 1;
              # 15 s whatever the boot took: the phases time the idle end.
              idle_seconds = 15.0;
              idle_max_seconds = 15.0;
              launch_timeout = 300.0;
            }
            # `nel.py` takes away its capacity: a rule names it before `big`.
            {
              name = "scarce";
              template = "scarce";
              systems = [ pkgs.stdenv.hostPlatform.system ];
              features = [ feature ];
              mandatory_features = [ feature ];
              max_instances = 1;
            }
          ];
        };
      })
    ];
    vivarium.cloud = true;
    vivarium.interfaces.eth1 = {
      segment = "fleet";
      addresses = [ "10.9.0.1/24" ];
    };
    networking.firewall.allowedTCPPorts = [
      acceptorPort
      metadataPort
    ];
    systemd.services.fake-metadata = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = "${lib.getExe metadata} ${toString metadataPort}";
      serviceConfig.RuntimeDirectory = "metadata";
    };
    environment.systemPackages = [
      pkgs.curl
      pkgs.openssh
      pkgs.sqlite
      pynix
    ];
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
  };

  templates.builder = builder;
  # It never boots: the cloud has none of it.
  templates.scarce = builder;

  phases.provision = {
    script = ../../provisioning/phase.py;
    after = [ "boot" ];
  };
  phases.steer = {
    script = ../../provisioning/steer.py;
    after = [ "provision" ];
  };
  phases.ssh-options = {
    script = ../../provisioning/ssh_options.py;
    after = [ "steer" ];
  };
  phases.pool-only = {
    script = ../../provisioning/pool_only.py;
    after = [ "ssh-options" ];
  };
  phases.nel = {
    script = ../../provisioning/nel.py;
    after = [ "pool-only" ];
  };
  phases.interrupt = {
    script = ../../provisioning/interrupt.py;
    after = [ "nel" ];
  };
  phases.end-notice = {
    script = ../../provisioning/end_notice.py;
    after = [ "interrupt" ];
  };
  phases.crash = {
    script = ../../provisioning/crash.py;
    after = [ "end-notice" ];
  };
  phases.restart = {
    script = ../../provisioning/restart.py;
    after = [ "crash" ];
  };
}
