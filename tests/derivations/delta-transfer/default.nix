# Delta transfer between two guests, as dynhetz sends to a provisioned builder
# (`docs/design/delta-transfer.md`, step 5; nixidae/nixidae#1976).
#
# `sender` builds nothing itself. `receiver` and `plain` dial in through
# `reverse_initiator`, as a provisioned builder does, and each takes the builds
# that need its feature. Both receivers serve their own store. `receiver`
# optimises it, so a copy goes as a delta; `plain` does not, so the same copy
# goes as a NAR. The scheduler pushes each build's large input and pulls its
# large output back, so both directions cross.
#
# `nix run --file . internal.tests.delta-transfer.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  native = pkgs.stdenv.hostPlatform.system;
  acceptorPort = 2235;
  metricsPort = 9464;

  # Not a secret: it opens nothing outside a guest.
  builderKey = pkgs.runCommand "delta-builder-host-key" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C builder -f $out/id_ed25519
  '';

  pynixdNode =
    {
      address,
      optimise,
      settings,
    }:
    {
      imports = [ ../../../nix/nixos/default.nix ];
      # Each store holds three or four trees of 80 MiB, and its writes land in
      # a tmpfs overlay.
      vivarium.memory = "2048M";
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
          ranking.min_schedule_score = -1.0e9;
          ranking.min_free_bytes = 0;
          # A delta needs a store pynixd serves itself: a relay's daemon would
          # need the exchange forwarded.
          stores.local.managed = true;
          pressure.build_cgroup = "/sys/fs/cgroup/system.slice/pynixd.service";
        } settings;
      };
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
        auto-optimise-store = optimise;
      };
      networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
      environment.systemPackages = [
        pkgs.busybox
        pkgs.iproute2
        pkgs.openssl
      ];
      users.users.tester = {
        isNormalUser = true;
        uid = 1000;
      };
    };

  receiverNode =
    {
      address,
      optimise,
      feature,
      settings ? { },
    }:
    {
      imports = [
        (receiverPynixd {
          inherit
            address
            optimise
            feature
            settings
            ;
        })
      ];
      # The receiver's own store checks the feature again before it builds.
      nix.settings.extra-system-features = [ feature ];
    };

  receiverPynixd =
    {
      address,
      optimise,
      feature,
      settings,
    }:
    pynixdNode {
      inherit address optimise;
      settings = lib.recursiveUpdate {
        reverse_initiator = {
          enabled = true;
          acceptor_host = "10.9.0.1";
          acceptor_port = acceptorPort;
          store_id = feature;
          server_host_key_paths = [ "${builderKey}/id_ed25519" ];
          systems = [ native ];
          system_features = [ feature ];
          max_jobs = 1;
          reconnect_min_delay = 1.0;
          reconnect_max_delay = 2.0;
        };
      } settings;
    };
in
vivariumLib.mkTest {
  name = "pynixd-delta-transfer";
  # A UML guest stops answering after the trees are written, with no pynixd
  # operation run (nixidae/nixidae#1979). QEMU runs every phase.
  backend = "qemu";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../delta_transfer
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = native;
    metrics = "http://127.0.0.1:${toString metricsPort}/metrics";
  };

  nodes.sender = {
    imports = [
      (pynixdNode {
        address = "10.9.0.1";
        optimise = true;
        settings = {
          http_port = metricsPort;
          reverse_acceptor = {
            enabled = true;
            port = acceptorPort;
            authorized_builder_keys = [ "${builderKey}/id_ed25519.pub" ];
          };
        };
      })
    ];
    networking.firewall.allowedTCPPorts = [ acceptorPort ];
  };

  nodes.receiver = {
    imports = [
      (receiverNode {
        address = "10.9.0.2";
        optimise = true;
        feature = "receiver";
        # `delta_opened` tells the race phase that a delta is open.
        settings.log_level = "DEBUG";
      })
    ];
  };

  nodes.plain = {
    imports = [
      (receiverNode {
        address = "10.9.0.3";
        optimise = false;
        feature = "plain";
      })
    ];
  };

  segments.fleet = { };

  phases.register = {
    script = ../../delta_transfer/register.py;
    after = [ "boot" ];
  };
  phases.seed = {
    script = ../../delta_transfer/seed.py;
    after = [ "register" ];
    description = "the first tree reaches both receivers: a delta of misses, and a NAR";
  };
  phases.delta = {
    script = ../../delta_transfer/delta.py;
    after = [ "seed" ];
    description = "one changed file: the delta and the NAR route over a 100 Mbit link";
  };
  phases.race = {
    script = ../../delta_transfer/race.py;
    after = [ "delta" ];
    description = "the receiver collects the owner of every hit while the delta is open";
  };
}
