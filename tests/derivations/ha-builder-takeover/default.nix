# A build survives a lease takeover of an HA pynixd that has only external
# builders: the sg1 shape of `docs/design/upgrade-handover.md`, "Phase 2"
# (nixidae/nixidae#1407, nixidae/nixidae#1901).
#
# `a` and `b` are the HA pair of `tests.ha-lease`, one store in a bucket with
# its database on PostgreSQL. `db` also runs haproxy, which stands in for the
# Kubernetes Service: it sends each new connection to the instance whose
# `/readyz` answers 200, the lease holder. `builder` dials the reverse acceptor
# through it, as sg1's build pods do; `client` is a pynixd whose only store for
# the feature `remote` is the HA pair, through the same address. So every
# build of the feature goes client -> holder -> builder, and a takeover cuts
# both links in the middle of one.
#
# `nix run --file . internal.tests.ha-builder-takeover.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  ha = import ../ha-lease/shared.nix { inherit pkgs lib package; };
  native = pkgs.stdenv.hostPlatform.system;
  feature = "remote";
  sshPort = 2234;
  acceptorPort = 2235;
  # Longer than a takeover at the default lease periods (ttl 15 + grace 10), short enough that the
  # `down` phase ends in minutes.
  unreachableWait = 60;

  # Not secrets: they open nothing outside a guest. `host` and `acceptor` are one Secret in both pods.
  keys = pkgs.runCommand "ha-takeover-keys" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C host -f $out/host
    ssh-keygen -q -t ed25519 -N "" -C acceptor -f $out/acceptor
    ssh-keygen -q -t ed25519 -N "" -C builder -f $out/builder
    ssh-keygen -q -t ed25519 -N "" -C client -f $out/client
  '';

  haNode = address: {
    imports = [
      (ha.pynixdNode {
        inherit address;
        settings = {
          ssh_host = "0.0.0.0";
          ssh_port = sshPort;
          ssh_host_key = "${keys}/host";
          ssh_admin_keys = [ "${keys}/client.pub" ];
          reverse_acceptor = {
            enabled = true;
            port = acceptorPort;
            host_key_path = "${keys}/acceptor";
            authorized_builder_keys = [ "${keys}/builder.pub" ];
          };
        };
      })
    ];
    networking.firewall.allowedTCPPorts = [
      sshPort
      acceptorPort
    ];
  };

  # A plain pynixd: the client and the builder are no part of the HA pair.
  plainNode =
    { address, settings }:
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
          # A one-CPU guest's local store scores under the default 0.0.
          ranking.min_schedule_score = -1.0e9;
          # The guest's store is smaller than the 2 GiB floor.
          ranking.min_free_bytes = 0;
        } settings;
      };
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
      };
      # pynixd adds cache.nixos.org whatever nix.conf says; a refused
      # connection answers at once, a DNS timeout holds each build.
      networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
      environment.systemPackages = [ pkgs.busybox ];
      users.users.tester = {
        isNormalUser = true;
        uid = 1000;
      };
    };

  # Each port goes to the one instance whose /readyz answers 200, checked each second, as a Service sends
  # it to the one ready pod. A connection open at a takeover stays with the old instance until that ends it.
  haproxyConfig = ''
    defaults
      mode tcp
      timeout connect 2s
      timeout client 1h
      timeout server 1h
      default-server check port ${toString ha.httpPort} inter 1s fall 1 rise 1

    ${lib.concatMapStrings
      (port: ''
        listen ha-${toString port}
          bind :${toString port}
          option httpchk
          http-check send meth GET uri /readyz
          server a 10.9.0.1:${toString port}
          server b 10.9.0.2:${toString port}

      '')
      [
        sshPort
        acceptorPort
      ]
    }
  '';
in
vivariumLib.mkTest {
  name = "pynixd-ha-builder-takeover";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../ha_lease
    ../../ha_takeover
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = native;
    inherit feature unreachableWait;
    inherit (ha) lease httpPort;
  };

  nodes.a = haNode "10.9.0.1";
  nodes.b = haNode "10.9.0.2";

  nodes.db = {
    imports = [ ha.dbNode ];
    services.haproxy = {
      enable = true;
      config = haproxyConfig;
    };
    networking.firewall.allowedTCPPorts = [
      sshPort
      acceptorPort
    ];
  };

  nodes.builder = {
    imports = [
      (plainNode {
        address = "10.9.0.4";
        settings.reverse_initiator = {
          enabled = true;
          acceptor_host = ha.dbAddress;
          acceptor_port = acceptorPort;
          store_id = "builder";
          server_host_key_paths = [ "${keys}/builder" ];
          controller_keys = [ "${keys}/acceptor.pub" ];
          systems = [ native ];
          system_features = [ feature ];
          max_jobs = 2;
          reconnect_min_delay = 1.0;
          reconnect_max_delay = 2.0;
        };
      })
    ];
    nix.settings.extra-system-features = [ feature ];
  };

  nodes.client = plainNode {
    address = "10.9.0.5";
    settings.stores.ha = {
      type = "ssh-subprocess";
      host = ha.dbAddress;
      port = sshPort;
      username = "root";
      client_keys = [ "${keys}/client" ];
      known_hosts = null;
      systems = [ native ];
      system_features = [ feature ];
      # As shitbox dials dynhetz.
      monitor = false;
      probe = false;
      unreachable_wait = unreachableWait;
    };
  };

  # A hub: three or more members.
  segments.fleet.hub = true;

  phases.ready = {
    script = ../../ha_takeover/ready.py;
    after = [ "boot" ];
    description = "a build of the feature goes client -> holder -> builder, and its output reaches the bucket";
  };
  phases.kill = {
    script = ../../ha_takeover/kill.py;
    after = [ "ready" ];
    description = "SIGKILL of the holder mid-build: the standby takes over and the client's build succeeds";
  };
  phases.release = {
    script = ../../ha_takeover/release.py;
    after = [ "kill" ];
    description = "a clean stop of the holder mid-build: the standby takes over and the client's build succeeds";
  };
  phases.defaults = {
    script = ../../ha_takeover/defaults.py;
    after = [ "release" ];
    description = "SIGKILL of the holder mid-build at the default lease periods: the client's build succeeds";
  };
  phases.down = {
    script = ../../ha_takeover/down.py;
    after = [ "defaults" ];
    description = "both instances stop mid-build: the client's build fails in bounded time";
  };
  phases.cold-start = {
    script = ../../ha_takeover/cold_start.py;
    after = [ "down" ];
    description = "the client starts with no instance ready: a build sent then waits for the pair";
  };
}
