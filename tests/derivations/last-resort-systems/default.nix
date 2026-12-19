# A store that builds a system slowly takes it only when no other store can.
#
# The shape of shitbox, dynhetz and a MacBook: `controller` builds the
# emulated system itself (aarch64-linux under binfmt there), but only as a
# last resort. `builder` builds it natively and registers with two
# controllers at once, `controller` and `hub`, through `reverse_initiator`
# and `more_reverse_initiators`. i686-linux stands in for the emulated
# system: an x86_64 guest runs it with no QEMU.
#
# `nix run --file . internal.tests.last-resort-systems.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  emulated = "i686-linux";
  native = pkgs.stdenv.hostPlatform.system;
  acceptorPort = 2235;
  hubSshPort = 4327;

  pynixdNode =
    { address, settings }:
    {
      imports = [ ../../../nix/nixos/default.nix ];
      vivarium.memory = "1024M";
      vivarium.interfaces.eth1 = {
        segment = "fleet";
        addresses = [ "${address}/24" ];
      };
      networking.firewall.allowedTCPPorts = [ acceptorPort ];
      services.pynixd = {
        enable = true;
        mode = "replace";
        inherit package;
        # Recursive: a node's own `ranking` keys join these.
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

  # The builder's host key, pinned by both acceptors as shitbox pins the
  # MacBook's. Not a secret: it opens nothing outside a guest.
  builderKey = pkgs.runCommand "builder-host-key" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C builder -f $out/id_ed25519
  '';

  # The controller's key on the hub's sshd: the hub is also an SSH store of
  # the controller, as dynhetz is of shitbox.
  controllerKey = pkgs.runCommand "controller-client-key" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C controller -f $out/id_ed25519
  '';

  acceptor = {
    enabled = true;
    port = acceptorPort;
    authorized_builder_keys = [ "${builderKey}/id_ed25519.pub" ];
  };
in
vivariumLib.mkTest {
  name = "pynixd-last-resort-systems";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../last_resort_systems
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    inherit emulated native;
    # `cloud_helpers.feature_drv` reads these two.
    system = emulated;
    feature = "";
  };

  nodes.controller = {
    imports = [
      (pynixdNode {
        address = "10.9.0.1";
        settings = {
          reverse_acceptor = acceptor;
          # The local store first among equal scores, so the test fails
          # without `last_resort_systems`: then 2 of 6 builds ran here
          # (measured 2026-12-18), and with it none did.
          ranking.local_wins_ties = true;
          stores.local = {
            systems = [
              native
              emulated
            ];
            last_resort_systems = [ emulated ];
          };
          # Builds both systems, but ranks under the native builder for the
          # emulated one: shitbox's dynhetz beside the MacBook. The bonus
          # puts it first for every other system, so only the system penalty
          # keeps emulated builds off it.
          stores.hub = {
            score_penalty = -3000;
            type = "ssh-subprocess";
            host = "10.9.0.2";
            # vivarium moves each guest's sshd to its own port; 22 is closed.
            port = hubSshPort;
            username = "root";
            client_keys = [ "${controllerKey}/id_ed25519" ];
            known_hosts = null;
            systems = [
              native
              emulated
            ];
            system_score_penalty.${emulated} = 5000;
            monitor = false;
            probe = false;
          };
        };
      })
    ];
    nix.settings.extra-platforms = [ emulated ];
  };

  nodes.hub = {
    imports = [
      (pynixdNode {
        address = "10.9.0.2";
        settings.reverse_acceptor = acceptor;
      })
    ];
    vivarium.sshPort = hubSshPort;
    networking.firewall.allowedTCPPorts = [ hubSshPort ];
    users.users.root.openssh.authorizedKeys.keyFiles = [ "${controllerKey}/id_ed25519.pub" ];
    nix.settings.extra-platforms = [ emulated ];
  };

  nodes.builder = {
    imports = [
      (pynixdNode {
        address = "10.9.0.3";
        settings =
          let
            dial = host: {
              enabled = true;
              acceptor_host = host;
              acceptor_port = acceptorPort;
              store_id = "builder";
              server_host_key_paths = [ "${builderKey}/id_ed25519" ];
              systems = [ emulated ];
              max_jobs = 1;
              reconnect_min_delay = 1.0;
              reconnect_max_delay = 2.0;
            };
          in
          {
            reverse_initiator = dial "10.9.0.1";
            more_reverse_initiators.hub = dial "10.9.0.2";
          };
      })
    ];
    nix.settings.extra-platforms = [ emulated ];
  };

  segments.fleet = { };

  phases.register = {
    script = ../../last_resort_systems/register.py;
    after = [ "boot" ];
  };
  phases.delegate = {
    script = ../../last_resort_systems/delegate.py;
    after = [ "register" ];
  };
  phases.fallback = {
    script = ../../last_resort_systems/fallback.py;
    after = [ "delegate" ];
  };
}
