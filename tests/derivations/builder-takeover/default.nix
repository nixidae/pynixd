# A build survives the loss of its builder while it runs, as on a takeover of
# an HA pynixd (`docs/design/upgrade-handover.md`, "Phase 2";
# nixidae/nixidae#1901).
#
# `client` is a pynixd whose only store for the feature `remote` is `builder`,
# reached over pynixd's own SSH listener as sg1's clients reach it. So the
# local store can never take the build, and a build that pynixd gives up on
# fails to its client. Each phase kills the builder's pynixd in the middle of
# a build, in the way one HA failure ends it: a crash and restart, an outage
# as long as a lease takeover, and a builder whose address goes silent.
#
# `nix run --file . internal.tests.builder-takeover.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
}:

let
  native = pkgs.stdenv.hostPlatform.system;
  sshPort = 2234;
  feature = "remote";

  # Not secrets: they open nothing outside a guest.
  keys = pkgs.runCommand "takeover-keys" { nativeBuildInputs = [ pkgs.openssh ]; } ''
    mkdir $out
    ssh-keygen -q -t ed25519 -N "" -C builder -f $out/host
    ssh-keygen -q -t ed25519 -N "" -C client -f $out/client
  '';

  pynixdNode =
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
in
vivariumLib.mkTest {
  name = "pynixd-builder-takeover";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../builder_takeover
  ];

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = native;
    inherit feature;
  };

  nodes.client = {
    imports = [
      (pynixdNode {
        address = "10.9.0.1";
        settings.stores.builder = {
          type = "ssh-subprocess";
          host = "10.9.0.2";
          port = sshPort;
          username = "root";
          client_keys = [ "${keys}/client" ];
          known_hosts = null;
          systems = [ native ];
          system_features = [ feature ];
          # As shitbox dials dynhetz.
          monitor = false;
          probe = false;
          # Longer than `outage`, short enough that `gone` ends in minutes.
          unreachable_wait = 60;
        };
      })
    ];
  };

  nodes.builder = {
    imports = [
      (pynixdNode {
        address = "10.9.0.2";
        settings = {
          ssh_host = "0.0.0.0";
          ssh_port = sshPort;
          # One key across restarts, as a pod's Secret holds it.
          ssh_host_key = "${keys}/host";
          ssh_admin_keys = [ "${keys}/client.pub" ];
        };
      })
    ];
    networking.firewall.allowedTCPPorts = [ sshPort ];
    # A managed pynixd builds a probe per system, and one for `kvm` on each, before it opens its SSH port.
    # With NixOS' defaults that is twelve builds: 22 s of a start on a busy host, and `outage` leaves 15 s.
    nix.settings.system-features = lib.mkForce [ feature ];
    nix.settings.extra-platforms = lib.mkForce [ ];
  };

  # A hub, so the `vanish` phase can cut the builder off.
  segments.fleet.hub = true;

  phases.ready = {
    script = ../../builder_takeover/ready.py;
    after = [ "boot" ];
    description = "a build of the feature runs on the builder";
  };
  phases.crash = {
    script = ../../builder_takeover/crash.py;
    after = [ "ready" ];
    description = "the builder's pynixd is killed mid-build and systemd restarts it";
  };
  phases.outage = {
    script = ../../builder_takeover/outage.py;
    # After `gone` on purpose: the long outage leaves the client's reconnect delay and cooldown at their
    # ceilings, and a short outage must still end in a build. Each phase starts the builder itself.
    after = [ "gone" ];
    description = "the builder is gone for 45 s mid-build, as long as a lease takeover";
  };
  phases.vanish = {
    script = ../../builder_takeover/vanish.py;
    after = [ "ready" ];
    description = "the builder's address goes silent for 75 s mid-build, and a new process answers";
  };
  phases.gone = {
    script = ../../builder_takeover/gone.py;
    after = [ "ready" ];
    description = "the builder dies mid-build for good: the build fails with its error in bounded time";
  };
}
