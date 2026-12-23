# A build on a build pod survives a lease takeover of an HA pynixd: sg1's
# shape, with the store in a bucket and its database on PostgreSQL
# (`docs/design/upgrade-handover.md`, "Builders across a takeover";
# nixidae/nixidae#1407).
#
# `a` and `b` are the HA pair of `tests.ha-lease`, outside the cluster. Each
# has a `kubernetes-build-pods` store, and makes a pod on `cp`, a kubeadm
# node, for each build. A pod dials central back through `db`'s haproxy,
# which sends each connection to the instance whose `/readyz` answers 200, as
# a Service sends it to the ready pod. `cp` is also the client: its pynixd's
# only store for the build pods' feature is the pair, through the same
# address. So every build goes client -> holder -> build pod, and a takeover
# cuts both links in the middle of one.
#
# Not covered: central's own pod as the build pods' owner (`ownerReferences`):
# central runs on a guest here, not in a pod. `tests.provisioning-kubernetes`
# covers it for one central.
#
# `nix run --file . internal.tests.ha-build-pods.driver -- --out <abs>`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
  k8sModule,
  # The kr8s the phases import.
  phaseKr8s,
}:

let
  ha = import ../ha-lease/shared.nix { inherit pkgs lib package; };
  pods = import ../provisioning-kubernetes/pods.nix { inherit pkgs lib package; };
  inherit (ha) sshPort acceptorPort keys;
  inherit (pods) system podBuildFeature;
  cpAddress = "10.9.0.6";
  kubeconfig = "/etc/kubernetes/admin.conf";
  # Longer than a takeover at the test's lease periods, so a build never fails for it.
  unreachableWait = 60;

  haNode =
    address:
    { nodes, ... }:
    {
      imports = [
        (ha.pynixdNode {
          inherit address;
          settings = {
            ssh_host = "0.0.0.0";
            ssh_port = sshPort;
            # One host key for both instances: a recursive-nix pod pins it.
            ssh_host_key = "${keys}/host";
            ssh_admin_keys = [ "${keys}/client.pub" ];
            # A pod's join ticket names the acceptor's key, so both instances present the same one.
            reverse_acceptor = {
              enabled = true;
              port = acceptorPort;
              host_key_path = "${keys}/acceptor";
              authorized_builder_keys = null;
            };
            stores.buildpods = {
              type = "kubernetes-build-pods";
              templates = [ "buildpod" ];
              central_host = ha.dbAddress;
              central_port = sshPort;
              systems = [ system ];
              system_features = [ podBuildFeature ];
              mandatory_features = [ podBuildFeature ];
            };
            provisioning = {
              provider = "kubernetes";
              kubernetes = {
                # The `kubeconfig` phase copies it from `cp` before it starts pynixd.
                inherit kubeconfig;
                namespace = "default";
                templates.buildpod.pod = pods.pod nodes.cp.services.vivarium-k8s.workloadImage podBuildFeature;
              };
              acceptor_host = ha.dbAddress;
              acceptor_port = acceptorPort;
              heartbeat = 5.0;
            };
          };
        })
      ];
      networking.firewall.allowedTCPPorts = [
        sshPort
        acceptorPort
      ];
    };
in
vivariumLib.mkTest {
  name = "pynixd-ha-build-pods";
  backend = "uml";
  vivarium.recipes.kubernetes.enable = true;

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../ha_lease
    ../../ha_takeover
    ../../ha_build_pods
  ]
  # The phases reach the API server through the host's kubeconfig (`k8s_api.py`).
  ++ map (module: "${module}/${pkgs.python3.sitePackages}") (
    pkgs.python3.pkgs.requiredPythonModules [ phaseKr8s ]
  );

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    inherit system kubeconfig;
    feature = podBuildFeature;
    inherit (ha) lease httpPort;
  };

  nodes.a = haNode "10.9.0.1";
  nodes.b = haNode "10.9.0.2";

  nodes.db = {
    imports = [ ha.dbNode ];
    services.haproxy = {
      enable = true;
      config = ha.haproxyConfig;
    };
    networking.firewall.allowedTCPPorts = [
      sshPort
      acceptorPort
    ];
  };

  nodes.cp = { config, ... }: {
    imports = [
      ../../../nix/nixos/default.nix
      k8sModule
    ];
    services.vivarium-k8s = {
      enable = true;
      role = "control-plane";
    };
    vivarium = {
      memory = "3072M";
      diskSize = 4096;
      # The pair reaches the API server on this segment, and a pod reaches `db` through the node's NAT.
      lan = {
        network = "fleet";
        address = "${cpAddress}/24";
      };
      nixDatabase.extraRoots = [ "${pkgs.busybox}" ];
    };
    # The pods run from this store, and the pair's configuration names them.
    system.extraDependencies = [
      (pkgs.writeText "ha-buildpod-template.json" (
        builtins.toJSON (pods.pod config.services.vivarium-k8s.workloadImage podBuildFeature)
      ))
    ];
    systemd.tmpfiles.rules = [ pods.seccompRule ];
    networking.firewall.allowedTCPPorts = [ 6443 ];
    # The client: its only store for the build pods' feature is the pair, through `db`.
    services.pynixd = {
      enable = true;
      mode = "replace";
      inherit package;
      settings = {
        log_level = "INFO";
        # A one-CPU guest's local store scores under the default 0.0, and its disk is under the 2 GiB floor.
        ranking.min_schedule_score = -1.0e9;
        ranking.min_free_bytes = 0;
        stores.ha = {
          type = "ssh-subprocess";
          host = ha.dbAddress;
          port = sshPort;
          username = "root";
          client_keys = [ "${keys}/client" ];
          known_hosts = null;
          systems = [ system ];
          system_features = [ podBuildFeature ];
          monitor = false;
          probe = false;
          unreachable_wait = unreachableWait;
        };
      };
    };
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = lib.mkForce [ ];
    };
    # pynixd adds cache.nixos.org whatever nix.conf says; a refused connection answers at once.
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    environment.systemPackages = [ pkgs.busybox ];
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
  };

  # A hub: three or more members.
  segments.fleet.hub = true;

  phases.cluster = {
    script = ../../provisioning/kubernetes_cluster.py;
    after = [ "boot" ];
    nodes = [ "cp" ];
  };
  phases.kubeconfig = {
    script = ../../ha_build_pods/kubeconfig.py;
    after = [ "cluster" ];
    description = "the pair gets the cluster's admin kubeconfig, as a pod gets its service account";
  };
  phases.ready = {
    script = ../../ha_build_pods/ready.py;
    after = [ "kubeconfig" ];
    description = "a build goes client -> holder -> build pod, and the holder deletes the pod after it";
  };
  phases.kill = {
    script = ../../ha_build_pods/kill.py;
    after = [ "ready" ];
    description = "SIGKILL of the holder mid-build: the new holder deletes the old pod and builds on a new one";
  };
  phases.release = {
    script = ../../ha_build_pods/release.py;
    after = [ "kill" ];
    description = "a clean stop of the holder mid-build: the build runs again on a pod of the new holder";
  };
  phases.standby-restart = {
    script = ../../ha_build_pods/standby_restart.py;
    after = [ "release" ];
    description = "control: a restart of the standby mid-build leaves the pod and the build alone";
  };
}
