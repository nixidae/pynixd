# Kubernetes pods as builders: nixidae/nixidae#1560.
#
# One kubeadm node runs the controller pynixd. Its `KubernetesProvider` starts
# a builder pod on that node from the admin kubeconfig. The pod runs pynixd
# from the node's store, read-only, and builds into a chroot store in an
# emptyDir. It registers by its join ticket, which the provider mounted from a
# Secret the pod owns.
#
# `nix run --file . internal.tests.provisioning-kubernetes.driver -- --out <abs> --offline`; the `krun`
# kind is `provisioning-kubernetes-krun`, which needs nested KVM on the host.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
  k8sModule,
  # The kr8s the phases import.
  phaseKr8s,
  # The `krun` kind as well: a pod that builds in pynixd's build VM. It needs `/dev/kvm` in the node,
  # which UML cannot give, so the test runs on QEMU with nesting.
  krun ? false,
  # The `central` kinds: central's local store is pynixd's own, it builds nothing itself, and every build runs on
  # a build pod. `"managed"` keeps the files on central's disk: sg1's mode today (nixidae/nixidae#1907). The
  # bucket kinds keep them in a bucket (nixidae/nixidae#1908): `"s3"` on RustFS, an S3 server on the node, sg1's
  # mode to be; `"file"` in a directory, so the same phase shows the store works apart from where its files
  # are. They run `kubernetes_pod_central.py` alone.
  central ? null,
}:

let
  pods = import ./pods.nix { inherit pkgs lib package; };
  inherit (pods)
    system
    feature
    onceFeature
    krunFeature
    brokenFeature
    siblingFeature
    podBuildFeature
    podBuildUsernsFeature
    rogueFeature
    podFarmFeature
    podNestedFeature
    podEvictFeature
    evictMemory
    buildPodCpu
    seccompRule
    podStoreRoot
    farmRoot
    pod
    pool
    ;
  # The node has 150m left for requests (./pods.nix). Without this a build that ran before asks for what it used, 200m
  # or more. Its pod then waits `schedule_seconds`, half an hour, for a node, and the phase ends first.
  cpu_share = 0.1;
  # Central's `helper` store's: pynixd's own sandbox helper builds it on the node. Central's local store
  # hands a build to the Nix daemon behind it, so without this no arm on the node runs pynixd's helper.
  helperFeature = "pynixd-helper";
  # `kubernetes_sandbox_probe.py`'s builder, and the Python it runs on.
  sandboxProbe = ../../provisioning/sandbox_probe.py;
  # `kubernetes_input_primitives.py`'s measurement, run in the guest on pynixd's interpreter.
  inputPrimitives = ../../provisioning/input_primitives.py;
  probePython = pkgs.python3;
  acceptorPort = 2235;
  sshPort = 2234;
  address = "10.109.0.1";

  # The `bucket` kind's S3 server. Test keys: they guard nothing outside the guest.
  rustfsPort = 9000;
  s3Endpoint = "http://127.0.0.1:${toString rustfsPort}";
  s3Bucket = "central";
  s3AccessKey = "pynixdtestaccess";
  s3SecretKey = "pynixdtestsecretkey0123456789";
  s3Environment = {
    AWS_ACCESS_KEY_ID = s3AccessKey;
    AWS_SECRET_ACCESS_KEY = s3SecretKey;
    AWS_EC2_METADATA_DISABLED = "true";
  };
  centralKey = "/var/lib/pynixd-central-key/central.sec";
  # The key a client substitutes from central with, over ssh-ng.
  clientKey = "/var/lib/pynixd-central-key/client";
  bucketDir = "/var/lib/pynixd-bucket";
  centralRoot = "/var/lib/pynixd-central";
  s3 = central == "s3";
  bucket = central == "s3" || central == "file";
  # What a client reads the bucket through when central is down; a managed central has no bucket.
  fallbackStore =
    if s3 then
      "s3://${s3Bucket}?endpoint=${s3Endpoint}&region=us-east-1"
    else if bucket then
      "file://${bucketDir}"
    else
      "";

in
vivariumLib.mkTest {
  name = "pynixd-provisioning-kubernetes${lib.optionalString krun "-krun"}${
    lib.optionalString (central != null) "-${central}"
  }";
  backend = if krun then "qemu" else "uml";
  vivarium.recipes.kubernetes.enable = true;

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    # `shapes.py`: the derivation shapes the functional suite sends every other builder kind.
    ../../_conftest
  ]
  # The phases reach the API server through the host's kubeconfig (`k8s_api.py`).
  ++ map (module: "${module}/${pkgs.python3.sitePackages}") (
    pkgs.python3.pkgs.requiredPythonModules [ phaseKr8s ]
  );

  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    # `kubernetes_pod_recursive.py`'s builder runs it in the sandbox: an input, so in the pod.
    nix = "${pkgs.nix}";
    inherit
      system
      feature
      onceFeature
      krunFeature
      brokenFeature
      siblingFeature
      podBuildFeature
      podBuildUsernsFeature
      podFarmFeature
      podNestedFeature
      podEvictFeature
      evictMemory
      rogueFeature
      helperFeature
      buildPodCpu
      ;
    kubectl = "${pkgs.kubectl}/bin/kubectl";
    probePython = "${probePython}";
    sandboxProbe = "${sandboxProbe}";
    # `kubernetes_pod_throughput.py`'s largest input closure: in the node's store already, as pynixd's.
    benchLarge = "${package}";
    inputPrimitives = "${inputPrimitives}";
    venvPython = "${package.venv}/lib/venv/bin/python";
    inherit
      fallbackStore
      clientKey
      centralKey
      centralRoot
      ;
    # What a client needs to read the bucket on its own.
    fallbackEnvironment = lib.concatStringsSep " " (
      lib.mapAttrsToList (name: value: "${name}=${value}") (lib.optionalAttrs s3 s3Environment)
    );
    centralSsh = "${address}:${toString sshPort}";
    centralDb = "${centralRoot}/nix/var/nix/db/db.sqlite";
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
      # RustFS runs at OOM score -1000: short of memory, the control plane dies first.
      memory = if krun || s3 then "4096M" else "3072M";
      diskSize = 4096;
      nestedVirtualization = krun;
      lan = {
        network = "pynixd-k8s";
        address = "${address}/24";
      };
      nixDatabase.extraRoots = [
        "${pkgs.busybox}"
        "${pkgs.nix}"
        "${probePython}"
        "${sandboxProbe}"
        "${inputPrimitives}"
      ];
    };
    services.pynixd = {
      enable = true;
      mode = "replace";
      inherit package;
      settings = {
        # A fresh root, not `/`: there pynixd would take the guest's database, whose paths are on disk.
        # The other kinds are the relay with build pods (`tests/modes.toml`).
        stores.local =
          if central == null then
            { managed = false; }
          else
            (lib.mkForce (
              {
                type = "local-socket";
                store_path = centralRoot;
                managed = true;
                # Builds run on build pods, never here: sg1's setting.
                no_schedule = true;
              }
              // lib.optionalAttrs (!bucket) {
                # Signs each output pulled from a pod: the bucket kinds sign with the bucket's key instead.
                nix_config.secret-key-files = [ centralKey ];
              }
              // lib.optionalAttrs bucket {
                bucket =
                  if s3 then
                    {
                      type = "s3-binary-cache";
                      bucket = s3Bucket;
                      endpoint = s3Endpoint;
                      region = "us-east-1";
                      addressing_style = "path";
                      secret_key = centralKey;
                    }
                  else
                    {
                      type = "local-binary-cache";
                      path = bucketDir;
                      secret_key = centralKey;
                    };
              }
            ));
        # The phase's client substitutes from central as an untrusted user.
        ssh_user_keys = lib.mkIf (central != null) [ "${clientKey}.pub" ];
        # The phases read info lines from the journal: `build_pod_done` (pod-farm).
        log_level = "INFO";
        ranking.min_free_bytes = 0;
        # Where a build pod dials. It admits only the keys central grants its pods.
        ssh_host = address;
        ssh_port = sshPort;
        stores.buildpods = {
          type = "kubernetes-build-pods";
          inherit cpu_share;
          templates = [ "buildpod" ];
          central_host = address;
          central_port = sshPort;
          systems = [ system ];
          # The pod's Nix has `ca-derivations` on, and a floating output goes only where a store says so.
          system_features = [
            podBuildFeature
            "recursive-nix"
            "ca-derivations"
          ];
          mandatory_features = [ podBuildFeature ];
        };
        stores.buildpods-userns = {
          type = "kubernetes-build-pods";
          inherit cpu_share;
          templates = [ "buildpod-userns" ];
          central_host = address;
          central_port = sshPort;
          systems = [ system ];
          system_features = [ podBuildUsernsFeature ];
          mandatory_features = [ podBuildUsernsFeature ];
        };
        stores.buildpods-farm = {
          type = "kubernetes-build-pods";
          inherit cpu_share;
          templates = [ "buildpod-farm" ];
          central_host = address;
          central_port = sshPort;
          systems = [ system ];
          # The pod's Nix has `ca-derivations` on, and a floating output goes only where a store says so.
          system_features = [
            podFarmFeature
            "recursive-nix"
            "ca-derivations"
          ];
          mandatory_features = [ podFarmFeature ];
        };
        stores.buildpods-nested = {
          type = "kubernetes-build-pods";
          inherit cpu_share;
          templates = [ "buildpod-nested" ];
          central_host = address;
          central_port = sshPort;
          systems = [ system ];
          system_features = [
            podNestedFeature
            "recursive-nix"
          ];
          mandatory_features = [ podNestedFeature ];
          # One build slot: the outer build holds it while its nested build waits.
          max_connections = 2;
          transfer_connections = 1;
          priority_classes = [
            "pynixd-build"
            "pynixd-build-nested"
          ];
        };
        stores.buildpods-evict = {
          type = "kubernetes-build-pods";
          inherit cpu_share;
          templates = [ "buildpod-evict" ];
          central_host = address;
          central_port = sshPort;
          systems = [ system ];
          system_features = [
            podEvictFeature
            "recursive-nix"
          ];
          mandatory_features = [ podEvictFeature ];
          max_connections = 2;
          transfer_connections = 1;
          priority_classes = [
            "pynixd-build"
            "pynixd-build-nested"
          ];
        };
        stores.helper = {
          type = "local-socket";
          store_path = "/var/lib/pynixd-helper";
          managed = true;
          systems = [ system ];
          system_features = [ helperFeature ];
          mandatory_features = [ helperFeature ];
          # The store's own builder reads its features from its nix.conf, not from the lines above.
          nix_config.system-features = [ helperFeature ];
        };
        stores.roguepods = {
          type = "kubernetes-build-pods";
          inherit cpu_share;
          templates = [ "rogue" ];
          central_host = address;
          central_port = sshPort;
          systems = [ system ];
          system_features = [ rogueFeature ];
          mandatory_features = [ rogueFeature ];
          # The rogue never registers; its pod ends first, and the watch says so.
          register_seconds = 60;
        };
        reverse_acceptor = {
          enabled = true;
          port = acceptorPort;
          authorized_builder_keys = null;
        };
        provisioning = {
          provider = "kubernetes";
          kubernetes = {
            # kubeadm writes it when the `cluster` phase brings the node up; until then a launch fails and waits.
            kubeconfig = "/etc/kubernetes/admin.conf";
            namespace = "default";
            templates = {
              nested.pod = pod config.services.vivarium-k8s.workloadImage feature;
              once.pod = pod config.services.vivarium-k8s.workloadImage onceFeature;
              broken.pod = pod config.services.vivarium-k8s.workloadImage brokenFeature;
              sibling.pod = pod config.services.vivarium-k8s.workloadImage siblingFeature;
              buildpod.pod = pod config.services.vivarium-k8s.workloadImage podBuildFeature;
              buildpod-userns.pod = pod config.services.vivarium-k8s.workloadImage podBuildUsernsFeature;
              buildpod-farm.pod = pod config.services.vivarium-k8s.workloadImage podFarmFeature;
              buildpod-nested.pod = pod config.services.vivarium-k8s.workloadImage podNestedFeature;
              buildpod-evict.pod = pod config.services.vivarium-k8s.workloadImage podEvictFeature;
              rogue.pod = pod config.services.vivarium-k8s.workloadImage rogueFeature;
            }
            // lib.optionalAttrs krun {
              krun.pod = pod config.services.vivarium-k8s.workloadImage krunFeature;
            };
          };
          acceptor_host = address;
          acceptor_port = acceptorPort;
          heartbeat = 5.0;
          pools = [
            (pool "pods" "nested" feature { })
            (pool "once" "once" onceFeature { single_use = true; })
            (pool "broken" "broken" brokenFeature { })
            (pool "sibling" "sibling" siblingFeature { single_use = true; })
          ]
          ++ lib.optional krun (pool "vms" "krun" krunFeature { single_use = true; });
        };
      };
    };
    nix.settings = {
      # `kubernetes_pod_recursive.py` builds a floating content-addressed derivation in a pod.
      experimental-features = [
        "nix-command"
        "ca-derivations"
      ];
      substituters = lib.mkForce [ ];
    };
    # pynixd adds cache.nixos.org whatever nix.conf says; a refused connection answers at once.
    networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
    systemd.tmpfiles.rules = [ seccompRule ];
    # The user-namespaced template's store (`podStoreRoot`): the closure of the template itself, so the copy
    # holds whatever the template names.
    systemd.services.pynixd-podstore =
      let
        template = pkgs.writeText "buildpod-userns-template.json" (
          builtins.toJSON (pod config.services.vivarium-k8s.workloadImage podBuildUsernsFeature)
        );
      in
      {
        wantedBy = [ "multi-user.target" ];
        after = [ "pynixd.service" ];
        wants = [ "pynixd.service" ];
        path = [ config.nix.package ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
        };
        script = ''
          nix --extra-experimental-features nix-command copy --no-check-sigs \
            --to 'local?root=${podStoreRoot}' ${template} \
            ${inputPrimitives} ${pkgs.busybox} ${probePython} ${package}
        '';
      };
    # The farm template's `/nix`: the template's closure, so the pod runs from it, and busybox, the input
    # of `kubernetes_pod_farm.py`'s build.
    systemd.services.pynixd-farm =
      let
        template = pkgs.writeText "buildpod-farm-template.json" (
          builtins.toJSON (pod config.services.vivarium-k8s.workloadImage podFarmFeature)
        );
      in
      {
        wantedBy = [ "multi-user.target" ];
        after = [ "pynixd.service" ];
        wants = [ "pynixd.service" ];
        path = [ config.nix.package ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
        };
        script = ''
          nix --extra-experimental-features nix-command copy --no-check-sigs \
            --to 'local?root=${farmRoot}' ${template} ${pkgs.busybox}
        '';
      };
    networking.firewall.allowedTCPPorts = [
      acceptorPort
      sshPort
    ];

    services.rustfs = lib.mkIf s3 {
      enable = true;
      settings = {
        RUSTFS_ADDRESS = "127.0.0.1:${toString rustfsPort}";
        RUSTFS_CONSOLE_ENABLE = "false";
      };
      environmentFile = toString (
        pkgs.writeText "rustfs-test-keys.env" ''
          RUSTFS_ACCESS_KEY=${s3AccessKey}
          RUSTFS_SECRET_KEY=${s3SecretKey}
        ''
      );
    };
    # The keys and the bucket exist before pynixd starts: it opens the bucket at start.
    systemd.services.pynixd-central-keys = lib.mkIf (central != null) {
      wantedBy = [ "multi-user.target" ];
      requiredBy = [ "pynixd.service" ];
      before = [ "pynixd.service" ];
      after = lib.optional s3 "rustfs.service";
      requires = lib.optional s3 "rustfs.service";
      path = [
        pkgs.rustfs-cli
        pkgs.openssh
        config.nix.package
      ];
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
      };
      script = ''
        mkdir -p ${dirOf centralKey}
        test -e ${centralKey} || nix --extra-experimental-features nix-command key generate-secret \
          --key-name central > ${centralKey}
        test -e ${clientKey} || ssh-keygen -q -t ed25519 -N "" -f ${clientKey}
      ''
      + lib.optionalString s3 ''
        export HOME=/run/pynixd-central-keys
        mkdir -p "$HOME"
        rc alias set rustfs ${s3Endpoint} ${s3AccessKey} ${s3SecretKey}
        rc bucket create --ignore-existing rustfs/${s3Bucket}
      '';
    };
    systemd.services.pynixd.environment = lib.mkIf s3 s3Environment;
    environment.systemPackages = [
      # `input_primitives.py`'s composefs image.
      pkgs.composefs
      pkgs.jq
      pkgs.sqlite
    ]
    ++ lib.optional s3 pkgs.rustfs-cli
    # The phase's client reaches central over ssh-ng.
    ++ lib.optional (central != null) pkgs.openssh;
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
  };

  phases = {
    cluster = {
      script = ../../provisioning/kubernetes_cluster.py;
      after = [ "boot" ];
    };
  }
  // (
    if central != null then
      {
        pod-central = {
          script = ../../provisioning/kubernetes_pod_central.py;
          after = [ "cluster" ];
        };
      }
    else if krun then
      {
        krun = {
          script = ../../provisioning/kubernetes_krun.py;
          after = [ "cluster" ];
        };
      }
    else
      {
        pod = {
          script = ../../provisioning/kubernetes.py;
          after = [ "cluster" ];
        };
        single-use = {
          script = ../../provisioning/kubernetes_single_use.py;
          after = [ "pod" ];
        };
        broken = {
          script = ../../provisioning/kubernetes_broken.py;
          after = [ "single-use" ];
        };
        sibling = {
          script = ../../provisioning/kubernetes_sibling.py;
          after = [ "cluster" ];
        };
        pod-build = {
          script = ../../provisioning/kubernetes_pod_build.py;
          after = [ "cluster" ];
        };
        # Its own phase: the derivation is bigger than a Secret. nixidae/nixidae#1724.
        pod-big-derivation = {
          script = ../../provisioning/kubernetes_pod_big_derivation.py;
          after = [ "cluster" ];
        };
        pod-refused = {
          script = ../../provisioning/kubernetes_pod_refused.py;
          after = [ "cluster" ];
        };
        # After the preemption phase: its build pods beside that phase's took the preemptor's place (measured).
        pod-recursive = {
          script = ../../provisioning/kubernetes_pod_recursive.py;
          after = [ "pod-preempted" ];
        };
        pod-planner = {
          script = ../../provisioning/kubernetes_pod_planner.py;
          after = [ "pod-recursive" ];
        };
        pod-shapes = {
          script = ../../provisioning/kubernetes_pod_shapes.py;
          after = [ "pod-planner" ];
        };
        # After the recursive phase, which runs after the preemption phase, for the same reason.
        pod-farm = {
          script = ../../provisioning/kubernetes_pod_farm.py;
          after = [ "pod-recursive" ];
        };
        pod-preempted = {
          script = ../../provisioning/kubernetes_pod_preempted.py;
          after = [ "cluster" ];
        };
        sandbox-probe = {
          script = ../../provisioning/kubernetes_sandbox_probe.py;
          after = [ "cluster" ];
        };
        # Measures; asserts only that each build log says what each part took. After the probe, so the two do not share the node.
        pod-throughput = {
          script = ../../provisioning/kubernetes_pod_throughput.py;
          after = [ "sandbox-probe" ];
        };
        input-primitives = {
          script = ../../provisioning/kubernetes_input_primitives.py;
          after = [ "cluster" ];
        };
        # After the farm phase, which runs after the preemption phase: a nested pod may evict a build pod.
        pod-nested = {
          script = ../../provisioning/kubernetes_pod_nested.py;
          after = [ "pod-farm" ];
        };
        pod-evicted = {
          script = ../../provisioning/kubernetes_pod_evicted.py;
          after = [ "pod-nested" ];
        };
        # Restarts pynixd, so after every phase that builds.
        pod-left = {
          script = ../../provisioning/kubernetes_pod_left.py;
          after = [
            "broken"
            "sibling"
            "pod-build"
            "pod-refused"
            "pod-evicted"
            "pod-throughput"
            "input-primitives"
          ];
        };
        # Restarts pynixd, as pod-left does.
        pod-owner = {
          script = ../../provisioning/kubernetes_pod_owner.py;
          after = [ "pod-left" ];
        };
      }
  );
}
