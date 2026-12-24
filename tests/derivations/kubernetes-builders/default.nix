# The ways to run Nix builds on a Kubernetes node, side by side: nixidae/nixidae#1544.
#
# One kubeadm node. Central is a pynixd on the node, and builds nothing itself. Each kind of builder is a store of
# central that only takes builds with the kind's feature, so one client sends the same workload to each:
#
#   pod       a pod per build, unprivileged, its inputs in place on the node (`kubernetes-build-pods`)
#   podhost   the same with `hostNetwork`: no CNI, and with its memory request as its limit (`limit_memory`)
#   pool      one long-lived privileged pod, which copies its inputs in (a provisioning pool)
#   warm      single-use pods that wait for a build (`min_instances`)
#   ds        a DaemonSet pod over a store on the node's disk, with a memory floor
#   mix       `ds` and `podhost`, whichever central chooses: what nixkube's node builders are
#   dstmp     the same with its build directory on tmpfs
#   vm        the same with each build in a krun microVM: needs nested virtualization
#   node      the same in a `system-node-critical` pod with no floor, as builds in nixkube's node pod would be;
#             `evict.py` alone uses it
#   host      pynixd's sandbox in a systemd unit of the node, with a memory floor
#
# `nix run --file . internal.tests.kubernetes-builders.driver -- --out <abs> --offline`.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
  k8sModule,
  phaseKr8s,
}:

let
  system = pkgs.stdenv.hostPlatform.system;
  address = "10.109.0.1";
  acceptorPort = 2235;
  sshPort = 2234;
  # Builds a kind runs at once.
  slots = 16;
  floorMb = 1024;
  # The free memory above the floor under which a builder gets no more builds beside one.
  spareMb =
    let
      asked = builtins.getEnv "PYNIXD_K8S_BUILDERS_SPARE_MB";
    in
    if asked == "" then 1024 else lib.toInt asked;
  # The size of a build of the `share` phase. 512 fits beside the phase's other pod at its largest. 1024 does not fit
  # for sure, so such a build waits until that pod is small.
  buildMb =
    let
      asked = builtins.getEnv "PYNIXD_K8S_BUILDERS_BUILD_MB";
    in
    if asked == "" then 512 else lib.toInt asked;
  builderUid = 1000;
  seccompName = "pynixd-builder.json";
  rendezvous = "/build/sibling";
  keys = "/var/lib/pynixd-builder-keys";
  # The build pods' `/nix`: a store with its database, read in place.
  farmRoot = "/var/lib/pynixd-farm";
  # The store of each DaemonSet, on the node's disk. It holds the inputs already, as nixkube's node store does.
  nodeRoot = kind: "/var/lib/pynixd-node-${kind}";
  # Each leaves the node a little worse, so they run in this order. By hand, a part of them:
  # PYNIXD_K8S_BUILDERS_PHASES=share vivarium run internal.tests.kubernetes-builders --out DIR
  measurements =
    let
      asked = builtins.getEnv "PYNIXD_K8S_BUILDERS_PHASES";
      all = [
        "latency"
        "reserve"
        "memory"
        "share"
        "evict"
      ];
    in
    if asked == "" then all else lib.intersectLists (lib.splitString "," asked) all;
  measured = lib.listToAttrs (
    lib.imap0 (
      i: name:
      lib.nameValuePair name (
        measurement.${name}
        // {
          after = [ (if i == 0 then "builders" else lib.elemAt measurements (i - 1)) ];
        }
      )
    ) measurements
  );
  measurement = {
    latency = {
      script = ../../kubernetes_builders/latency.py;
      description = "small builds, one and many at once, a compile and large inputs, on every kind";
    };
    reserve = {
      script = ../../kubernetes_builders/reserve.py;
      description = "how a builder's memory reaches the scheduler: in-place resize and a placeholder pod";
    };
    memory = {
      script = ../../kubernetes_builders/memory.py;
      description = "a build that eats memory without end, on every kind";
    };
    share = {
      script = ../../kubernetes_builders/share.py;
      description = "more builds than the node holds, beside a pod that grows and shrinks";
    };
    evict = {
      script = ../../kubernetes_builders/evict.py;
      description = "a node short of memory because of builds: whom the kubelet evicts, by the builder's class";
    };
  };
  daemonSets = [
    "ds"
    "dstmp"
    "vm"
    "node"
  ];

  inherit (pkgs) bash;
  # What the workloads read. `builders_client.py` names them by these settings.
  inputs = {
    busybox = "${pkgs.busybox}";
    bash = "${bash}";
    stdenv = "${pkgs.stdenv}";
    helloSrc = "${pkgs.hello.src}";
    # The large input closure.
    large = "${package}";
  };

  nss = pkgs.runCommand "pynixd-builder-nss" { } ''
    mkdir -p $out/etc
    cp ${pkgs.dockerTools.fakeNss}/etc/passwd ${pkgs.dockerTools.fakeNss}/etc/group $out/etc/
    chmod u+w $out/etc/*
    echo "builder:x:${toString builderUid}:${toString builderUid}::/build:/noshell" >> $out/etc/passwd
    echo "builder:x:${toString builderUid}:" >> $out/etc/group
  '';

  builderConfig =
    kind: local: extra:
    pkgs.writeText "pynixd-builder-${kind}.json" (
      builtins.toJSON (
        {
          stores.local = {
            type = "local-socket";
            store_path = "/build";
            managed = true;
          }
          // local;
          unix_path = "/run/pynixd.sock";
          ssh_port = null;
          gc_enabled = false;
          log_level = "INFO";
          ranking.min_schedule_score = -1.0e9;
          ranking.min_free_bytes = 0;
        }
        // extra
      )
    );

  initiator = extra: {
    reverse_initiator = {
      enabled = true;
      systems = [ system ];
      reconnect_min_delay = 1.0;
      reconnect_max_delay = 5.0;
    }
    // extra;
  };

  configs = {
    pod = builderConfig "pod" {
      sibling_sandbox = rendezvous;
      lower_store = "/";
    } { unix_path = "/build/pynixd.sock"; };
    pool = builderConfig "pool" { } (initiator {
      join_ticket = "/run/pynixd-join/ticket";
      system_features = [ "pool" ];
      max_jobs = slots;
    });
    warm = builderConfig "warm" { } (initiator {
      join_ticket = "/run/pynixd-join/ticket";
      system_features = [ "warm" ];
      max_jobs = 1;
    });
  }
  // lib.genAttrs daemonSets (
    kind:
    builderConfig kind
      (
        {
          pressure =
            lib.optionalAttrs (kind != "node") {
              memory_floor_mb = floorMb;
              shared_cgroup = "/sys/fs/cgroup/kubepods.slice";
            }
            // lib.optionalAttrs (kind == "ds") {
              pod_request = {
                selector = "app=builder-room";
                container = "room";
                lower_after = 5.0;
              };
            };
        }
        // lib.optionalAttrs (kind == "vm") {
          build_vm = {
            memory_mib = 2048;
            cpus = 2;
          };
        }
      )
      (initiator {
        acceptor_host = address;
        acceptor_port = acceptorPort;
        store_id = kind;
        system_features = featuresOf kind;
        max_jobs = slots;
        server_host_key_paths = [ "/keys/builder" ];
        controller_keys = [ "/keys/central.pub" ];
      })
  );

  featuresOf =
    kind:
    [ kind ]
    ++ lib.optional (lib.elem kind [
      "ds"
      "podhost"
    ]) "mix";

  env = kind: feature: [
    {
      name = "PYNIXD_CONFIG";
      value = "${configs.${kind}}";
    }
    {
      name = "NIX_CONFIG";
      value = ''
        experimental-features = nix-command
        build-users-group =
        substituters =
        system-features = ${toString (featuresOf feature)}
      ''
      + lib.optionalString (kind == "pod") ''
        require-drop-supplementary-groups = false
        trusted-users = root builder
      ''
      + lib.optionalString (kind == "dstmp") ''
        build-dir = /scratch
      ''
      # The store ends with its pod: a crash that loses a file loses the store.
      + lib.optionalString (kind == "pool" || kind == "warm") ''
        fsync-metadata = false
      '';
    }
    {
      name = "PATH";
      value = lib.makeBinPath [
        pkgs.nix
        pkgs.coreutils
      ];
    }
  ];

  hostPath = name: path: {
    inherit name;
    hostPath = { inherit path; };
  };
  mount = name: mountPath: { inherit name mountPath; };
  readOnly = name: mountPath: { inherit name mountPath; } // { readOnly = true; };

  nssMounts = [
    (readOnly "passwd" "/etc/passwd")
    (readOnly "group" "/etc/group")
  ];
  nssVolumes = root: [
    (hostPath "passwd" "${root}${nss}/etc/passwd")
    (hostPath "group" "${root}${nss}/etc/group")
  ];

  # A pod per build: pynixd beside a sandbox container, neither with a capability.
  buildPod =
    image:
    { feature, hostNetwork }:
    let
      unprivileged = {
        allowPrivilegeEscalation = false;
        capabilities.drop = [ "ALL" ];
      };
      mounts = [
        (readOnly "nix" "/nix")
        (mount "build" "/build")
      ];
    in
    {
      spec = {
        inherit hostNetwork;
        terminationGracePeriodSeconds = 5;
        activeDeadlineSeconds = 600;
        priorityClassName = "pynixd-build";
        securityContext = {
          runAsUser = builderUid;
          runAsGroup = builderUid;
          runAsNonRoot = true;
          seccompProfile.type = "RuntimeDefault";
          fsGroup = builderUid;
        };
        containers = [
          {
            name = "pynixd";
            inherit image;
            imagePullPolicy = "Never";
            command = [
              "${package}/bin/pynixd"
              "build-pod"
              "/run/pynixd-job"
            ];
            env = env "pod" feature;
            resources.requests.cpu = "100m";
            securityContext = unprivileged;
            volumeMounts = mounts ++ nssMounts;
          }
          {
            name = "sandbox";
            inherit image;
            imagePullPolicy = "Never";
            command = [
              "${package.venv}/lib/venv/bin/python"
              "-I"
              "-m"
              "pynixd_store.builder.sibling"
              "run"
              rendezvous
            ];
            resources.requests.memory = "256Mi";
            securityContext = unprivileged // {
              seccompProfile = {
                type = "Localhost";
                localhostProfile = seccompName;
              };
            };
            volumeMounts = mounts;
          }
        ];
        volumes = [
          (hostPath "nix" "${farmRoot}/nix")
          {
            name = "build";
            emptyDir = { };
          }
        ]
        ++ nssVolumes farmRoot;
      };
    };

  # A pod whose pynixd builds in its own sandbox, nested in the pod's.
  privilegedPod =
    image: kind:
    {
      mounts ? [ ],
      volumes ? [ ],
      build,
    }:
    {
      terminationGracePeriodSeconds = 5;
      containers = [
        {
          name = "pynixd";
          inherit image;
          imagePullPolicy = "Never";
          command = [
            "${package}/bin/pynixd"
            "daemon"
          ];
          env = env kind kind ++ [
            {
              name = "KUBE_NODE_NAME";
              valueFrom.fieldRef.fieldPath = "spec.nodeName";
            }
          ];
          resources.requests = {
            cpu = "100m";
            memory = "128Mi";
          };
          securityContext.privileged = true;
          volumeMounts = [
            (readOnly "nix-store" "/nix/store")
            (mount "build" "/build")
          ]
          ++ nssMounts
          ++ mounts;
        }
      ];
      volumes = [
        (hostPath "nix-store" "/nix/store")
        ({ name = "build"; } // build)
      ]
      ++ nssVolumes ""
      ++ volumes;
    };

  daemonSet =
    image: kind:
    let
      labels.app = "builder-${kind}";
    in
    {
      apiVersion = "apps/v1";
      kind = "DaemonSet";
      metadata = {
        name = "builder-${kind}";
        namespace = "default";
      };
      spec = {
        selector.matchLabels = labels;
        template = {
          metadata = { inherit labels; };
          spec =
            privilegedPod image kind {
              build.hostPath.path = nodeRoot kind;
              mounts = [
                (readOnly "keys" "/keys")
              ]
              ++ lib.optional (kind == "dstmp") (mount "scratch" "/scratch");
              volumes = [
                (hostPath "keys" keys)
              ]
              ++ lib.optional (kind == "dstmp") {
                name = "scratch";
                emptyDir.medium = "Memory";
              };
            }
            // {
              priorityClassName = if kind == "node" then "system-node-critical" else "pynixd-builder";
              serviceAccountName = "pynixd-builder";
            };
        };
      };
    };

  # What lets a builder say what its builds hold (`pod_request`).
  resizer =
    let
      metadata = {
        name = "pynixd-builder";
        namespace = "default";
      };
    in
    [
      {
        apiVersion = "v1";
        kind = "ServiceAccount";
        inherit metadata;
      }
      {
        apiVersion = "rbac.authorization.k8s.io/v1";
        kind = "Role";
        inherit metadata;
        rules = [
          {
            apiGroups = [ "" ];
            resources = [ "pods" ];
            verbs = [ "list" ];
          }
          {
            apiGroups = [ "" ];
            resources = [ "pods/resize" ];
            verbs = [ "patch" ];
          }
        ];
      }
      {
        apiVersion = "rbac.authorization.k8s.io/v1";
        kind = "RoleBinding";
        inherit metadata;
        roleRef = {
          apiGroup = "rbac.authorization.k8s.io";
          kind = "Role";
          name = "pynixd-builder";
        };
        subjects = [
          {
            kind = "ServiceAccount";
            name = "pynixd-builder";
            namespace = "default";
          }
        ];
      }
    ];

  # The placeholder whose memory request is what the builds of `ds` hold.
  room =
    let
      labels.app = "builder-room";
    in
    {
      apiVersion = "apps/v1";
      kind = "DaemonSet";
      metadata = {
        name = "builder-room";
        namespace = "default";
      };
      spec = {
        selector.matchLabels = labels;
        template = {
          metadata = { inherit labels; };
          spec = {
            priorityClassName = "pynixd-room";
            terminationGracePeriodSeconds = 0;
            containers = [
              {
                name = "room";
                inherit image;
                imagePullPolicy = "Never";
                command = [
                  "sleep"
                  "infinity"
                ];
                resources.requests.memory = "1Mi";
              }
            ];
          };
        };
      };
    };

  image = "vivarium.test/busybox:1";
  daemonSetFile = pkgs.writeText "builder-daemonsets.json" (
    builtins.toJSON (resizer ++ [ room ] ++ map (daemonSet image) daemonSets)
  );
  podTemplate = buildPod image {
    feature = "pod";
    hostNetwork = false;
  };
  # A farm holds what its pod runs and the workloads' inputs.
  farmClosure = pkgs.writeText "farm-closure" (
    builtins.toJSON [
      podTemplate
      inputs
    ]
  );

  podStore = feature: {
    type = "kubernetes-build-pods";
    templates = [ feature ];
    central_host = address;
    central_port = sshPort;
    systems = [ system ];
    system_features = featuresOf feature;
    mandatory_features = lib.optional (feature != "podhost") feature;
    max_connections = slots;
  };
  pool =
    name: extra:
    {
      inherit name;
      template = name;
      systems = [ system ];
      features = [ name ];
      mandatory_features = [ name ];
      min_instances = 1;
      launch_timeout = 300.0;
    }
    // extra;
in
vivariumLib.mkTest {
  name = "pynixd-kubernetes-builders";
  backend = "qemu";
  vivarium.recipes.kubernetes.enable = true;

  pythonPath = [
    ../../daemon/helpers
    ../../provisioning
    ../../kubernetes_builders
  ]
  ++ map (module: "${module}/${pkgs.python3.sitePackages}") (
    pkgs.python3.pkgs.requiredPythonModules [ phaseKr8s ]
  );

  defaults = vivariumLib.settingsClosure;
  settings = inputs // {
    inherit system slots daemonSets;
    inherit buildMb floorMb;
    daemonSetFile = "${daemonSetFile}";
    client = "${../../kubernetes_builders/builders_client.py}";
    watch = "${../../kubernetes_builders/builders_watch.py}";
    python = "${pkgs.python3}/bin/python3";
    inherit image;
  };

  nodes.cp =
    { config, ... }:
    {
      imports = [
        ../../../nix/nixos/default.nix
        k8sModule
      ];
      services.vivarium-k8s = {
        enable = true;
        role = "control-plane";
      };
      vivarium = {
        memory = "7168M";
        cpus = 8;
        nestedVirtualization = true;
        diskSize = 20480;
        lan = {
          network = "pynixd-k8s";
          address = "${address}/24";
        };
        nixDatabase.extraRoots = lib.attrValues inputs;
      };
      services.pynixd = {
        enable = true;
        mode = "replace";
        inherit package;
        settings = {
          log_level = "INFO";
          ranking.min_schedule_score = -1.0e9;
          ranking.min_free_bytes = 0;
          pressure.min_available_memory_mb = spareMb;
          ssh_host = address;
          ssh_port = sshPort;
          stores = {
            pod = podStore "pod";
            podhost = podStore "podhost" // {
              limit_memory = true;
              # Of `mix`: a build pod takes what the DaemonSet cannot hold, never what waits for it.
              last_resort = true;
              pod_memory_bytes = 2 * 1024 * 1024 * 1024;
            };
            host = {
              type = "local-socket";
              store_path = "/var/lib/pynixd-host";
              managed = true;
              systems = [ system ];
              system_features = [ "host" ];
              mandatory_features = [ "host" ];
              max_connections = slots;
              pressure.memory_floor_mb = floorMb;
              nix_config.system-features = [ "host" ];
            };
          };
          reverse_acceptor = {
            enabled = true;
            port = acceptorPort;
            host_key_path = "${keys}/central";
            authorized_builder_keys = [ "${keys}/builder.pub" ];
          };
          provisioning = {
            provider = "kubernetes";
            kubernetes = {
              kubeconfig = "/etc/kubernetes/admin.conf";
              namespace = "default";
              templates = {
                pod = {
                  pod = podTemplate;
                  build_container = "sandbox";
                };
                podhost = {
                  pod = buildPod image {
                    feature = "podhost";
                    hostNetwork = true;
                  };
                  build_container = "sandbox";
                };
                pool.pod.spec = privilegedPod image "pool" { build.emptyDir = { }; };
                warm.pod.spec = privilegedPod image "warm" { build.emptyDir = { }; };
              };
            };
            acceptor_host = address;
            acceptor_port = acceptorPort;
            heartbeat = 5.0;
            pools = [
              (pool "pool" { inherit slots; })
              (pool "warm" {
                single_use = true;
                min_instances = 4;
                max_instances = slots;
              })
            ];
          };
        };
      };
      nix.settings = {
        experimental-features = [ "nix-command" ];
        substituters = lib.mkForce [ ];
      };
      networking.hosts."127.0.0.1" = [ "cache.nixos.org" ];
      networking.firewall.allowedTCPPorts = [
        acceptorPort
        sshPort
      ];
      # A node's disk with a write cache that outlives a power cut: an fsync, etcd's too, costs 1 ms. With barriers
      # each is the host's own: 67 ms at p50 on a busy one, measured, and every kind that copies a store waits for them.
      fileSystems."/".options = [ "barrier=0" ];
      systemd.tmpfiles.rules = [
        "L+ /var/lib/kubelet/seccomp/${seccompName} - - - - ${
          import ../../../nix/builder-seccomp.nix { inherit pkgs; }
        }"
      ];
      systemd.services.pynixd-builder-keys = {
        wantedBy = [ "multi-user.target" ];
        requiredBy = [ "pynixd.service" ];
        before = [ "pynixd.service" ];
        path = [ pkgs.openssh ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
        };
        script = ''
          mkdir -p ${keys}
          for key in central builder; do
            test -e ${keys}/$key || ssh-keygen -q -t ed25519 -N "" -f ${keys}/$key
          done
        '';
      };
      # The builds of `host` go below pynixd's unit.
      systemd.services.pynixd.serviceConfig.Delegate = true;
      # The farm of the build pods, and each DaemonSet's store.
      systemd.services.pynixd-node-stores = {
        wantedBy = [ "multi-user.target" ];
        after = [ "pynixd.service" ];
        wants = [ "pynixd.service" ];
        path = [ config.nix.package ];
        serviceConfig = {
          Type = "oneshot";
          RemainAfterExit = true;
        };
        script = lib.concatMapStrings (root: ''
          nix copy --no-check-sigs --to 'local?root=${root}' ${farmClosure}
        '') ([ farmRoot ] ++ map nodeRoot daemonSets);
      };
      environment.systemPackages = [
        pkgs.jq
        pkgs.python3
      ];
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
    builders = {
      script = ../../kubernetes_builders/builders_up.py;
      after = [ "cluster" ];
      description = "the DaemonSets, and one build on every kind";
    };
  }
  // measured;
}
