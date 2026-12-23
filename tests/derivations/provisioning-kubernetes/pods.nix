# The build pods of the Kubernetes tests: their templates, their builder's
# configuration and the pools. `provisioning-kubernetes` and `ha-build-pods`
# import it.
{
  pkgs,
  lib,
  package,
}:

rec {
  system = pkgs.stdenv.hostPlatform.system;
  feature = "k8s-pod";
  # The single-use pool's: a build that needs it gets a pod of its own.
  onceFeature = "k8s-once";
  krunFeature = "k8s-krun";
  # The broken pool's: its pod exits at start.
  brokenFeature = "k8s-broken";
  # The sibling pool's: the pod's sandbox container runs the build, with no privilege.
  siblingFeature = "k8s-sibling";
  # The build pod store's: central makes a pod for the build, and the pod dials central's SSH listener.
  podBuildFeature = "k8s-podbuild";
  # The same in a user-namespaced pod whose sandbox container has an unmasked /proc: the helper makes a pid
  # namespace and a /proc of its own, as Nix's sandbox does. Pod Security `baseline`, not `restricted`.
  podBuildUsernsFeature = "k8s-podbuild-userns";
  # The rogue store's: its pod pushes a path that is not its output (`kubernetes_rogue_pod.py`).
  rogueFeature = "k8s-rogue";
  # A build pod over a farm: a read-only `/nix` with a database, its lower store (`lower_store`).
  podFarmFeature = "k8s-podfarm";
  farm = feature: feature == podFarmFeature;
  # A build pod store with one slot, whose builds start nested builds on the same store
  # (`kubernetes_pod_nested.py`, nixidae/nixidae#1576).
  podNestedFeature = "k8s-podnested";
  # The same on a store whose pods each request `evictMemory`: the node has room for one, so the nested pod
  # preempts its own outer pod (`kubernetes_pod_evicted.py`).
  podEvictFeature = "k8s-podevict";
  evictMemory = "1400Mi";
  # A pod that runs `pynixd build-pod`.
  buildsOne =
    feature:
    feature == podBuildFeature
    || feature == podBuildUsernsFeature
    || feature == podNestedFeature
    || feature == podEvictFeature
    || farm feature;
  # A pod central makes for one build: nothing in it ends the pod, so central deletes it.
  buildPod = feature: buildsOne feature || feature == rogueFeature;
  # Both run their build in the sandbox container.
  sandboxed = feature: feature == siblingFeature || buildsOne feature;
  rendezvous = "/build/sibling";
  # The sandbox container's profile, relative to the kubelet's seccomp directory.
  seccompName = "pynixd-builder.json";
  # What a build pod requests: `kubernetes_pod_preempted.py` sizes its ordinary pod against it.
  # The node has one CPU, and the control plane's pods request 850m of it (measured).
  buildPodCpu = "100m";
  # The user both containers of a sandboxed pod run as.
  builderUser = "builder";
  builderUid = 1000;
  nss = pkgs.runCommand "pynixd-builder-nss" { } ''
    mkdir -p $out/etc
    cp ${pkgs.dockerTools.fakeNss}/etc/passwd ${pkgs.dockerTools.fakeNss}/etc/group $out/etc/
    chmod u+w $out/etc/*
    echo "${builderUser}:x:${toString builderUid}:${toString builderUid}::/build:/noshell" >> $out/etc/passwd
    echo "${builderUser}:x:${toString builderUid}:" >> $out/etc/group
  '';

  # The builder's pynixd: its own store under /build, no listener but the dial to the controller.
  builderConfig =
    feature:
    pkgs.writeText "pynixd-builder-${feature}.json" (
      builtins.toJSON (
        {
          stores.local = {
            type = "local-socket";
            store_path = "/build";
            managed = true;
          }
          // lib.optionalAttrs (feature == krunFeature) {
            build_vm = {
              memory_mib = 512;
              cpus = 1;
              disk_gib = 4;
            };
          }
          // lib.optionalAttrs (sandboxed feature) {
            sibling_sandbox = rendezvous;
          }
          // lib.optionalAttrs (farm feature) {
            lower_store = "/";
          };
          unix_path = "/build/pynixd.sock";
          ssh_port = null;
          gc_enabled = false;
          # A one-CPU guest's local store scores under the default 0.0, and its disk is under the 2 GiB floor.
          ranking.min_schedule_score = -1.0e9;
          ranking.min_free_bytes = 0;
        }
        # A build pod registers with its job's ticket alone (`pynixd build-pod`).
        // lib.optionalAttrs (!buildsOne feature) {
          reverse_initiator = {
            enabled = true;
            join_ticket = "/run/pynixd-join/ticket";
            systems = [ system ];
            system_features = [ feature ];
            max_jobs = 1;
            reconnect_min_delay = 1.0;
            reconnect_max_delay = 5.0;
          };
        }
      )
    );

  # The node's busybox image: no registry, so the kubelet must not pull.
  pod = image: feature: {
    spec.terminationGracePeriodSeconds = 5;
    # A build pod whose central went away ends here; its sandbox container serves for ever.
    spec.activeDeadlineSeconds = if buildPod feature then 600 else null;
    # Below every ordinary pod: the scheduler preempts a build pod for one, and the kubelet evicts it first.
    spec.priorityClassName = if buildPod feature then "pynixd-build" else null;
    spec.hostUsers = if feature == podBuildUsernsFeature then false else null;
    spec.containers = [
      {
        name = "pynixd";
        inherit image;
        imagePullPolicy = "Never";
        # The scheduler preempts by requests: a pod that requests nothing is never in another's way.
        resources = lib.optionalAttrs (buildPod feature) {
          requests = {
            cpu = buildPodCpu;
          }
          // lib.optionalAttrs (feature == podEvictFeature) { memory = evictMemory; };
        };
        command =
          if feature == brokenFeature then
            [ "${pkgs.coreutils}/bin/false" ]
          else if buildsOne feature then
            [
              "${package}/bin/pynixd"
              "build-pod"
              "/run/pynixd-job"
            ]
          else if feature == rogueFeature then
            [
              "${package.venv}/lib/venv/bin/python"
              "-I"
              "${../../provisioning/kubernetes_rogue_pod.py}"
              "/run/pynixd-job"
            ]
          else
            [
              "${package}/bin/pynixd"
              "daemon"
            ];
        env = [
          {
            name = "PYNIXD_CONFIG";
            value = "${builderConfig feature}";
          }
          # The pod has no nix.conf. The Nix commands pynixd runs need `nix-command`; the pod has no
          # build users and no network to substitute from.
          {
            name = "NIX_CONFIG";
            value = ''
              experimental-features = nix-command${lib.optionalString (buildsOne feature) " recursive-nix ca-derivations"}
              build-users-group =
              substituters =
              system-features = ${feature}${lib.optionalString (buildsOne feature) " recursive-nix"}
            ''
            # The builder has no CAP_SETGID, so the helper cannot drop its groups.
            + lib.optionalString (sandboxed feature) ''
              require-drop-supplementary-groups = false
              trusted-users = root ${builderUser}
            '';
          }
          {
            name = "PATH";
            value = lib.makeBinPath (
              [
                pkgs.nix
                pkgs.coreutils
              ]
              # `nix copy` to an ssh-ng store runs ssh.
              ++ lib.optional (feature == rogueFeature) pkgs.openssh
            );
          }
        ];
        # The `nested` kind: Nix's own sandbox, in namespaces inside the pod's. The `krun` kind needs the
        # node's `/dev/kvm`, which a privileged container sees.
        securityContext =
          if sandboxed feature then
            {
              allowPrivilegeEscalation = false;
              capabilities.drop = [ "ALL" ];
            }
          else
            { privileged = true; };
        volumeMounts = [
          {
            name = "nix-store";
            mountPath = storeMount feature;
            readOnly = true;
          }
          {
            name = "build";
            mountPath = "/build";
          }
          {
            name = "passwd";
            mountPath = "/etc/passwd";
            readOnly = true;
          }
          {
            name = "group";
            mountPath = "/etc/group";
            readOnly = true;
          }
        ];
      }
    ]
    ++ lib.optional (sandboxed feature) {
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
      # No capability: the helper makes the user namespace as the builder, and the rest in it. Root would
      # need CAP_SETFCAP to map its uid 0 (`verify_root_map`, Linux 5.12). RuntimeDefault refuses every
      # `unshare`, a user namespace's too (measured), so the node carries a profile that allows them.
      securityContext = {
        allowPrivilegeEscalation = false;
        capabilities.drop = [ "ALL" ];
        seccompProfile = {
          type = "Localhost";
          localhostProfile = seccompName;
        };
      }
      # The kubelet admits it only with `hostUsers: false`.
      // lib.optionalAttrs (feature == podBuildUsernsFeature) { procMount = "Unmasked"; };
      volumeMounts = [
        {
          name = "nix-store";
          mountPath = storeMount feature;
          readOnly = true;
        }
        {
          name = "build";
          mountPath = "/build";
        }
      ];
    };
    # Both containers run as the builder: the build pods have no root at all.
    spec.securityContext = lib.optionalAttrs (sandboxed feature) {
      runAsUser = builderUid;
      runAsGroup = builderUid;
      runAsNonRoot = true;
      # The sandbox container overrides it with the profile that allows its namespaces.
      seccompProfile.type = "RuntimeDefault";
      # The kubelet gives this group read on the job Secret, which the provider mounts 0400 and root's.
      fsGroup = builderUid;
    };
    spec.volumes =
      let
        root = storeRoot feature;
      in
      [
        {
          name = "nix-store";
          hostPath = {
            path = "${root}${storeMount feature}";
            type = "Directory";
          };
        }
        {
          name = "build";
          emptyDir = { };
        }
        # busybox has no passwd: a uid would have no name, and `trusted-users` names users.
        {
          name = "passwd";
          hostPath = {
            path = "${root}${nss}/etc/passwd";
            type = "File";
          };
        }
        {
          name = "group";
          hostPath = {
            path = "${root}${nss}/etc/group";
            type = "File";
          };
        }
      ];
  };

  /*
    Where a pod's store comes from on the node: the guest's own, or for a user-namespaced pod a copy on
    the guest's ext4 disk. The kubelet idmaps every volume of such a pod, and the guest's /nix/store is an
    overlay over UML's hostfs, which refuses it: "failed to set MOUNT_ATTR_IDMAP on /nix/store: invalid
    argument" (measured). Test packaging only: a real pod has its store in its image or in nixkube's
    volume, which idmaps it (`mountattr.bind_idmapped`).
  */
  podStoreRoot = "/var/lib/pynixd-podstore";
  # The farm's stand-in: a store Nix filled, database and all, mounted read-only as the pod's whole `/nix`.
  # A nixkube farm volume has the same shape, one bind mount per path.
  farmRoot = "/var/lib/pynixd-farm";
  storeRoot =
    feature:
    if feature == podBuildUsernsFeature then
      podStoreRoot
    else if farm feature then
      farmRoot
    else
      "";
  storeMount = feature: if farm feature then "/nix" else "/nix/store";

  pool =
    name: template: feature: extra:
    {
      inherit name template;
      systems = [ system ];
      features = [ feature ];
      mandatory_features = [ feature ];
      max_instances = 1;
      idle_seconds = 15.0;
      idle_max_seconds = 15.0;
      launch_timeout = 300.0;
    }
    // extra;

  # The node's seccomp profile for the sandbox container (`seccompName`).
  seccompRule = "L+ /var/lib/kubelet/seccomp/${seccompName} - - - - ${
    import ../../../nix/builder-seccomp.nix { inherit pkgs; }
  }";
}
