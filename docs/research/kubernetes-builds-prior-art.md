# Prior art and platform facts: Nix builds in Kubernetes

Read on 2026-12-24. Nothing here was measured by us. **[guess]** marks an inference that no source states.

Source roots (path:line refers to these versions):

| Prefix | Source |
| --- | --- |
| `K:` | kubernetes v1.37.3 (the version in our nixpkgs), <https://github.com/kubernetes/kubernetes/tree/v1.37.3> |
| `KF:` | `K:pkg/features/kube_features.go` |
| `CD:` | containerd v2.4.1, <https://github.com/containerd/containerd/tree/v2.4.1> |
| `CR:` | CRI-O v1.37.5, <https://github.com/cri-o/cri-o/tree/v1.37.5> |
| `CG:` | Linux v6.18 `Documentation/admin-guide/cgroup-v2.rst`, <https://www.kernel.org/doc/html/v6.18/admin-guide/cgroup-v2.html> |
| `MC:` | Linux v6.18 `mm/memcontrol.c` |
| `NL:` | nativelink v1.8.7, <https://github.com/TraceMachina/nativelink/tree/v1.8.7> |

## 0. The five facts that matter most

1. **The kubelet never evicts a `system-node-critical` pod. It evicts the neighbours instead.** nixkube's node DaemonSet has that class (`nixkube/kubenix/daemonset.nix:230`). See 2a.
2. **An OOM kill can take the whole container, all builds included.** The kubelet sets `memory.oom.group=1` on each container cgroup, and the kernel kills the *highest* group with that flag inside the OOM domain. A build with its own `memory.max` dies alone. An OOM at the pod limit or of the whole node does not. See 2d.
3. **Builds in that DaemonSet inherit `oom_score_adj` -997**, so in a node-wide OOM the kernel prefers other victims. pynixd must raise it for each build. See 2d.
4. **`memory.high` slows a fast allocator strongly, but never kills it.** A second program must kill it. `memory.max` is the only limit in the kernel that kills. See 3.
5. **BuildBuddy already runs the design that we weigh** (a privileged, long-lived pod with one cgroup or VM per action, its own scheduler and its own OOM killer), but as a Deployment that requests its full size. See 1.

## 1. How others run builds

| System | Unit in Kubernetes / on a worker | Sandbox | Memory bound of one build, and OOM | How capacity is known |
| --- | --- | --- | --- | --- |
| **Hydra** (Rust queue runner + builder) | Long-lived builder daemon per machine; NixOS modules, no Kubernetes [1] | Nix's own | None per build in the builder. The unit has `ManagedOOMPreference=avoid` [2] | The builder reports load, PSI and free disk. The runner sends no job when a limit is passed: default 4 jobs, CPU PSI 75, memory `full avg10` 80, 10 % free disk [3][4] |
| **Garnix** | Own NixOS servers, no Kubernetes in its repository [5] | Nix's own for builds. Actions run in a krun microVM with `--memory 4G` [6] | Evaluation is limited to 4 GB [7]. No build limit found | Not found |
| **nixbuild.net** | A service; one KVM VM per build [8] | The VM | Memory from the history of similar builds. An OOM build restarts with more, up to 5 times [9][10]. Over 95 % of memory counts as OOM [11] | Its own scheduler. CPU threads are not shared [8] |
| **Nix in Tekton** | One pod per Task [12]. No official Nix task found; people run `nixos/nix` in a step [13] | Often none in a container **[guess]** | Pod limits | kube-scheduler |
| **Buildbarn** | Deployment of worker + runner pairs, 8 replicas in the example, runner as uid 65534 [14] | Optional chroot. No cgroup code: grep for `cgroup` in its Go sources finds none | None per action. The operator sizes the worker | `concurrency` per runner, and `size_class` when workers differ in size [15] |
| **BuildBuddy** | Deployment, `privileged: true`, 30 CPU / 110 Gi requests = limits by default [16][17] | OCI (crun based), Firecracker, podman, or none [18] | Optional `memory.max` per task from its estimate; `memory_oom_group` true by default [18]. Own OOM killer, off by default: polls each 1 s, acts at 95 %, kills first the tasks above their estimate [19]. The retry gets 1.2 x the observed memory [18] | The executor gets its size from its own `limits.memory` through `resourceFieldRef` [20]. Its own scheduler packs tasks by measured or predicted size [21] |
| **EngFlow** | Long-lived workers with N executors each; finds peers through Kubernetes [22] | `linux-sandbox`, may need privileged mode [23]. Docker isolation does not work on Kubernetes [24] | `ram=` per executor in `--worker_config` [22] | Static executors with fixed CPU and RAM |
| **NativeLink** | Deployment of workers [25] | Optional PID and mount namespaces | No cgroup. It samples PSS and kills the process group after two samples over the reservation, or one sample over twice it (`NL:nativelink-config/src/cas_server.rs:1036`). A killed action is queued again with more memory (`NL:nativelink-config/src/schedulers.rs:602`) | Reads `cpu.max` and `memory.max` of its own cgroup (`cas_server.rs:891`). A worker that reports too little free memory is skipped (`schedulers.rs:342`) |
| **BuildKit, buildx driver** | Deployment (StatefulSet with a PVC), long-lived, `privileged` by default [26][27] | runc per step. Rootless needs seccomp and AppArmor `Unconfined` and `--oci-worker-no-process-sandbox` [28] | Pod limit only; no option per step in the driver [26] | `max-parallelism` in `buildkitd.toml` [29] |
| **Bazel dynamic execution** | Not a Kubernetes runner: it races a local and a remote run of one action and cancels the loser [30] | Bazel sandbox | `--experimental_sandbox_memory_limit_mb`, with cgroups, default 0 = off [31] | `--local_resources` on the host **[guess]** |
| **GitHub ARC** | One new pod per job; `minRunners` keeps idle pods warm [32] | None. dind needs a privileged pod [32] | Pod limits | kube-scheduler |
| **GitLab Runner** | One pod per job. Pause pods reserve capacity [33] | None | Container or pod limits; jobs may override up to a maximum [33] | kube-scheduler. Experimental `preemptive_mode` takes a job only when a pause pod is scheduled [33] |
| **Kaniko** | One pod per image build, unprivileged. **Archived** [34] | None: builds in its own root filesystem | Pod limits | kube-scheduler |
| **Coder envbuilder** | One pod per environment. Maintenance mode [35] | None | Pod limits | kube-scheduler |
| **nix-csi** | Now nixkube. At first it built on the node that ran the pod, in the DaemonSet. Its author then planned Jobs, to place builds elsewhere [36] | Nix's own | None found | None |
| **nix-snapshotter** | A containerd plugin on the node. It fetches or builds image paths there [37] | Nix's own **[guess]** | None found | Not visible to Kubernetes **[guess]** |
| **Determinate / FlakeHub** | Its action starts a daemon in the CI pod (ARC works) [38]. No product that places builds in Kubernetes found | Nix's own | Pod limits | kube-scheduler |

**Pattern.** General CI (ARC, GitLab, Tekton) uses one pod per job, because a job is minutes long. Remote execution (Buildbarn, BuildBuddy, EngFlow, NativeLink) uses long-lived workers, because an action is seconds long. All of the latter schedule for themselves inside a fixed pod size. **None that we read uses a DaemonSet.** Kube-scheduler stays correct only if the operator sets the pod's requests: BuildBuddy's chart does (requests = limits), while the example manifests of Buildbarn [14] and NativeLink [25] set no resources at all.

**Nix itself.** With `use-cgroups`, Nix creates and chowns a cgroup `nix-build@<hash>-<owner>` per build ([linux-derivation-builder.cc](https://github.com/NixOS/nix/blob/master/src/libstore/linux/build/linux-derivation-builder.cc) lines 518-567, master). A grep for `memory.` in that file finds nothing: Nix sets no memory limit.

**Talos** has its own OOM controller, not systemd-oomd. It samples PSI each 500 ms and triggers on stalls of the system and runtime cgroups. It ranks a cgroup that has a `memory.max` at 0, so it prefers unlimited pods ([constants.go](https://github.com/siderolabs/talos/blob/main/pkg/machinery/constants/constants.go) lines 1551-1564, main).

## 2. Kubernetes

### a. Eviction and critical pods
- Critical = static, mirror, or priority >= `SystemCriticalPriority` (`K:pkg/kubelet/types/pod_update.go:158-187`). `system-node-critical` qualifies, for DaemonSet pods too.
- `evictPod` refuses a critical pod and returns false (`K:pkg/kubelet/eviction/eviction_manager.go:633-639`). The loop then tries the next pod in the ranking (`:428` on). So **a build that eats memory inside a critical DaemonSet makes the kubelet evict innocent pods**, one per pass, and the build goes on.
- The same function guards the `emptyDir` and ephemeral-storage limits (`:559`, `:587`, `:622`): they do not act on a critical pod.
- A critical pod is also admitted under pressure (`:157`).
- Without a critical class, eviction kills the whole pod, so all builds in it die, and store mounts too if one pod does both. The controller deletes the failed pod and makes a new one, with a backoff (`K:pkg/controller/daemon/daemon_controller.go`, `podsShouldBeOnNode`).

### b. Eviction timing and ranking
- The interval is `evictionMonitoringPeriod` = 10 s (`K:pkg/kubelet/kubelet.go:197`). `housekeepingPeriod` is another thing: 2 s (`:183`).
- `kernelMemcgNotification` **does nothing on cgroup v2**: the kubelet returns a disabled notifier (`K:pkg/kubelet/eviction/threshold_notifier_linux.go:51-57`; [issue 106331](https://github.com/kubernetes/kubernetes/issues/106331)).
- Default hard threshold: `memory.available` < 100Mi (`K:pkg/kubelet/eviction/defaults_linux.go:23`).
- At 52 GB in 90 s (0.58 GB/s), about 5.8 GB arrives between two polls. The kubelet cannot catch it with default settings. The arithmetic is ours.
- Memory ranking: pods over their request first, then lower priority, then the most use above the request (`K:pkg/kubelet/eviction/helpers.go:819-820`). It kills at most one pod per pass.

### c. In-place resize
- `InPlacePodVerticalScaling`: GA and locked on in 1.35 (`KF:1698-1702`). Pod-level resources: beta, on since 1.34 (`KF:1965`). Their resize: beta, on since 1.36 (`KF:1693`).
- **A DaemonSet pod keeps its resize.** The controller compares the revision hash label (`K:pkg/controller/daemon/util/daemonset_util.go:165-171`) and the DaemonSet's own template (`K:pkg/controller/daemon/update.go:493-526`), never the pod's resources. A grep for `resize` in that controller finds nothing. A *new* pod (update, node reboot, eviction) starts from the template again.
- The scheduler counts max(spec, allocated, actual). For an *Infeasible* resize it leaves out the spec (`K:staging/src/k8s.io/component-helpers/resource/helpers.go:302-328`). So a **Deferred resize already reserves its new size**, although the kubelet has not granted it.
- Infeasible comes only from swap, static CPU or memory manager, a memory-backed volume, or a gate that is off (`K:pkg/kubelet/allocation/handlers.go:56-108`). All other refusals, too little room included, become Deferred (`K:pkg/kubelet/status/status_manager.go:324-327`).
- Deferred resizes are retried on events, and by timer: 30 s, then 3 min (`K:pkg/kubelet/allocation/allocation_manager.go:51-52`). Order: priority class, then QoS (`:298-299`).
- Nothing is preempted for a resize. `InPlacePodVerticalScalingSchedulerPreemption` is alpha and off (`KF:1721`).
- The kubelet refuses to lower a memory limit below current use (`K:pkg/kubelet/kuberuntime/kuberuntime_manager.go:1193-1214`). Raising is safe; lowering may wait.
- A resize must not change the QoS class or remove a request or limit (`K:pkg/apis/core/validation/validation.go:6507`, `:6551`).
- API cost: one write to `pods/resize` (`K:pkg/registry/core/rest/storage_core.go:262`), plus status patches and an event from the kubelet, sent to each pod watcher. **[guess]** Too much per small build; fine per batch of builds.

### d. MemoryQoS and OOM groups
- `MemoryQoS`: beta and **on by default in 1.37** (`KF:1845-1848`), but with defaults it writes no protection and no throttle. `memoryThrottlingFactor` is nil, so no `memory.high`; `memoryReservationPolicy` is `None`, so no `memory.min` or `memory.low` (`K:staging/src/k8s.io/kubelet/config/v1beta1/types.go:899-917`).
- With `TieredReservation`: Guaranteed pods get `memory.min`, Burstable pods `memory.low`, equal to the request (`K:pkg/kubelet/kuberuntime/kuberuntime_container_linux.go:207-214`). With a factor: `memory.high` = request + factor x (limit or allocatable - request) (`:240-255`).
- The kubelet writes `memory.oom.group=1` on each container unless `singleProcessOOMKill` is true (`:394-400`). On cgroup v2 the default is false (`types.go:422-430`), so the group kill is on.
- The kernel walks from the victim up to the OOM domain and takes the **highest** cgroup with the flag (`MC:1690-1735`). What this gives for builds in sub-cgroups of the DaemonSet container:

| Where the limit is hit | OOM domain | What dies |
| --- | --- | --- |
| `memory.max` of the build cgroup | build cgroup | That build only (set `memory.oom.group=1` on it, or one process dies) |
| Limit of the container or pod | container or pod | pynixd and every build |
| Whole node, victim is a build | root | pynixd and every build |

- Ways out, each needs a test: `singleProcessOOMKill: true` on the kubelet; pynixd writes 0 to its own container's `memory.oom.group` (a resize may write 1 again, `:338-340`, `:394`) **[guess]**; or builds outside the container's cgroup.
- `oom_score_adj`: -997 for node-critical and Guaranteed pods, 1000 for BestEffort (`K:pkg/kubelet/qos/policy.go:47-59`). A child inherits it (Linux v6.18 `kernel/fork.c:1699`). A process may raise its own value without privilege.

### e. Swap
- `NodeSwap`: GA and locked on in 1.34 (`KF:1914`). The default behaviour is `NoSwap` (`types.go:1069-1072`).
- `LimitedSwap` gives swap only to Burstable containers with a request that differs from the limit, in proportion to the request. **Critical pods get none** (`kuberuntime_container_linux.go:305-328`).
- A container with swap cannot resize its memory in place unless its `resizePolicy` restarts it (`K:pkg/kubelet/allocation/handlers.go:127-159`).

### f. Ephemeral storage
- Counted: writable layers, logs, and `emptyDir` on disk, ConfigMap and gitRepo volumes (`K:pkg/volume/util/util.go:494-498`; sum in `K:pkg/kubelet/stats/helper.go:434-461`).
- **`hostPath` is not measured** (`MetricsNil`, `K:pkg/volume/hostpath/host_path.go:215`). It affects only the node's free space, so it can start DiskPressure eviction, which again skips a critical pod.
- `emptyDir` is measured by a directory scan (`K:pkg/volume/emptydir/empty_dir.go:182`), each minute by default (`K:pkg/kubelet/apis/config/v1beta1/defaults.go:162-163`). A scan misses deleted files that are still open ([docs](https://kubernetes.io/docs/concepts/storage/ephemeral-storage/)).
- Project quotas (`LocalStorageCapacityIsolationFSQuotaMonitoring`): beta, **off** (`KF:1819-1822`). They monitor; they do not enforce (same docs). For a hard limit on `/build`, pynixd must set project quotas itself (XFS, ext4) or use a volume of fixed size.

### g. Cgroup namespace and delegation
- A **privileged** container gets **no** private cgroup namespace on cgroup v2: containerd `CD:internal/cri/server/container_create.go:765-771`, CRI-O `CR:server/container_create.go:2142-2144`. It sees the host's tree and must find itself through `/proc/self/cgroup`.
- Its `/sys/fs/cgroup` is read-write: `CD:pkg/oci/spec_opts.go:1427-1433`, CRI-O in the `ctr.Privileged()` branch at `CR:server/container_create_linux.go:1080`.
- An unprivileged container gets a private namespace, mounted read-only. containerd's `cgroup_writable` (default false, `CD:docs/cri/config.md:562`) or CRI-O's annotation `cgroup2-mount-hierarchy-rw.crio.io` (`CR:pkg/annotations/v2/annotations.go:13`) makes it writable. **Per-build cgroups thus do not need a privileged pod**, only node configuration.
- With the systemd driver, runc sets `Delegate=true` on the container *scope* (`opencontainers/cgroups` `systemd/v2.go:313-314`). systemd does not support delegation on *slices* ([CGROUP_DELEGATION.md](https://github.com/systemd/systemd/blob/v262/docs/CGROUP_DELEGATION.md) lines 216-219, 394). So build cgroups belong below the container's scope, not beside it in the pod's slice.
- "No internal processes": pynixd must first move itself to a child cgroup, then enable controllers (`CG:506-517`). BuildBuddy does this: `child_cgroups_enabled` and `child_cgroups_move_tini` [18].
- The kubelet's cleanup destroys only cgroups of pods that should not run (`K:pkg/kubelet/kubelet_pods.go:2909-2939`). We found no code that removes unknown children of a *live* pod. When the pod is gone, it kills every process below the pod's cgroup (`K:pkg/kubelet/cm/pod_container_manager_linux.go:183-237`). So **a build cannot outlive its pod there**.

### h. DRA, topology, Kueue
- `DynamicResourceAllocation`: GA in 1.34 (`KF:1579-1583`). `DRAConsumableCapacity`: beta, on since 1.36 (`KF:1457-1460`); one device can go to many claims, each taking capacity (`K:staging/src/k8s.io/api/resource/v1/types.go:516-523`). `DRAPartitionableDevices`: beta, on since 1.36 (`KF:1510-1513`).
- A "build slot" device is thus possible. But a claim is used through a pod, so it helps build *pods*, not builds inside a DaemonSet. It also does not reduce the node's memory for other pods: `DRANodeAllocatableResources`, which links the two, is alpha and off (`KF:1502-1504`).
- NodeResourceTopology is for NUMA placement, and needs a scheduler plugin and a CRD ([docs](https://scheduler-plugins.sigs.k8s.io/docs/plugins/noderesourcetopology/)). It is not made for reporting use by non-pods.
- Kueue holds a pod with a scheduling gate until its quota has room ([plain pods](https://kueue.sigs.k8s.io/docs/tasks/run/plain_pods/)). It gives quotas and fair sharing for build pods. It adds latency and sees nothing inside a DaemonSet **[guess]**.

### i. Placeholder pods
- An official pattern: a Deployment of pause pods with negative priority ([docs](https://kubernetes.io/docs/tasks/administer-cluster/node-overprovisioning/)). GitLab ships it [33].
- Preemption waits for the victims' grace period; the docs advise zero or a small number ([docs](https://kubernetes.io/docs/concepts/scheduling-eviction/pod-priority-preemption/#graceful-termination-of-preemption-victims)). No published latency found: measure it.
- The reverse use fits a DaemonSet: a balloon pod *requests* what the builds use, and pynixd resizes it. Real pods can preempt it, and pynixd must then shrink its builds. **[guess]** No project that does this was found.

### j. Pod Security and managed clusters
- `privileged` and `hostPath` fail *baseline*, so also *restricted* (`K:staging/src/k8s.io/pod-security-admission/policy/check_privileged.go:44-46`, `check_hostPathVolumes.go`). The namespace must be labelled `privileged`.
- GKE Autopilot: rejects most privileged pods and writable `hostPath`; exceptions need an allowlist ([docs](https://docs.cloud.google.com/kubernetes-engine/docs/concepts/about-autopilot-privileged-workloads)).
- EKS Fargate: no DaemonSets, no privileged containers ([docs](https://docs.aws.amazon.com/eks/latest/userguide/fargate.html)).
- AKS Automatic: Deployment Safeguards block privileged containers, host namespaces and `hostPath` ([AKS blog](https://blog.aks.azure.com/2025/11/26/aks-automatic-managed-system-node-pools)). Whether a namespace can be exempt: not checked.
- nixkube already needs a privileged DaemonSet, so a build DaemonSet loses no cluster that nixkube supports today.

### k. User namespaces and procMount
- `UserNamespacesSupport` and `ProcMountType`: GA and locked on in 1.36 (`KF:2259-2263`, `KF:2021-2025`). Host network with them is alpha (`KF:2255`).
- `hostUsers: false` forbids hostNetwork, hostPID and hostIPC (`K:pkg/apis/core/validation/validation.go:4056-4064`). All volumes need idmapped mounts ([docs](https://kubernetes.io/docs/concepts/workloads/pods/user-namespaces/)).
- *Baseline* allows `procMount: Unmasked` with `hostUsers: false` since 1.35 (`check_procMount_baseline.go`). An unprivileged build pod with a nested Nix sandbox is now a standard configuration.

### l. DaemonSet update
- Exactly one of `maxSurge` and `maxUnavailable` must be non-zero (`K:pkg/apis/apps/validation/validation.go:480-488`).
- `maxSurge` starts the new pod before the old one is marked deleted (`K:staging/src/k8s.io/api/apps/v1/types.go`, `RollingUpdateDaemonSet`). Its docs warn that resource use can double. The new pod takes new builds while the old one drains, if two pods can share the node's sockets and store.
- The old pod drains for `terminationGracePeriodSeconds`, then SIGKILL. BuildBuddy's chart tells operators to raise it so that work can finish [17]. `OnDelete` leaves the moment to pynixd.

## 3. Kernel

- **`memory.high`** throttles and reclaims. "Never invokes the OOM killer and under extreme conditions the limit may be breached"; an external process should watch it (`CG:1355-1367`, `CG:1922-1925`).
  - The delay grows with the square of the overage and is capped at **2 s per return to user space** (`MC:2070`, `MC:2260`). The cap is reached at 18 % over `high` (table at `MC:2090-2110`).
  - The delay is per *task* and per charge batch, scaled by the pages charged (`MC:2170-2200`). So a growing number of tasks weakens the throttle. **[guess]** With 64-page batches, one task at the cap gets about 128 KiB/s, and 100 tasks about 12 MiB/s: enough time for a watcher to act.
  - Without swap, anonymous memory cannot be reclaimed. Reclaim finds nothing, and the task sleeps. It crawls and holds its memory until something kills it.
  - That sleep counts as a memory stall (`psi_memstall_enter`, `MC:2289`). So the *build's own* `memory.pressure` should rise soon, **with no swap needed**, before the node has pressure **[guess, from the code; test it]**.
- **`memory.max`** is hard: the OOM killer runs in the cgroup when reclaim fails; short overruns are possible (`CG:1381-1392`).
- **`memory.oom.group`**: all or nothing. Tasks at `oom_score_adj` -1000 are spared. An OOM in a cgroup never kills outside it (`CG:1455-1471`).
- **`memory.min` / `memory.low`**: hard and best-effort protection, limited by every ancestor (`CG:1306-1353`). They can protect pynixd's own cgroup, but only as far as the pod's cgroup is protected.
- **tmpfs is charged as `file` memory** of the cgroup (`CG:1547-1549`), and stays charged to the cgroup that created it (`CG:1941-1944`). `/build` on tmpfs thus counts against the build's limit and cannot be reclaimed without swap.
- **`memory.events`** counts `high`, `max`, `oom_kill` and `oom_group_kill`, and signals each change (`CG:1473-1516`): an exact way to say "killed for memory".
- **PSI triggers** work per cgroup. Window 500 ms to 10 s; unprivileged users need a multiple of 2 s; one wake-up per window ([psi.rst](https://www.kernel.org/doc/html/v6.18/accounting/psi.html)).
- **`memory.reclaim`** reclaims on request (`CG:1410-1429`). It can empty a build's page cache before a decision to kill.
- **`cgroup.freeze`** stops a tree, which can still be killed (`CG:1027-1047`). It frees no memory. **`cgroup.kill`** kills a tree safely against forks (`CG:1053-1062`).
- **systemd-oomd** ([man](https://www.freedesktop.org/software/systemd/man/latest/systemd-oomd.service.html), [oomd.conf](https://www.freedesktop.org/software/systemd/man/latest/oomd.conf.html)):
  - `ManagedOOMMemoryPressure=kill` works without swap, but swap is "highly recommended": without it the system can livelock before oomd reacts. Swap rules are ignored without swap.
  - Defaults are slow: 60 % pressure for 30 s. It kills only descendants, and only leaf cgroups or those with `memory.oom.group=1`.
  - systemd 261 adds `OOMRules=`. It runs on the host, so a pod cannot rely on it. Talos uses its own controller instead (section 1).

## 4. What this suggests for us

1. Set `memory.max` and `memory.oom.group=1` on **each build's cgroup**, always. It is the only guard that needs no reaction time.
2. Set `memory.high` a little lower, with a PSI trigger on the build's own cgroup. pynixd then decides: raise the limit if the node has room, or kill and retry larger (nixbuild.net, BuildBuddy and NativeLink all retry larger).
3. Bound the **sum** too: a parent `builds/` cgroup with a limit below the container's. An OOM there picks a build, because the flag above it is outside the OOM domain.
4. Do not put builds in a `system-node-critical` pod as it is: eviction skips it, neighbours pay, and OOM scores are wrong. This favours a **separate build DaemonSet** without that class.
5. Raise `oom_score_adj` to 1000 in each build, whichever option wins.
6. Scheduling truth: the pod should request what its builds may use. In-place resize of the DaemonSet pod (GA, and the controller keeps it) is the simplest way; resize per batch, not per build. A balloon pod is the fallback.
7. DRA, NodeResourceTopology and Kueue do not solve truth for builds inside a DaemonSet. Drop them, except Kueue for quotas on build pods.
8. `/build` on `emptyDir` is counted but slowly; on `hostPath` it is not counted. Both need pynixd's own disk limit.
9. An upgrade kills every build below the pod's cgroup. Use `maxSurge` or `OnDelete` with a long drain.
10. Test first: which processes die in the three OOM cases of 2d; whether a resize resets `memory.oom.group`; how far a parallel allocator passes `memory.high`.

## References

Pages without a version were read on 2026-12-24 (GitHub: `master` or `main`).

[1] <https://nixos.github.io/hydra/architecture.html> ·
[2] <https://github.com/NixOS/hydra/blob/master/nixos-modules/builder-module.nix> ·
[3] <https://github.com/NixOS/hydra/blob/master/subprojects/hydra-builder/src/config.rs> (lines 81-100) ·
[4] <https://github.com/NixOS/hydra/blob/master/subprojects/hydra-queue-runner/src/state/machine.rs> (lines 572-665)
[5] <https://github.com/garnix-io/garnix-ci> ·
[6] <https://github.com/garnix-io/garnix-ci/blob/main/nix/modules/action-runner.nix> (line 181) ·
[7] <https://garnix.io/docs/ci/steps/>
[8] <https://nixbuild.net/> ·
[9] <https://docs.nixbuild.net/resource-selection/> ·
[10] <https://docs.nixbuild.net/settings/> (`max-build-restarts`) ·
[11] <https://docs.nixbuild.net/v2.12.3/changelog/> (2.1.0)
[12] <https://tekton.dev/docs/pipelines/tasks/> ·
[13] A blog, not a primary source: <https://www.maxwell-lt.dev/posts/tekton-on-k3s/>
[14] <https://github.com/buildbarn/bb-deployments/blob/main/kubernetes/worker-ubuntu22-04.yaml> ·
[15] <https://github.com/buildbarn/bb-remote-execution/blob/20261120T202529Z-e9f6d45/pkg/proto/configuration/bb_worker/bb_worker.proto> (lines 311-328)
[16] <https://github.com/buildbuddy-io/buildbuddy-helm/blob/master/charts/buildbuddy-executor/templates/deployment.yaml> (lines 2, 199-204) ·
[17] <https://github.com/buildbuddy-io/buildbuddy-helm/blob/master/charts/buildbuddy-executor/values.yaml> ·
[18] <https://www.buildbuddy.io/docs/config-all-options/> ·
[19] <https://github.com/buildbuddy-io/buildbuddy/blob/master/enterprise/server/remote_execution/executor/oomkiller/oomkiller.go> (lines 1-47) ·
[20] <https://www.buildbuddy.io/docs/config-rbe/> ·
[21] <https://github.com/buildbuddy-io/buildbuddy/blob/master/enterprise/server/scheduling/scheduler_server/scheduler_server.go>
[22] <https://docs.engflow.com/re/config/options.html> ·
[23] <https://docs.engflow.com/re/faq.html> ·
[24] <https://docs.engflow.com/re/config/action-env.html>
[25] <https://github.com/TraceMachina/nativelink/blob/v1.8.7/kubernetes/workers/lre-cc/worker-lre-cc.yaml>
[26] <https://docs.docker.com/build/builders/drivers/kubernetes/> ·
[27] <https://github.com/docker/buildx/blob/v0.29.1/driver/kubernetes/manifest/manifest.go> ·
[28] <https://github.com/moby/buildkit/blob/master/examples/kubernetes/deployment%2Bservice.rootless.yaml> ·
[29] <https://github.com/moby/buildkit/blob/master/docs/buildkitd.toml.md>
[30] <https://bazel.build/remote/dynamic> ·
[31] <https://bazel.build/reference/command-line-reference>
[32] <https://docs.github.com/en/actions/how-tos/manage-runners/use-actions-runner-controller/deploy-runner-scale-sets> ·
[33] <https://docs.gitlab.com/runner/executors/kubernetes/>
[34] <https://github.com/GoogleContainerTools/kaniko> ·
[35] <https://github.com/coder/envbuilder>
[36] <https://discourse.nixos.org/t/nixifying-kubernetes-with-nix-csi-easykubenix-and-dinix/70899/7> ·
[37] <https://github.com/pdtpartners/nix-snapshotter> ·
[38] <https://determinate.systems/blog/changelog-improved-self-hosted-determinate-nix-action/>
