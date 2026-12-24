# Working notes of n-1544 (delete before the report is done)

Brief: ~/Code/solid-kubernetes/scratch/n-1544/brief.md. Bookmark `n-1544`; push with `pyjj git push --bookmark n-1544`. Never main.

State:
- Done: memory-floor benchmark; `pressure.memory_floor_mb` (cgroup `builds/` parent, oom.group, retry elsewhere, oom_score_adj 900 in child.py).
- In work: `internal.tests.kubernetes-builders` (tests/derivations/kubernetes-builders, tests/kubernetes_builders/): kinds host, ds, dstmp, pool, warm, podhost, pod.
  Run: `vivarium run internal.tests.kubernetes-builders --out $SCRATCH/kbN --break-on-failure --until-pause -- --offline`. `pod`/`podhost` use one farm.
- Runs: $SCRATCH=/tmp/claude-1000/s/861246499966/scratchpad; mf1 (memory floor), kb2 (first Kubernetes run).

Measured in kb2/kb3 (2026-12-24, by hand in the live guest):
- Disk: with write barriers a guest fsync is 67 ms p50 on this host, `barrier=0` 1.1 ms. pynixd syncs every file of each input it receives
  (`fsync-metadata`, default on), so an empty builder store took 45-60 s for busybox+bash (AddMultipleToStore 45.2 s of 46.7 s). The test now has
  `barrier=0` (a disk with a protected write cache) and `fsync-metadata = false` for pool/warm (store ends with the pod).
- Calm host (load 21): began host 0.15 s, ds 0.13, dstmp 0.17, pool 0.75, warm 0.53, podhost 3.97, pod 3.08. Loaded (25-75), 5 rounds, p50/p95: host 1.09/2.29,
  ds 0.59/0.87, dstmp 0.92/1.63, pool 0.68/2.13, warm 2.95/8.29, podhost 9.42/13.29, pod 11.53/16.09.
- PREEMPTION: a builder pod (priority -1000) whose own request was resized to 5288Mi was preempted by an ordinary pending pod; all its builds would go.
  So the request goes on a separate placeholder pod ("room" DaemonSet, lower priority than the builder); losing it costs no build, the floor makes builds yield.
- warm pool, 50 at once: one pod whose probe proved nothing under load narrows the whole pool (`Provisioner.proved`), and every waiting build
  fails with "missing system features". pynixd defect; issue filed.
- Reverse initiator redialled with no wait after an orderly close (1843 dials in 35 s): fixed (commit qolxywqm).

kb4 (running 12:46-, `$SCRATCH/kb4`; numbers in kb4/run.log lines `[test] {` and kb4/artifacts/*.json): single small build began p50/p95:
host 0.19/0.21, ds 0.18/0.21, dstmp 0.15/0.52, pool 0.14/0.20, warm 0.54/0.94, podhost 3.11/3.75, pod 3.20/4.43 s; 50 at once on `pod` about 65 s. It then runs
latency (50, large, compile, 500), reserve, memory with the true eater. kb4 has NOT the kinds below.
kb5 (to run after kb4): kinds `vm` (option G: `build_vm`, nestedVirtualization) and `node` (option C: system-node-critical, no floor) and phase `evict`
(whom the kubelet evicts). Written, never run: expect fixes. Farm copies grew by two stores: watch the disk (20 GiB) and memory.
nb1 (`$SCRATCH/nb1`): first run of the nixkube cell; fix, then `vivarium reload` / `ctl run nodebuilders`. Vivarium exit codes: read `ctl state`, never the task's.
Issue filed: #2170 (one pool machine that proves nothing fails all waiting builds).

nixkube work (committed as "a builder that stays on every node", phase not yet green): `kubenix/node-builders.nix` (`nixkube.nodeBuilders`), NRI annotation `nixkube.nixidae.org/delegate-cgroup`
(`pkgs/nixkube/src/nri/cgroup.py`: an unprivileged container gets its own cgroup writable), builder_main leaves on SIGTERM (`Server.leave`), guest phase
`nix/uml/phases/nodebuilders.py`, cell `internal.umlMatrix.qemu-containerd-nodebuilders` (run with NIXKUBE_UML_PHASES=cluster,deploy,nodebuilders).
The room DaemonSet (`nixkube-node-builder-room`, class -3) is there; builder class -1, build pods -2.
Still to do there: docs page (nixkube/docs/build-pods.md section + options), eval test in default.nix `checks`, changelog, `docs/architecture` of pynixd for the floor,
the leave and the room (checks.docGraphs), glossary terms.
Recommendation so far (D + pods, option E): an unprivileged builder DaemonSet for all builds, floor = moved memory.max, room = placeholder resized to what builds hold,
killed or oversized builds go to a build pod. Why C loses: critical class (evict phase), shared blast radius with CSI/NRI, upgrade coupling. Why B/pool loses: empty store,
inputs copied (large input workload). Why A alone loses: 3.2 s before each build, CNI/PID 1 churn. F: same speed as D, no kubectl/RBAC/upgrade story, needs host access.

- kb3 memory phase (load ~55, 7 GiB node): ds min available 1047 MiB, host 1025, 0 s under the floor, stalls 0.17/0.05 s, no pod hurt, builds again after.
  pod/pool rows of kb3 are INVALID: `tail /dev/zero` doubles one buffer, the kernel refuses it; the eater is now sixteen 1 GiB `tail`s. Rerun as kb4.
- ds client hung 180 s after 3 kills (waited for a builder that "may come"): fixed in execution.py `retryable_elsewhere`.
- Resize: call and "given" times, and the placeholder, not measured yet (reserve phase failed on the preemption it found); rerun as kb4.

Left:
1. Get kubernetes-builders green; take numbers at a calm host load; 3 rounds or more.
2. Option C (builds in nix-node, `node.storeServer = "pynixd-daemonless"` + `node.pynixd.settings.reverse_initiator`) in nixkube's umlTest: does the kubelet
   refuse to evict the critical pod and evict others? D = the same with its own DaemonSet and class. D over the node store: two pynixd on one store (hostStore does so).
3. G: krun builds (`build_vm`) in a DaemonSet: measure once, needs nestedVirtualization.
4. E: pynixd patches its own pod's requests (`pods/resize`) to base + expected peaks of the running builds; small builds in the DaemonSet, big ones in pods (floor kill -> TRANSIENT -> build pod).
5. DaemonSet upgrade with a build running (#1519): what happens; maxSurge / handover.
6. nixkube: the builder DaemonSet as a module option, with a vivarium phase. Security: what an escape reaches (docs/research/kubernetes-builds-prior-art.md).
7. Report, issue comments (#1544 #1558 #1560 #1754 #1753 #1832 #1107 #1519 #355 #1967 #1824), SendMessage to solid-fixxer, delete this file.
   Outsider check before a comment: author_association MEMBER only (all of the listed are).

Facts from the cluster (solid-fixxer): anon memory, not tmpfs; 32 GiB swap, kubelet NoSwap; evictionHard 100Mi, no soft; systemReserved 8Gi, kubeReserved 2Gi;
systemd-oomd active, did nothing; k8s 1.37.1, containerd 2.3.9, node RAM 133.8 GB; nix-node system-node-critical 100m/128Mi no limits; builders class -1000, 100m/128Mi, no limits.
Builds: 1225 in 24 h, 461 in the busiest hour; duration p50 4.0 s, p95 191 s; queue wait p50 2.9 s, p95 23.3 s. One build pod: register 3.06 s of 7.99 s. Half of all builds last under 4 s.
Offer: solid-fixxer runs trace queries when given span names.

Kubernetes 1.37 (source-read, see prior-art): critical pods are never evicted, the kubelet goes to the next pod; container oom.group=1, so an OOM above `builds/` takes all of pynixd;
resize GA 1.35, DaemonSet controller leaves it, scheduler counts a deferred resize; privileged containers see the host's cgroup tree writable; hostPath is not in ephemeral-storage.
