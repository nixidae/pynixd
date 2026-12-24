# Working notes of n-1544 (delete before the report is done)

Brief: ~/Code/solid-kubernetes/scratch/n-1544/brief.md. Bookmark `n-1544`; push with `pyjj git push --bookmark n-1544`. Never main.

State:
- Done: memory-floor benchmark; `pressure.memory_floor_mb` (cgroup `builds/` parent, oom.group, retry elsewhere, oom_score_adj 900 in child.py).
- In work: `internal.tests.kubernetes-builders` (tests/derivations/kubernetes-builders, tests/kubernetes_builders/): kinds host, ds, dstmp, pool, warm, podhost, pod.
  Run: `vivarium run internal.tests.kubernetes-builders --out $SCRATCH/kbN --break-on-failure --until-pause -- --offline`. `pod`/`podhost` use one farm.
- Runs: $SCRATCH=/tmp/claude-1000/s/861246499966/scratchpad; mf1 (memory floor), kb2 (first Kubernetes run).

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
