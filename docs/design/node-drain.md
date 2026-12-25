# Builds on a node that is cordoned or drained (design)

Status: built (nixidae/nixidae#2199).

## Goals

1. nixkube never blocks a drain.
2. No build starts on a node that takes no new pods.
3. A build that runs may hold up the restart or the removal of its node for a limited time: 10 minutes by default. The
   maintainer chose this on 2026-12-25. An option sets it.

## What happens today

Measured on 2026-12-25 in a guest cluster of two nodes, on `main` 024a7d16.

| Case | Result |
| --- | --- |
| Every node is cordoned, and a build is asked for | It started on a node builder, and ended after 0.9 s. Now it waits. |
| `kubectl drain` with no flag | Refused, for the pods of each DaemonSet: `kube-proxy` and nixkube's. |
| `kubectl drain --ignore-daemonsets`, while a node builder builds | "drained" after 0.3 s. The build still runs. |
| The same, while a build pod builds | Refused. It also needed `--delete-emptydir-data` and `--force`. Now it needs the first only (nixidae/nixidae#2200). |
| The build pod is evicted | The build is queued again in the same second, with no failure counted. |
| Every node is cordoned, and there is no node builder | The build gave up on build pods within a second, and stayed stuck after an uncordon. Now it waits, and starts after the uncordon (nixidae/nixidae#2202). |

Kubernetes sets two limits:

- Each DaemonSet pod tolerates `node.kubernetes.io/unschedulable`. The DaemonSet controller adds that, and no manifest
  removes it. So a cordon never takes the node builder away.
- `kubectl drain` passes over DaemonSet pods only with `--ignore-daemonsets`. A pod cannot ask for it. With the flag,
  goal 1 holds for the node builders already.

Two programs drain a node in another way:

- A `NixOSRollout` cordons the node, evicts all but DaemonSet pods, and restarts it. It does not see the builds of a
  node builder. Its `drainTimeout` (5 minutes) is for pods that do not leave, and stops the whole rollout.
- An autoscaler may evict DaemonSet pods too. Cluster Autoscaler does so by default on a node with other pods.
  Karpenter does so for each pod that does not tolerate its taint `karpenter.sh/disrupted`, and it sets no
  `unschedulable`. An evicted node builder ends its builds first, for up to `nodeBuilders.drainSeconds` (1 hour).

## Design

### 1. No new build

A node *takes builds* when it is Ready, is not cordoned, and has no taint that the node builder does not tolerate by
its own configuration. That is the test that build pods have today (`ready_node`, `takes`). The tolerations that the
DaemonSet controller adds do not count: with them each cordoned node would pass.

- The node builder names its node when it registers, with the tolerations of its own configuration
  (`reverse_initiator.node_tolerations`). It has the name already (`KUBE_NODE_NAME`).
- Central compares it with its watch of the nodes (`NodeCache`). It needs no new right.
- A builder on a node that takes no builds gets none. This state is not `draining`, which is final: after an uncordon
  the builder gets builds again at once. A change of the node runs a pass of the scheduler.
- A builder that names no node gets builds as today.

A builder that lies about its node can only lose or keep its own builds.

### 2. Where the waiting builds go

- Another node builder takes them, if one can.
- Else a build pod may, when a Ready node takes one. Build pods are the last resort for a build that a regular store
  *can* take, and no regular store can now.
- Else the build waits, and its client reads why: every node that could build it is cordoned. This is a wait and not a
  failure, as it is for a build pod (`BuildPodStore.node_wait`, nixidae/nixidae#2202).

### 3. The builds that run

A cordon alone ends no build and starts no clock. An operator may cordon a node for a day.

The limit counts from the moment that something waits for the node:

- **A `NixOSRollout`** waits after its drain, before the restart. After the limit it restarts the node. It does not halt:
  a long build is no fault of the node.
- **An eviction** of the node builder. Central sees a builder that leaves on a node that takes no builds, and waits for
  its builds up to the limit, not up to `drainSeconds`. Then it takes them back and closes the connection, and the
  builder leaves.

An update of the DaemonSet keeps `drainSeconds`: the node stays, so a long build costs nothing there.

A build that is taken back counts no failure, as after an eviction of its build pod. Today a drain that runs out of time
counts one for the store (`Scheduler.drain_store`, `reset_for_retry`), so that changes for this case.

The option is `nixkube.nodeBuilders.nodeDrainSeconds`, 600 by default. With 0, nothing waits.

### 4. How others see that a node is done

Central writes the number of builds in the node builders of the node as the annotation `nixkube.nixidae.org/builds`,
only while the node takes no builds. Each cordoned node has it, also one with no builder, where it is 0. It removes the annotation when the node takes builds again.

- `NixOSRollout` reads it. No annotation means that central has not seen the cordon yet, so it waits, within the same limit.
  It does not wait on a node with no node builder.
- A person can wait for it with `kubectl wait --for=jsonpath=...` before a restart by hand.
- With two pynixd, the one that holds the lease writes it.
- When central is down, the number is old. The limit bounds the wait.

## Rejected

- **Each builder watches its own node.** A pod that runs builds would get a right on nodes. Central has the watch.
- **The builder leaves at each cordon.** The DaemonSet starts it again on the same node.
- **A PodDisruptionBudget, or a pod that leaves only after the last build.** Both block a drain.
- **Take the builds away at the cordon.** A cordon does not say that the node goes, and most builds end in minutes.
- **Read the memory request of the placeholder pod as "no builds".** It is 1 MiB for a small build too.
- **Use `drainTimeout` of the rollout.** It is shorter, and it stops the rollout.

## Open

- A cluster with one node: a cordon stops all builds. That is what the operator asked for, but it is new.
- A node that is not Ready for a few seconds also gets no builds then. With one node of an architecture, its builds wait
  for that time.
- Whether a build pod should be the way to a new node when an autoscaler could add one. Today a build pod starts only
  when a Ready node takes it.
- Cluster Autoscaler waits 10 minutes too, and then removes the node (`--max-graceful-termination-sec`). A build that
  is taken back at the same moment may be cut first. It costs nothing more, as the build starts again in both cases.

## Order of the work

Each step is of use alone.

1. Done: no node for a build pod is a wait (nixidae/nixidae#2202).
2. Done: no new build on a node that takes none (`ReverseStore.node_wait`).
3. Done: the limit for an evicted node builder (`let_go`).
4. Done: the annotation (`NodeBuilds`), and the wait of `NixOSRollout` (`waits_for_builds`).
5. Done: `kubectl drain` evicts a build pod without `--force` (nixidae/nixidae#2200). central's pod is the
   `controller` of each build pod. `--delete-emptydir-data` stays, because a build pod has an `emptyDir`. Cluster
   Autoscaler evicts the pod too, by the annotation `cluster-autoscaler.kubernetes.io/safe-to-evict`.

## Tests

In the guest cluster of the phase `nodebuilders`, each with a control on the code of today:

- Cordon one node with builds in the queue: none starts there, and those that run end with one try.
- Cordon every node: a build waits, its client reads why, and it runs after an uncordon.
- Evict a node builder on a cordoned node, with a build longer than the limit: the build starts again elsewhere, counts
  no failure, and the pod is gone soon after the limit.
- Replace the DaemonSet with the same build: it ends with one try.
- A `NixOSRollout` that restarts a node with a build shorter than the limit, and with a longer one.
- A taint of Karpenter's kind, without `unschedulable`.
