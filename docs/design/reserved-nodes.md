# Reserved nodes

## Problem

A new node of a cluster gets a builder, and the operator wants to try it with test builds first. The builder registers
at the controller, and the controller gives it ordinary builds at once: 20 seconds after it registered, on a
production-like cluster (nixidae/nixidae#2366). All node builders share one DaemonSet and one configuration, so a
setting of the builder would keep ordinary builds off every node, not off the new one.

## Design

**A node has a feature.** A builder that names its node (`node_tolerations`) also offers the feature
`node-<name of the node>`. No other node has it. A derivation with that name in `requiredSystemFeatures` builds on that
node, whether the node is reserved or not. The builder itself must know the feature: it refuses a derivation that
requires a feature it did not register with.

**A label reserves the node.** `provisioning.kubernetes.reserved_label` names a label. While a node has it with the
value `true`, the builders on that node get only builds that require the node's feature. The controller reads the label
from its watch of the nodes, so the label counts at once, with no new pod and no deploy. Builds that run there already
go on.

**Nothing else waits.** A build without the feature does not wait for a builder on a reserved node, whether that
builder is connected or away. When no other builder has the system, the build fails, and the error names the reserved
node.

**No build pod.** pynixd counts on a reserved node for no build pod. Kubernetes places the pod, so the pod's template
needs a node affinity that refuses the label. nixkube's templates have it.

**Trust.** The label gives nobody a right. It only takes builds away from a builder, and who may label a node may
already do more than that. A builder's name for its node is its own claim, as for a cordon.

## Limits

- Until the controller has read the nodes for the first time, no node looks reserved. A builder that names its node
  joins after that first list, or after 10 seconds without one.
- An older controller ignores the label. Update the controller first.
- An older builder does not offer the feature. On a reserved node it gets no build at all.

## Tests

`tests/unit/test_reserved_nodes.py`.

## A lower limit for one node

### Problem

The node builders are one DaemonSet with one configuration, so each node declares the same `max_jobs`. The nodes of a
cluster differ: one runs the controller itself, one gives its memory to other work, two are nearly idle. The operator
then takes the smallest number for all. On a production-like cluster of five nodes that was 1, and one long build blocked
every short one on its node. The limit that follows the pressure of a machine (`pressure.py`) lowers the number while
the node is busy. It cannot know that a node must stay quiet before it is busy.

### Design

**A label says how many builds a node runs.** `provisioning.kubernetes.max_builds_label` names the label. nixkube sets it
to `nixkube.nixidae.org/max-builds`. The controller reads it from its watch of the nodes (`NodeCache.most_builds`), so it
counts at once, with no new pod. A higher number runs a pass at once. A lower one ends no build that runs.

**It is a second gate beside the build limit.** A build starts on a store when the store's `BuildLimit` has room and the
node is under its label (`Placer._node_is_full`). The label does not change `BuildLimit`.

**It counts the node, not the builder.** All builds on all stores with the same node name count, those in the lane for
small builds too. A build pod does not count: it has a store of its own that names no node.

**It only lowers.** A number above `max_jobs` changes nothing, as the builder has connections for `max_jobs` builds.

**A bad value counts as 1**, and the log says so. The label is there because somebody wanted fewer builds. `0` is a bad
value too: the label that reserves the node stops builds.

### What the first design got wrong

| First design | Fault | Now |
| --- | --- | --- |
| The label lowers the ceiling of `BuildLimit` | `BuildLimit.limit` is a copy of the ceiling. On a node with busy processors it does not rise again, so a higher label had no effect | a gate of its own |
| Each builder has its own count | an update runs two builders on one node, and so twice the builds | one count for the node |
| 1 until the first list of the nodes | a builder that names its node joins after that list, or after 10 seconds without one. A failed watch would slow every node | no limit until the list is read |

### Other ways

| Way | Why not |
| --- | --- |
| One DaemonSet for each group of nodes | a change replaces the pod, which waits for its builds; the manifests, the placeholder pod and the update order exist once for each group |
| A map from node to number in the controller's settings | a change restarts the controller, and a node that joins needs a deploy |
| The builder reads its own Node | each builder needs an account at the API server; today only the controller has one |
| No `max_jobs`, so each node takes its number of processors | it cannot say that a node must stay quiet |
| The label `max-jobs` | Nix's `max-jobs` counts what one daemon runs; this counts a node |

### Limits

- The controller watches the nodes only while it has a build-pod store.
- 2 is the least that keeps a slot for small builds beside a large one. With 1, one long build blocks the node.
- Who may label a node can slow its builds, and can do more than that already.

### Seen from outside

`pynixd state` and the metric `pynixd_store_build_limit` show the lower number. The log has `node_build_limit` with the
node and the number at each change, and `node_build_limit_invalid` with a bad value. A build that waits for the node reads
"every candidate is at its build limit" in the placement trace, as for each full builder.

### Upgrade

An older controller ignores the label, and gives `max_jobs`. So update the controller, then set the labels, then raise
`max_jobs`. On the way back, lower `max_jobs` first. An older controller refuses a configuration with
`max_builds_label`, so its version and its settings go back together. The builders do not change.

### Tests

`tests/unit/test_node_build_limit.py`.
