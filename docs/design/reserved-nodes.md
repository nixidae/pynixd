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
