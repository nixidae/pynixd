# Kubernetes HA: the holder steers its Service (design)

## Problem

nixkube runs pynixd as a StatefulSet with `replicas = 1` (`nixkube/kubenix/pynixd.nix`). With two replicas on one
PostgreSQL lease, clients and build pods must reach the holder only. Readiness on `/readyz` (holder only) does that,
but a StatefulSet rolling update waits for each updated pod to be Running and Ready before it updates the next one.
The standby is never Ready, so every rollout stops after its first pod. `podManagementPolicy: Parallel` changes
scaling only.

## Decided

The maintainer chose (2026-12-24): readiness on `/healthz` for both pods, and the holder steers the Service by
writing its EndpointSlice. A Kubernetes Lease mirrors the PostgreSQL lease for `kubectl get lease`. The PostgreSQL
epoch stays the only fence: a Kubernetes object fences no database write.

## Design

**Manifest** (`nixkube/kubenix/pynixd.nix`), when `nixkube.pynixd.replicas > 1`:

- An assertion: the local store has `postgres.lease` and a `bucket`.
- `Service.pynixd` and `Service.pynixd-lb` lose their `selector`. Their ports name numbers, as an EndpointSlice
  matches a selector-less Service's ports by name and port, not by container port name.
- A headless Service keeps the StatefulSet's `serviceName` and each pod's DNS name.
- `readinessProbe` and `livenessProbe` on `/healthz`; `startupProbe` unchanged.
- A PodDisruptionBudget with `minAvailable: 1`.
- The pod gets `POD_NAME`, `POD_IP` and `POD_NAMESPACE` from the downward API.
- RBAC on the namespace's Role: `endpointslices` (get, create, update, delete) and `leases` (get, create, update),
  each restricted by `resourceNames` where Kubernetes allows it.

**pynixd** (a `kubernetes_service` setting on the local store's lease: Service names and the Lease name; kr8s):

- After `lease.take()`, before the store opens: write the EndpointSlice `<service>-holder` (label
  `kubernetes.io/service-name`, `endpointslice.kubernetes.io/managed-by: pynixd`) with one endpoint, this pod's IP,
  `ready: true`, for each Service. Then write the Kubernetes Lease (`holderIdentity` = pod name, `leaseTransitions`
  = epoch). The write replaces what the previous holder wrote, so the switch is one object per Service.
- After each successful renew: write both again when they differ (an operator or the old holder changed them).
  A renew that succeeded proves the lease, so no write comes from a process that lost it: a frozen holder's renew
  fails and it exits 75 before it writes.
- At release: set the endpoint `ready: false`, before the stores close, so clients stop at once and the next take
  replaces it.
- A failed write is logged and retried at the next renew; it never ends the holder. Without the write the old
  endpoint stays, and its pod refuses (standby) or is gone, which clients treat as an unreachable store.

## What the client sees across a takeover

Unchanged from the lease design: connections to the old holder end; a pynixd client waits up to `unreachable_wait`
and dispatched builds rerun. New: the Service points at the new holder from its take on, not from a readiness pass.

## Tests

- Unit: the EndpointSlice and Lease bodies from settings and pod environment; the rewrite only on a difference.
- Guest (vivarium k8s, from `tests.ha-build-pods`): the pair as a two-replica StatefulSet in the cluster. Phases:
  rollout (change the template; both pods replaced; one build across it completes), kill holder (the slice names
  the new pod within the lease period), release. Control: a slice not rewritten (setting off) leaves clients on the
  dead endpoint until `unreachable_wait` ends.

## Open

- Whether the `ready: false` at release beats the new holder's take on a busy API server: measured in the guest.
- `kubectl rollout` waits on readiness only, so it reports success before the takeover ends.
