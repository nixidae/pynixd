# Builder platforms that outlive a takeover (design)

## Problem

A reverse builder that dials pynixd (`reverse_initiator`) registers its systems and features
(`reverse_server`, `reverse_builder_registration`). `Server.add_store(dynamic=True)` passes them to
`Scheduler.on_store_added`, which remembers them for that builder (`ComingBuilders`). Placement keeps a build queued
while a remembered builder that is not connected supports it (`Placer.builder_may_come`), so a build waits through a
builder's reconnect.

The matrix lives in one process. After a takeover the new holder starts with it empty. A client's build that comes
before the builder dials again finds no store and no dynamic platform, and fails for good: "missing system
features" (tests.ha-builder-takeover `cold-start`, 2026-12-24: builder registered at 26.518 s, build placed at
26.607 s, store added later). A restart of a single pynixd has the same gap. sg1's build pods and provisioning pools
do not: pools are settings, and `launchable` answers for them.

## Decided

The maintainer chose this on 2026-12-23 and confirmed it on 2026-12-24: registrations persist their platforms in
the store database, and a new holder seeds its matrix from them.

## Design

**Where.** The table belongs to `InstanceState`, the instance's records. A store pynixd manages keeps them in its store
database. A relay has none, so they are in its `instance_db` file, with the same rules. Records of another schema
version are neither read nor written, as a hand-over can have two versions at once: a build then fails as it does
with no seed. The upgrade test's relay showed the gap (tests.upgrade `remote`, 2026-12-28): its new main refused a
build that came before the builder dialled again.

**Table** `PynixdBuilderPlatform` (pynixd schema, both engines; `db_migrations` and `postgres_schema`):

| column | |
| --- | --- |
| `store_id` | the builder's store id, as it registers |
| `system` | one system |
| `features` | its features, space-separated as in Nix's `system-features`, on both engines |
| `seen_ms` | the last registration or check-in, by the writer's clock: a skew of seconds is nothing against `remember_platforms` |

Primary key `(store_id, system)`. One row per system keeps a system's features from one builder together.

**Write.** At registration, after the store joins the scheduler, the holder upserts one row per system and sets
`seen_ms`. While the builder stays connected, the holder refreshes `seen_ms` once an hour (`SEEN_EVERY`),
from the loop that already watches the builder's connection. A write goes through `transaction()`, so the lease
fence covers it: a standby writes nothing.

**Seed.** After the lease take and the store open, before the listeners take clients, `Server` reads the rows with
`seen_ms` newer than `now - remember_platforms` and calls `Scheduler.remember_builder` once for each builder. A build
for such a platform then queues until the builder dials, as it does during a reconnect.

**Forget.** Rows older than `remember_platforms` are deleted at each start. `reverse_acceptor.remember_platforms`
(default 7 days) bounds how long a build queues for a builder that never comes back. `0` turns the seed off.

**Who may come.** A builder may come when it is remembered and is not connected now, or when the configuration declares
its platform (`add_dynamic_features`). A connected builder is not one: placement already weighs it, also while its node
takes no pods. Each builder's systems and features stay its own, so two builders never add up to one that has both
features. nixidae/nixidae#2343: a build that the only open builder had refused waited 30 minutes for a builder that
was connected all along, on a cordoned node.

A builder that names its node (a pod of the node builder DaemonSet) counts as one of the builders of that node with the
same systems. Each process of the pod registers under a new store id, so the ids of old pods stay remembered. Such a
group may come only while none of its builders is connected, and then with the systems and features of the one that
registered last. The store id is not the node's name: during an update the new pod runs beside the old one, and the
old one finishes its builds. A builder with no node may come while it is not connected. The node is the
`PynixdBuilderPlatform.node` column, an additive step; a builder with no node has `""` there. A row of an older
pynixd has `NULL`, and no start seeds it: it may be a pod that a new one replaced, and a build would wait for it until
`remember_platforms` passes, seven days by default. The cost: a builder with no node, such as a Mac, is not remembered
across the first start of this version until it dials again.

A builder that answered a build with a fault of its machine (`retry_elsewhere`) is no builder that may come for that
build, also once it leaves. A stopped unit took a node builder away 70 ms after it answered "no cgroup for the build",
and the build waited for it. A new pod of its node registers under a new id, so the build still tries that one. A
builder that lost its link mid-build did nothing wrong: the build waits for it to come back (`node-drain.md`).

A builder on a [reserved node](reserved-nodes.md) may come only for a build that asks for that node.

**Wait bound.** A build that waits only for a builder that may come waits until one comes, or the client leaves; the
queue's per-build timeouts apply. A build that each connected builder failed, with none away, fails at once with their
errors.

A build that a builder failed, and that two stores (`COMING_BUILDER_WAITS`) failed or refused, waits for none that
is away (`QueuedBuild.worth_a_wait`). It fails with their errors once each connected builder that takes builds has
answered. `Executor.retryable_elsewhere` has the same count for a build that fails, but a refusal does not pass there:
a build that a builder failed, and that a build pod then refused, waited 885 s on sg1 until its client left (2026-12-25).
Refusals and a fault of the local store do not count without a builder's: just after central starts, no other
store can be there. A machine that a pool can
still rent has a bound of its own (`worth_a_launch`).

What it costs: a build fails when one builder had a full disk, the pods refuse the build, and the others are away
for a restart. The client reads both errors.

These builds still wait with no end:

- one builder failed it, and another that may come stays away. The build pods can be there too, and find no node;
- every builder that answered has left, and one that is connected takes no builds, such as one on a cordoned node. The
  client reads which.

## Not in scope

- Pool adoption across a takeover (provisioned instances): deferred by the maintainer.
- A builder that changes its systems: the next registration overwrites its rows; a system it dropped stays until
  `remember_platforms` ends. Measured cost: one queued build that waits for nothing, at most.

## Tests

- Unit, both engines: upsert, refresh, seed reads only fresh rows, forget deletes old ones, a standby's write is
  refused by the fence.
- Unit: placement with a seeded matrix and no store queues the build; with `remember_platforms = 0` it fails (the control).
- Guest: tests.ha-builder-takeover gets a phase that keeps the builder down until the new holder is ready, then
  sends a build, then starts the builder: the build completes. `cold-start` becomes deterministic. Control: the
  same phase with `remember_platforms = 0` fails with "missing system features".
