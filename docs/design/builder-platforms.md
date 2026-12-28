# Builder platforms that outlive a takeover (design)

## Problem

A reverse builder that dials pynixd (`reverse_initiator`) registers its systems and features
(`reverse_server`, `reverse_builder_registration`). `Server.add_store(dynamic=True)` passes them to
`Scheduler.on_store_added`, which merges them into `_dynamic_feature_matrix`. Placement keeps a build queued while
that matrix names its platform (`Placer.builder_may_come`), so a build waits through a builder's reconnect.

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
`seen_ms` newer than `now - remember_platforms` and calls `Scheduler.add_dynamic_features`. A build for such a platform then
queues until the builder dials, as it does today during a reconnect.

**Forget.** Rows older than `remember_platforms` are deleted at each start. `reverse_acceptor.remember_platforms`
(default 7 days) bounds how long a build queues for a builder that never comes back. `0` turns the seed off.

**Wait bound.** A build that waits only on a dynamic platform waits as it does now: until a builder comes, or the
client leaves. Unchanged here; the queue's existing per-build timeouts apply.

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
