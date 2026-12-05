# The store architecture: the final shape

Status: proposal, awaiting User (2026-12-05). Draft 3, after review
rounds 1 and 2 (see the log at the end). Nothing here is implemented. Nix
2.35.6 is the reference (`nixpkgs` `nix.src`).

The question is not how to fit a custom store into the present code. It is
what the best final shape of pynixd's stores is, and then how to reach it.

## Goals

1. **Any store can be served.** The managed S3 store
   (nixidae/nixidae#1838) is the first one that is not `LocalDBStore`.
2. **A custom store is small.** It implements what makes it different.
3. **Nix's semantics, pynixd's structure.** Names, answers and errors follow
   Nix. Where Nix's structure is weak, pynixd does better and marks it.
4. **Daemonless is the end state** (`daemonless.md`). The daemon routes and
   the shadow are a stage, and they go with no other change.
5. **A platform for experiments** (`store-engine.md`): an experiment
   replaces one part and touches no other.

## What is wrong today

- `Store` holds five concerns: Nix's methods, the wire (`create_conn`,
  `call`, `execute`), the scheduler (`feature_matrix`, `in_flight`,
  `local_builder`), substituter policy (`asked_last`, `vouches_for`), and
  caches and keys. Every store carries all five.
- Only `LocalDBStore` can be served. Its 108 methods hold the engine's
  answers, the daemon and its routes, signing, and about 450 lines of
  building here. 22 sites ask `isinstance(store, LocalDBStore)`, and 41
  annotations name it.
- Building is a property of a store (`local_builder`, `build_here`); a build
  pod is a store that "holds no paths" (`BuildPodStore`).
- Session state goes through a `client: ClientConn` argument on every call
  (`connection.py:70`).
- An absent ability is a `None` field or a spec flag (`local_builder`,
  `new_auto_gc`, `recursive_server`), and `BucketEngine` declares methods
  that raise `NoFiles`.
- The scheduler's records live in the store's database (`ctx.db =
  local_store.db`).

Nix shares some of this: its builder casts to the concrete `LocalStore`
(`derivation-building-goal.cc:400`; `worker.cc:293`, "TODO GC interface?").

## Principles

- **P1. Interfaces by inheritance, implementations by composition.** An
  ability is an abstract class with no state, as Nix's mixins are. A class
  inherits the abilities it has; parts it holds do the work. Each ability
  inherits `Store`, as `GcStore : virtual Store` does. Only `Store` has an
  `__init__`, so the diamond on `Store` has no order to get wrong.
- **P2. One interface, Nix's names.** `Store` holds Nix's methods with plain
  types: no wire request, connection, scheduler field or policy.
- **P3. Any store can be served.** A front takes a `StoreService`: a `Store`
  plus the goal engine (below). Nix's daemon takes any `Store`
  (`daemon.hh:11`).
- **P4. Building is not a property of a store.** A builder builds a
  derivation into a store; the scheduler holds builders.
- **P5. Session state is a context.** The client's options, trust, log sink
  and trace are in a context variable, as Nix keeps them per worker.
- **P6. An absent ability is an absent class.** A method that raises because
  the store cannot is a fault. `isinstance(store, Ability)` asks;
  `require(store, Ability)` asks and fails with Nix's "%s not supported by
  store '%s'" (`store-cast.hh`). Nix calls each `require` after `startWork`
  (`daemon.cc:694`, `:705`, `:723`, `:775`, `:1017`), so the op fails and
  the session stays.
- **P7. Data has one owner.** A store's catalog holds what is true of its
  paths. The scheduler's records belong to the instance, not to a store.

## The layers

```
fronts       daemon protocol · HTTP cache · REAPI · FUSE        take a StoreService
service      StoreService = Store + goal engine (substituters, scheduler)
               └─ RestrictedService: recursive Nix
stores       EngineStore · LocalEngineStore · DaemonStore · BinaryCacheStore · LocalStoreSubstituter
               └─ RoutedStore (a stage: engine + daemon, per-op routes, shadow)
parts        Catalog (SQLite, Postgres, Layered) · Content (Disk, Overlay, Lower, Bucket)
             Signer · StateDir (roots, locks, logs) · PathInfoCache
───────
builders     SandboxBuilder · RemoteBuilder · PodBuilder           held by the scheduler
services     AutoGC · cold tier · output uploads
instance     InstanceState (build records, placements, provisioning) · Machine (monitors, helpers)
```

## The interface and its abilities

**`Store`** (every store): `is_valid_path`, `query_path_info`,
`query_path_infos`, `query_valid_paths(paths, substitute=False)`,
`query_all_valid_paths`, `query_path_from_hash_part`, `query_referrers`,
`query_valid_derivers`, `query_derivation_output_map`, `query_closure`,
`query_closure_with_info`, `read_nar`, `read_derivation`, `add_to_store`
(a NAR), `add_to_store_from_dump` (op 7), `add_multiple_to_store`,
`query_realisation`, `register_drv_output`, `start`, `close`; properties
`store_dir`, `human_readable_uri`, `keeps_provenance`.

| ability | methods | who has it | Nix |
| --- | --- | --- | --- |
| `GcStore` | `collect_garbage`, `find_roots`, `add_temp_root`, `add_indirect_root`, `add_perm_root` | every engine store, `DaemonStore` | `GcStore`, `IndirectRootStore`, `LocalFSStore::addPermRoot` |
| `LogStore` | `get_build_log`, `add_build_log` | every engine store, `DaemonStore`, binary caches (`log/`) | `LogStore` |
| `SignatureStore` | `add_signatures` | every engine store, `DaemonStore`, writable caches | `Store::addSignatures` |
| `SigningStore` | `sign_paths`: with the store's own keys | a store with a `Signer` | `secret-key-files` |
| `VerifyStore` | `verify_store` | every engine store, `DaemonStore` | `Store::verifyStore` |
| `NarHashIndex` | `query_path_from_nar_hash` | every engine store | none: the HTTP cache's `/nar/<hash>` |
| `LocalFSStore` | `files_of(path)` | `LocalEngineStore` | `LocalFSStore` |
| `OptimiseStore` | `optimise_store` | `LocalEngineStore`, `DaemonStore` | `Store::optimiseStore` |
| `LocalBuildStore` | `place`, `register_placed`, path locks | `LocalEngineStore` | `LocalBuildStoreConfig` (`local-store.hh:36`) |
| `BuildingStore` | `build_paths`, `build_derivation`, `ensure_path`, `query_missing`, `query_substitutable_paths` | `DaemonStore` | `RemoteStore` forwards these |

`NIX-DEVIATION` candidate: Nix gives perm and indirect roots to
`LocalFSStore` only. pynixd keeps its roots in its state directory and
catalog (`PynixdGCRoot`), so a store with no files has them too.

`VerifyStore` covers a bucket: verify walks the catalog and checks each
path's content through `Content.contents_good`, which a bucket answers from
the object. Today `BucketEngine` refuses it (nixidae/nixidae#1853).

## Every worker op, by layer

| layer | ops |
| --- | --- |
| `Store` | IsValidPath, QueryPathInfo, QueryPathInfos, QueryValidPaths (no substitute), QueryAllValidPaths, QueryReferrers, QueryValidDerivers, QueryPathFromHashPart, QueryDerivationOutputMap, QueryRealisation, RegisterDrvOutput, NarFromPath, AddToStore, AddToStoreNar, AddMultipleToStore, and pynixd's closure ops |
| abilities | AddTempRoot(s), AddIndirectRoot, AddPermRoot, FindRoots, CollectGarbage (`GcStore`); AddBuildLog (`LogStore`); AddSignatures (`SignatureStore`); VerifyStore; OptimiseStore |
| `StoreService` | QueryValidPaths with substitute, QuerySubstitutablePaths, QuerySubstitutablePathInfo(s), QueryMissing, EnsurePath, BuildPaths, BuildPathsWithResults, BuildDerivation, QueryActiveBuilds, SubmitOutput |
| front only | SetOptions (the session) |

## Engine stores

An engine store is Nix's `LocalStore` without the files as a given. It runs
the algorithms (add, register, GC, verify) over parts:

- **`Catalog`**: the Nix tables and the store's own tables (`PathAccess`,
  `HeldBy`, the liveness tables, `BucketNar`). `SqliteCatalog`,
  `PostgresCatalog`, and `LayeredCatalog(own, lower)`, which reads the
  lower store's database: what `LayeredEngine` overrides today (the reads,
  `register_valid_paths`, `register_drv_output`).
- **`Content`**: where the bytes are. Its methods come from what the engine
  subclasses override today:

| `Content` method | `DiskContent` | `BucketContent` | `LowerContent`, `OverlayContent` |
| --- | --- | --- | --- |
| `put(path, source, info, repair)` | restore to a temporary, rename | intent row; upload through `CheckedSource`, or `check_source` against a shared object | upper as disk |
| `publish(info)`, after registrations are ready | nothing | the narinfo | nothing |
| `nar(path)` | dump the tree | stream the object | read through |
| `contents_good(path)` | hash the tree | hash the object | as disk |
| `remove(path)` | delete the tree | narinfo; NAR when no row shares it; the row | refuse a lower path; whiteout (overlay) |
| `entries()` | the store directory | the catalog rows | upper only |
| `recover(since)` | the unclean check | sweep rows whose path is not valid | as disk |
| `put_dump(path, dump)` (optional fast path) | write the tree, with copy offload | none: the engine frames a NAR | as disk |
| `tree(path) -> Path` (only on a local content) | the path | — | the path; `remount` |

  `BucketContent` holds `BucketNarTables` from the catalog: the rows are
  the bucket's, kept where the transaction is.
- **`Signer`**, **`StateDir`** (temp roots writer, GC roots, path locks,
  build logs), and the add and GC settings (`nix config show`).

Two classes:

- **`EngineStore`**: `Store`, `GcStore`, `LogStore`, `SignatureStore`,
  `VerifyStore`, `NarHashIndex`, and `SigningStore` when it has a signer
  (a subclass `SigningEngineStore`, or the signer is required: see the open
  questions).
- **`LocalEngineStore(EngineStore)`**: adds `LocalFSStore`,
  `OptimiseStore`, `LocalBuildStore`. The factory picks it when the content
  is local.

The S3 store is `EngineStore(PostgresCatalog, BucketContent(s3),
Signer(key), StateDir)`. No subclass, no flag; `BucketEngine` becomes
`BucketContent`.

## Other stores

- **`DaemonStore`**: Nix's `RemoteStore`, over unix, ssh or reverse ssh. It
  has every ability and `BuildingStore`. Pools, handshakes, `SetOptions`,
  the trace and its `PathInfoCache` stay inside.
- **`BinaryCacheStore`** and its transports; **`LocalStoreSubstituter`**:
  as today, plus `LogStore` and `SignatureStore` where they write.

## RoutedStore: a stage

`RoutedStore(engine: LocalEngineStore, daemon: DaemonStore, routes)` answers
each `Store` and ability method from the engine, the daemon, or both with a
compare (the shadow). It has exactly `LocalEngineStore`'s abilities: the
daemon serves the same files. It replaces `routes`, `_shadow`,
`WriteRouter`, `nar_route` and the routes in `NarReader`.

Two route checks leave the routes, because they are not store operations:

- **BuildDerivation on the daemon** (`goals/engine.py:363`): the host
  daemon becomes a `RemoteBuilder` that builds into the served store. The
  scheduler chooses it or the sandbox like any builder.
- **EnsurePath on the daemon** (`goals/substitute_paths.py:52`,
  `own_ensure_path`): the daemon becomes the last substituter
  (`last_resort`), for the substituters only it reaches.

When every route is `pynixd`, the served store is the `LocalEngineStore`
and `RoutedStore` goes.

## StoreService: the store and the goals

`StoreService(store, goals)` is what a front serves. `goals` is the goal
engine (Nix's `Worker`): the substituters, the scheduler, the instance
state. A build or substitution op goes to `store` when it is a
`BuildingStore` (a proxy to a remote daemon) and to the goals otherwise.
This is Nix's split: `Store::buildPaths` runs a `Worker` over `*this`, and
`RemoteStore` overrides it.

`RestrictedService(service, allowed)` is recursive Nix (Nix's
`restricted-store.hh`): reads and writes see only the build's inputs and
its own adds, and its builds go through the same goals.

## Builders

A builder builds one derivation. It names two stores: the one it talks to,
and `builds_into`, where outputs appear.

| builder | talks to | builds into | copies |
| --- | --- | --- | --- |
| `SandboxBuilder(target: LocalBuildStore, machine)` | itself | the target | none |
| `RemoteBuilder(DaemonStore)`, the host daemon | the daemon | the served store's files | none |
| `RemoteBuilder(DaemonStore)`, a remote machine | the daemon | its own store | inputs out, outputs back |
| `PodBuilder` | the pod | the pod's store | as remote |

The scheduler holds builders, and each holds what base `Store` holds for
the scheduler today: features, systems, load, health, mandatory features,
`take_built_outputs`. A store with no local files (the S3 store) takes
outputs by copy. A `SandboxBuilder` over a scratch `LocalEngineStore` can
build for it too: the build lands in the scratch store and is copied, as a
remote build is.

`SandboxBuilder` holds the VMs, the post-build hook, the realisation
registration and the recursive server for its builds. Nix casts to
`LocalStore` here; `LocalBuildStore` is the narrow form of that cast.

## Substituters

A substituter is a `Store` plus policy: `Substituter(store, priority,
trusted, last_resort, joins_every_client, own_key)`. `asked_last`,
`joins_every_client`, `vouches_for` and `opened` leave `Store` for it.

## Sessions

| kind | fields |
| --- | --- |
| `Session` (context variable) | log sink, options (`SetOptions`), role, trace, `on_this_machine`, `serves_build`, `delegated`, pynixd's own options, database reader |
| method argument (Nix's API) | `substitute=`, `repair=`, `check_sigs=` |
| front only | the writer, `standard_features`, `suppress_last`, `keep_logs` |

A front sets the session for each op. A store reads it where Nix reads a
setting. `anyio`'s `start_soon` copies the caller's context and takes no
other (anyio 4.15.1, `abc/_tasks.py:138`), so a task started in an op keeps
the session. Shared work must not: a build that a second client joins was
started under the first. Rule: shared work starts through
`spawn_detached(fn, snapshot)`, which sets its own session at the start of
the task: the build's options (nixidae/nixidae#231), no log sink (clients
follow the build's log), the build's trace link.

Against: a context variable hides a dependency an argument shows, and a test
must set it. For: some 40 methods lose a `client` argument that most only
pass on, and no combinator can forget it.

## Data owners

| owner | tables |
| --- | --- |
| a store's `Catalog` | Nix's tables, `BucketNar`, `PathAccess`, `HeldBy`, `BuildAccess`, `GCRoot`, `Live`, `LivenessStreak` |
| `InstanceState` | `DerivationStats`, `DerivationShape`, `BuildObservation`, `BuildObservationSample`, `PlacementDecision`, `PlacementCandidate`, `ProvisionedInstance` |

The two may share one database file or server, as today. They are two
interfaces, so a store with no catalog of pynixd's (a proxy) can be served
and the scheduler keeps its records.

## Services and the host

- **AutoGC** runs over a `GcStore` whose content is local and measures a
  disk. A bucket store has none, so AutoGC does not start: by construction.
- **Cold tier**: moves paths between two stores (nixidae/nixidae#1842).
- **Output uploads** (`take_built_outputs`): a service the scheduler calls
  after a build.
- **`Machine`**: monitors, pressure, sandbox helpers. Builders and AutoGC
  read it. It is not a store.

## Where each member goes

| today | final |
| --- | --- |
| `Store`: the plain methods, `store_dir`, `human_readable_uri`, `keeps_provenance`, `read_derivation`, `add_text_to_store` | `Store` |
| `Store`: `create_conn`, `call`, `execute`, `retire_idle_connections`, `daemon_client`, `daemon_header` | `DaemonStore` |
| `Store`: `feature_matrix`, `features`, `is_healthy`, `in_flight`, `local_builder`, `external_builder_systems`, `take_built_outputs`, `output_source` | builders (`builds_into`) |
| `Store`: `opened`, `asked_last`, `joins_every_client`, `vouches_for`, `download_size` | `Substituter` (`download_size` stays on `Store`) |
| `Store`: `answers_active_builds` | the scheduler |
| `Store`: `trust_policy` | the instance (`nix.conf` trusted users) |
| `Store`: `db` | `EngineStore.catalog`; `InstanceState` |
| `Store`: `local_tree` | `LocalFSStore.files_of` |
| `Store`: signing keys | `Signer` |
| `Store`: path-info cache, `remember_copied` | `PathInfoCache`, held by `DaemonStore` and `BinaryCacheStore` |
| `LocalHost`: `layout` | `DiskContent` and `StateDir` |
| `LocalHost`: `root_writer`, `nix_config`, `settings` | `StateDir`, the engine's settings |
| `LocalHost`: `monitor`, `helpers`, pressure | `Machine` |

## The annotations

| group (count) | today | final |
| --- | --- | --- |
| the local store: `context.py`, `proxy.py`, `instance.py`, `http_server.py`, `cold_tier.py`, `gc.py` (3) | `LocalStore \| LocalDBStore` | `StoreService`; `gc.py`'s disk reads go to AutoGC |
| output mapping: `context.py` (3), `proxy.py`, `_import.py`, `base.py` | `DaemonStore \| LocalDBStore` | `Store`: a builder's `builds_into`, read with `read_nar` |
| own store: `scheduler.py` (2), `goals/engine.py`, `nar_from_path.py`, `nar_reader.py` (2), `gc.py` | `LocalDBStore` | `LocalBuildStore`, `RoutedStore`, `GcStore` |
| REAPI: `reapi/blobs.py`, `executor.py`, `server.py` (2) | `LocalDBStore` | `StoreService`; blobs through `read_nar`, or `LocalFSStore` for speed |
| `config.py` | the factory | the factory |

## The 22 sites

| site | final | when absent |
| --- | --- | --- |
| `recursive.py:287` | `SandboxBuilder` holds the server | no sandbox, no recursive Nix |
| `http_server.py:598` | `isinstance(store, NarHashIndex)` | the hash-part lookup |
| `goals/engine.py:127` | `store.query_closure` | — |
| `gc.py:834` | `require(store, GcStore)` | the op fails after `startWork` |
| `instance.py:1126` | the goals own the substitution queue | — |
| `handlers/_import.py:87` | `isinstance(store, SigningStore)` | not signed, no error |
| `substitute_paths.py:52`, `goals/engine.py:363` | substituters and builders | — |
| `nar_from_path.py:70-74`, `nar_reader.py:103,140,160`, `local_db.py:1956` | inside `RoutedStore` | — |
| `pod_build.py:73`, `scheduler.py:184,212`, `instance.py:1098`, `execution.py:889` | `SandboxBuilder` | no sandbox builder |
| `instance.py:1263` | REAPI is a front over `StoreService` | — |
| `goals/engine.py:305` | AutoGC | no AutoGC |

## How each store maps

| today | final |
| --- | --- |
| `LocalDBStore`, with daemon | `RoutedStore(LocalEngineStore(Disk), DaemonStore)`; builders: sandbox, host daemon |
| `LocalDBStore`, no daemon | `LocalEngineStore(Disk)`; builder: sandbox |
| `LocalDBStore`, overlay | `LocalEngineStore(LayeredCatalog, OverlayContent)` |
| `LocalDBStore`, lower store | `LocalEngineStore(LayeredCatalog, LowerContent)` |
| `LocalDBStore` + `BucketEngine` | `EngineStore(PostgresCatalog, BucketContent)`; remote builders |
| `SSHStore`, `ReverseStore`, `ExternalUnixStore`, `LocalStore` | `DaemonStore` + `RemoteBuilder` |
| `BuildPodStore` | `PodBuilder` |
| caches, `LocalStoreSubstituter` | unchanged, as `Substituter`s |

## Open questions

- **Signer and the class.** `SigningStore` depends on a part. Either a
  third class pair, or every engine store has a `Signer` that may hold no
  key and then signs nothing. The second breaks P6 a little; the first
  doubles the classes.
- **Parity without pass-through.** A front that writes every byte from a
  method's answer copies each Nix defect itself. Daemonless needs that
  anyway; parity and the differential suite measure it.

## Review log

- **Round 1** (self, scenarios): the sandbox builder needs registration,
  locks and roots (`LocalBuildStore`); builders name `builds_into`; the HTTP
  cache's NAR-hash lookup is an ability; signing has two halves; abilities
  inherit `Store`; overlay is a catalog layer, not only content; the
  session's cost; parity.
- **Round 2** (outside review): `EngineStore` declared abilities a bucket
  refuses, so abilities split into "any content" and "local"; combinator
  abilities stated; `isinstance` beside `require`, and Nix's `require` runs
  after `startWork`; the goal layer named (`StoreService`), and recursive Nix
  restricts it; route checks outside the store go to builders and
  substituters; P7 for the database; session fields by kind and the rule for
  shared builds; tables for `Content`, every op, every member, every
  annotation.

## The steps

After the next review.
