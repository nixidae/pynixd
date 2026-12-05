# The store architecture: the final shape

Status: proposal, awaiting User (2026-12-05). Draft 4, after review rounds
1 to 5 (log at the end). Nothing here is implemented. Nix 2.35.6 is the
reference (`nixpkgs` `nix.src`).

The question is not how to fit a custom store into the present code. It is
the best final shape of pynixd's stores, and then the steps to reach it.

## Goals

1. **Any store can be served.** The managed S3 store
   (nixidae/nixidae#1838) is the first one that is not `LocalDBStore`.
2. **A custom store is small.** It implements what makes it different.
3. **Nix's semantics, pynixd's structure.** Names, answers and errors follow
   Nix. Where Nix's structure is weak, pynixd does better and marks it.
4. **Daemonless is the end state** (`daemonless.md`). The daemon routes, the
   shadow and the managed daemon are a stage, and go with no other change.
5. **A platform for experiments** (`store-engine.md`): an experiment
   replaces one part and touches no other.

## What is wrong today

- `Store` holds five concerns: Nix's methods, the wire (`create_conn`,
  `call`, `execute`), the scheduler (`feature_matrix`, `in_flight`,
  `local_builder`), substituter policy (`asked_last`, `vouches_for`), and
  caches and keys.
- Only `LocalDBStore` can be served. Its 108 methods hold the engine's
  answers, the daemon and its routes, signing, and about 450 lines of
  building here. 22 sites ask `isinstance(store, LocalDBStore)`; 41
  annotations name it.
- Building is a property of a store; a build pod is a store that "holds no
  paths" (`BuildPodStore`).
- Session state is a `client` argument. Of 115 functions in `pynixd/store`
  that take it, 113 only pass it on or ignore it. In all of `pynixd`, 24 of
  176 read a field: `options` 18 times, the log sink 8, the trace 3, the
  database reader 2. No store reads the trust role.
- Absent abilities are `None` fields and spec flags, or methods that raise:
  `BucketEngine` declares verify, optimise, `add_placed` and build logs and
  raises `NoFiles`; a cache without a key has `add_to_store` and refuses.
- The scheduler's records live in the store's database (`ctx.db =
  local_store.db`).

Nix shares part of this: its builder casts to the concrete `LocalStore`
(`derivation-building-goal.cc:400`; `worker.cc:293`, "TODO GC interface?"),
and its base `Store` refuses `queryAllValidPaths` and `queryReferrers` at run
time (`store-api.hh:503`, `:575`).

## Principles

- **P1. Abilities by inheritance, work by composition.** An ability is an
  abstract class with no state and no `__init__`; it inherits `Store`, as
  `GcStore : virtual Store` does. One implementation class per family
  (`EngineStore`, `BinaryCacheStore`, `DaemonStore`) implements its methods
  over parts. The factory composes the concrete class from the family and
  the abilities its configuration has (below).
- **P2. One interface, Nix's names.** `Store` and its abilities hold Nix's
  methods with plain types: no wire request, connection, scheduler field or
  policy.
- **P3. Any store can be served.** A front serves a `StoreService`: a `Store`
  and the goal engine. Nix's daemon serves any `Store` (`daemon.hh:11`).
- **P4. Building is not a property of a store.** A builder builds into a
  store; the scheduler holds builders.
- **P5. Session state is a context.** A context variable holds the client's
  options, log sink, trace and temp-roots handles, as Nix keeps them per
  worker.
- **P6. An absent ability is an absent class.** No method raises because
  the store cannot. `isinstance(store, Ability)` asks; `require(store,
  Ability)` asks and fails with Nix's "%s not supported by store '%s'"
  (`store-cast.hh`). Nix calls each `require` after `startWork`
  (`daemon.cc:694`, `:705`, `:723`, `:775`, `:1017`): the op fails, the
  session stays.
- **P7. Data has one owner.** A store's catalog holds what is true of its
  paths. The scheduler's records belong to the instance.

## The layers

```
fronts       daemon protocol · HTTP cache · REAPI · FUSE              serve a StoreService
service      StoreService = Store + goals (substituters, scheduler, instance keys)
               └─ RestrictedService: recursive Nix
stores       EngineStore · DaemonStore · BinaryCacheStore · LocalStoreSubstituter
               └─ RoutedStore (stage: engine + daemon, routes, shadow)
parts        Catalog: Sqlite, Postgres, Layered · Content: Disk, Overlay, Lower, Bucket
             StateDir (roots, locks, logs) · PathInfoCache · a store key (caches, bucket)
───────
builders     SandboxBuilder · RemoteBuilder · PodBuilder                held by the scheduler
services     PolicyGC · AutoGC · cold tier · output uploads · ManagedDaemon (stage)
instance     InstanceState (records, placements, provisioning) · Signer · Machine
```

## The abilities

| ability | methods | Nix |
| --- | --- | --- |
| `Store` (every store) | `is_valid_path`, `query_path_info`, `query_path_infos`, `query_valid_paths`, `query_path_from_hash_part`, `read_nar`, `read_derivation`, `query_realisation`, `download_size`, `query_closure`, `query_closure_with_info` (a default over `query_path_info`; engines override), `start`, `close`; `store_dir`, `human_readable_uri`, `keeps_provenance` | `Store` |
| `WritableStore` | `add_to_store`, `add_to_store_from_dump` (op 7), `add_to_store_scanning` (op 1001), `add_multiple_to_store`, `register_drv_output` | `Store`, unsupported on a read-only store |
| `IndexedStore` | `query_all_valid_paths`, `query_referrers`, `query_valid_derivers`, `query_derivation_output_map(s)` | unsupported in base (`store-api.hh:503`, `:575`) |
| `GcStore` | `collect_garbage`, `find_roots`, `add_temp_root(s)`, `add_indirect_root`, `add_perm_root` | `GcStore`, `IndirectRootStore`, `LocalFSStore::addPermRoot` |
| `PolicyGcStore(GcStore)` | `mark_paths`, `plan_collection(policy)`, `roots_report`, held-by records | none: pynixd's ops 101, 110 |
| `LogStore` | `get_build_log`, `add_build_log` | `LogStore` |
| `SignatureStore` | `add_signatures` | `Store::addSignatures` |
| `VerifyStore` | `verify_store` | `Store::verifyStore` |
| `OptimiseStore` | `optimise_store` | `Store::optimiseStore` |
| `NarHashIndex` | `query_path_from_nar_hash` | none: the HTTP cache's `/nar/<hash>` |
| `LocalFSStore` | `files_of(path)` | `LocalFSStore` |
| `LocalBuildStore(LocalFSStore)` | `place`, `register_placed`, path locks | `LocalBuildStoreConfig` (`local-store.hh:36`) |
| `BuildingStore` | `build_paths(_with_results)`, `build_derivation`, `ensure_path`, `query_missing`, `query_substitutable_paths`, `query_substitutable_path_info(s)`, `query_valid_paths(substitute=True)` | `RemoteStore` forwards these |

`NIX-DEVIATION` candidate: Nix gives perm and indirect roots to
`LocalFSStore` only. pynixd keeps roots in its state directory and catalog
(`PynixdGCRoot`), so a store with no files has them too.

### Every class against every ability

| class, configuration | Wr | Ix | Gc | Pol | Log | Sig | Ver | Opt | NarH | FS | Bld | Building |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `EngineStore`, disk | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | |
| `EngineStore`, disk, read-only | | ✓ | ✓ | ✓ | | | ✓ | | ✓ | ✓ | | |
| `EngineStore`, overlay or lower | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | |
| `EngineStore`, bucket | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | | ✓ | | | |
| `DaemonStore` | ✓ | ✓ | ✓ | | ✓ | ✓ | ✓ | ✓ | | | | ✓ |
| `BinaryCacheStore`, with a key | ✓ | | | | ✓ | ✓ | | | | | | |
| `BinaryCacheStore`, no key | | | | | | | | | | | | |
| `LocalStoreSubstituter` | | | | | | | | | | ✓ | | |
| `RoutedStore` | as its `EngineStore` |
| `StoreService` | is not a `Store` | | | | | | | | | | | ✓ (through the goals) |

Static class pairs would need eight engine classes. Instead the factory
composes the class: `type(name, (EngineStore, *abilities), {})`, with
`abilities` from the content (local or not), the catalog (writable or not).
The type checker never sees a concrete class: every site narrows on an
ability, which is a real class. `EngineStore` implements every engine
method; an ability it lacks is a method no typed caller can reach, and
`isinstance` answers false. Alternatives refused: static pairs (eight
classes, and more with each part); facets (`require` returns a view, as COM's
`QueryInterface`), which loses the store type at the site.

## Every worker op

| layer | ops (code) |
| --- | --- |
| `Store` | IsValidPath 1, QueryPathInfo 26, QueryPathInfos 50, QueryValidPaths 31 (no substitute), QueryPathFromHashPart 29, QueryRealisation 43, NarFromPath 38; pynixd QueryClosure 104, QueryClosureWithInfo 105 |
| `WritableStore` | AddToStore 7, AddToStoreNar 39, AddMultipleToStore 44, AddToStoreScanning 1001, RegisterDrvOutput 42 |
| `IndexedStore` | QueryAllValidPaths 23, QueryReferrers 6, QueryValidDerivers 33, QueryDerivationOutputMap 41; pynixd QueryDerivationOutputMapBatch 106 |
| `GcStore` | AddTempRoot 11, AddTempRoots 49, AddIndirectRoot 12, AddPermRoot 47, FindRoots 14, CollectGarbage 20 |
| `PolicyGcStore` | pynixd CollectGarbage 101, RootsReport 110 |
| other abilities | AddBuildLog 45 (`LogStore`), AddSignatures 37 (`SignatureStore`), VerifyStore 35, OptimiseStore 34 |
| `StoreService` | QueryValidPaths 31 with substitute, QuerySubstitutablePaths 32, QuerySubstitutablePathInfo 21, QuerySubstitutablePathInfos 30, QueryMissing 40, EnsurePath 10, BuildPaths 9, BuildPathsWithResults 46, BuildDerivation 36, QueryActiveBuilds 48, SubmitOutput 1000; pynixd SignPathInfo 107 (instance keys) |
| instance | pynixd State 111, HostHealth 112, 113 (`Machine`), GhaCacheWait 114 (the cache service), ProbeSystems 108, ProbeFeatures 109 (a builder's probe) |
| front only | SetOptions 19 (the session) |

## Engine stores

`EngineStore` is Nix's `LocalStore` without the files as a given. It runs
add, register, GC and verify over parts.

**`Catalog`**: the Nix tables and the store's own tables (`PathAccess`,
`HeldBy`, `BuildAccess`, `GCRoot`, `Live`, `LivenessStreak`, `BucketNar`).
The GC planner joins them with `ValidPaths` in SQL, so they live with the
Nix tables. `SqliteCatalog`, `PostgresCatalog`, and `LayeredCatalog(own,
lower)`, which reads a lower store's database: what `LayeredEngine`
overrides today (every read, `register_valid_paths`, the realisation pair).

**`Content`**: where the bytes are. Its methods are what the engine
subclasses override today:

| `Content` | `DiskContent` | `BucketContent` | `LowerContent` | `OverlayContent` |
| --- | --- | --- | --- | --- |
| `put(path, source, info, repair)` | restore to a temporary, rename | intent row; upload through `CheckedSource`, or `check_source` against a shared object | as disk | as disk, in the upper |
| `publish(info)`, after registrations are ready, and again on `add_signatures` | nothing | the narinfo, with every `Sig:` | nothing | nothing |
| `nar(path)` | dump the tree | stream the object | dump | dump |
| `read_file(path)` (derivations) | read it | from the NAR | read it | read it |
| `contents_good(path)` | hash the tree | hash the object | hash | hash |
| `remove(path)` | delete the tree | narinfo; NAR when no row shares it; the row | refuse a lower path | whiteout, `remount` |
| `entries()` | the store directory | the catalog rows | upper only | upper only |
| `recover(since)` | the unclean check | sweep rows whose path is not valid | as disk | as disk |
| `put_dump(path, dump)` (fast path) | write the tree, copy offload | none: the engine frames a NAR | as disk | as disk |
| `put_log(drv, log)` | the log directory | `log/` in the bucket | as disk | as disk |
| `tree(path)` (local only) | the path | — | the path | the path |
| `optimise()` (local only) | hard links | — | upper | upper |
| `collect(plan)` hook | nothing | nothing | nothing | upper only, then remount (`OverlayEngine.collect_garbage`) |

`import_nar` and `add_to_store_from_dump` are engine algorithms over
`put`: today `BucketEngine` reimplements them, and in this shape it does not.
The realisation pair of `LowerStoreEngine` is a catalog matter
(`LayeredCatalog`).

Valid pairs, enforced by the factory as the spec validators do today:

| catalog | Disk | Overlay | Lower | Bucket |
| --- | --- | --- | --- | --- |
| Sqlite | ✓ | | | ✓ |
| Postgres | ✓ | | | ✓ |
| Layered | | ✓ | ✓ | |

Read-only takes Disk only. A host-daemon builder needs Sqlite at the
daemon's database path and Disk at the daemon's store: the engine's catalog
*is* the daemon's database.

The S3 store is `EngineStore(PostgresCatalog, BucketContent(s3, key),
StateDir)`. The bucket's key signs every narinfo it publishes: it is the
bucket's identity, a part of its content, as a cache's key is.

## Other stores

- **`DaemonStore`**: Nix's `RemoteStore`, over unix, ssh or reverse ssh. It
  is `BuildingStore`. Pools, handshakes, `SetOptions`, the trace and its
  `PathInfoCache` stay inside.
- **`BinaryCacheStore`** and its transports, **`LocalStoreSubstituter`**: as
  today, with abilities by the matrix.

## RoutedStore: a stage

`RoutedStore(engine, daemon, routes)` answers each method from the engine,
the daemon, or both with a compare (the shadow). It has the abilities of its
engine; the daemon serves the same files and database. It clears the
daemon's `PathInfoCache` for each path the engine writes. It replaces
`routes`, `_shadow`, `WriteRouter`, `nar_route` and the routes in
`NarReader`.

Two route checks leave the routes, because they are not store operations:

- **BuildDerivation on the daemon** (`goals/engine.py:363`): the host daemon
  is a `RemoteBuilder` that builds into the served store. The scheduler
  picks it or the sandbox like any builder.
- **EnsurePath on the daemon** (`goals/substitute_paths.py:52`,
  `own_ensure_path`): the daemon is the last substituter, for the
  substituters only it reaches.

When every route is `pynixd`, the served store is the engine store, and
`RoutedStore` and `ManagedDaemon` go.

## StoreService: the store and the goals

`StoreService(store, goals)` is what a front serves. The goals are Nix's
`Worker`: the substituters, the scheduler, the instance's `Signer` and
`InstanceState`. A build or substitution op goes to the store when it is a
`BuildingStore` (pynixd as a proxy to a daemon), and to the goals otherwise:
Nix's split, where `Store::buildPaths` runs a `Worker` over `*this` and
`RemoteStore` overrides it. Building through the goals needs a
`WritableStore`; on any other store the op fails after `startWork`.

The instance's `Signer` (`secret-key-files`) signs what the goals build and
what an admin adds, and gives the signatures to `SignatureStore`. So no
store has a "sign with your own keys" method, and no store needs one.

`RestrictedService(service, allowed)` is recursive Nix (Nix's
`restricted-store.hh`): reads and writes see only the build's inputs and its
own adds; its builds go through the same goals. Each build job carries the
service it builds for, so a builder needs no reference to the service.

## Builders

The `Builder` interface comes from what execution reads today (`Builder`,
`BuildConn`, `Sandbox`, `Roots` in `execution.py`) and `ScheduledStore`:

- placement: `systems`, `features`, `mandatory_features`,
  `supports_derivation`, `cores`, `pool`, `session_only`, `probe`;
- health and load: `is_healthy`, `record_success`, `record_failure`,
  `disk_full_until`, `in_flight`, the pressure samples;
- `builds_into: Store`, where outputs appear;
- `build(job) -> BuildResult`: the derivation, the session snapshot, the
  service, a log sink.

| builder | talks to | builds into | copies |
| --- | --- | --- | --- |
| `SandboxBuilder(target: LocalBuildStore, machine)` | itself | the target | none |
| `RemoteBuilder(DaemonStore)`, the host daemon | the daemon | the served store | none |
| `RemoteBuilder(DaemonStore)`, another machine | the daemon | its own store | inputs out, outputs back |
| `PodBuilder` | the pod | the pod's store | as remote |

- A **session-only builder** (a client's `--builders`) lives as long as its
  session; the scheduler offers it to that session's builds only.
- A **reverse builder** keeps its identity; each reconnect gives it a new
  `DaemonStore`. Today a reconnect makes a new store object under the same id
  (`scheduler.py:217`).
- **Pod provisioning** makes `PodBuilder`s.
- **Check and repair** build into a store and compare. Today they need the
  local store as builder. With `builds_into`, a check can build anywhere and
  compare NAR hashes: a `NIX-DEVIATION` candidate, measured before it ships.

`SandboxBuilder` holds the VMs, the post-build hook, the realisation
registration and the recursive server. Nix casts to `LocalStore` here;
`LocalBuildStore` is the narrow form of that cast. A store with no local
files takes outputs by copy. A `SandboxBuilder` over a scratch engine store
can build for it, as a remote build does.

## Substituters

`Substituter(store, priority, trusted, last_resort, joins_every_client,
own_key)`: a `Store` and its policy. `opened`, `asked_last`,
`joins_every_client` and `vouches_for` leave `Store`.

## Sessions

| kind | fields |
| --- | --- |
| `Session` (context variable) | log sink, options (`SetOptions`), role, trace, `on_this_machine`, `serves_build`, `delegated`, pynixd's own options, temp-roots handle per store, database reader per catalog |
| method argument (Nix's API) | `substitute=` (service only), `repair=`, `check_sigs=` |
| front only | the writer, `standard_features`, `suppress_last`, `keep_logs` |

Readers: options (connections, build settings), log sink (every op that
logs), trace (`Connection.call`, spans), role (the handlers only), the rest
one reader each.

`anyio`'s `start_soon` copies the caller's context and takes no other
(anyio 4.15.1, `abc/_tasks.py:138`). A child of an op keeps the session, as
it should. Shared work must not. Five sites start shared work under an op
today: `goals/goal.py:53` (a goal's run, which clients share),
`goals/engine.py:306` (collection while building),
`substitution_queue.py:429`, `:845` (an import that clients share),
`build_queue.py:711`. Each long-lived group becomes a `SharedGroup` whose
`spawn(fn, *args, session=snapshot)` takes the snapshot as a required
argument and sets it at the start of the task: the build's options
(nixidae/nixidae#231), no log sink (clients follow the build's log), the
trace link. The type enforces the rule; no convention to forget.

## Data owners

| owner | tables |
| --- | --- |
| a store's `Catalog` | the Nix tables, `BucketNar`, `PathAccess`, `HeldBy`, `BuildAccess`, `GCRoot`, `Live`, `LivenessStreak` |
| `InstanceState` | `DerivationStats`, `DerivationShape`, `BuildObservation`, `BuildObservationSample`, `PlacementDecision`, `PlacementCandidate`, `ProvisionedInstance` |

Two interfaces, which may share one database file or server as today. A
store with no catalog of pynixd's (a proxy) can be served, and the scheduler
keeps its records.

| table group | writers | readers | through |
| --- | --- | --- | --- |
| `PathAccess`, `BuildAccess` | execution, REAPI blobs, the engine (`mark_paths`) | `gc.py`'s planner | `PolicyGcStore.mark_paths`, `plan_collection` |
| `HeldBy` | cold tier | the planner | `PolicyGcStore` held-by records |
| liveness | the liveness walk | the planner, metrics | `PolicyGcStore` |
| `BucketNar` | `BucketContent` | `BucketContent` | the content's own tables |

## Services, the host and configuration

- **PolicyGC**: age, liveness and held-by collection (`gc.py`'s planner)
  over a `PolicyGcStore`. The host-root walk runs only for a `LocalFSStore`
  whose clients run here.
- **AutoGC** (`min-free`): over a `GcStore` whose content is local. A bucket
  store has none, so AutoGC does not start.
- **Cold tier**: moves paths between two stores and records held-by.
- **Output uploads** (`take_built_outputs`): the scheduler calls it after a
  build.
- **`ManagedDaemon`**: the `nix-daemon` process and its socket, today in
  `LocalStore`. A `DaemonStore` talks to the socket. A stage.
- **`Machine`**: monitors, pressure, sandbox helpers.
- **Configuration does not change.** One spec still yields its store, its
  builder and its substituter: the factory maps a spec to those objects, and
  `store-model.md`'s rule that roles are spec settings holds. User decides
  if a new config shape is wanted; this design needs none.

## Where each member goes

| today | final |
| --- | --- |
| `Store`: the plain methods, `store_dir`, `human_readable_uri`, `keeps_provenance`, `read_derivation`, `download_size` | `Store` |
| `Store`: `add_to_store`, `add_multiple_to_store`, `register_drv_output`, `add_text_to_store` | `WritableStore` |
| `Store`: `create_conn`, `call`, `execute`, `retire_idle_connections`, `daemon_client`, `daemon_header` | `DaemonStore` |
| `Store`: `feature_matrix`, `features`, `is_healthy`, `in_flight`, `local_builder`, `external_builder_systems`, `take_built_outputs`, `output_source` | builders |
| `Store`: `opened`, `asked_last`, `joins_every_client`, `vouches_for` | `Substituter` |
| `Store`: `answers_active_builds` | the scheduler |
| `Store`: `trust_policy` | the instance (`nix.conf` trusted users) |
| `Store`: `db` | `EngineStore.catalog`; `InstanceState` |
| `Store`: `local_tree` | `LocalFSStore.files_of` |
| `Store`: signing keys | the instance `Signer`; a cache's or bucket's key in its part |
| `Store`: path-info cache, `remember_copied` | `PathInfoCache` in `DaemonStore`, `BinaryCacheStore` |
| `LocalHost`: `layout` | `DiskContent`, `StateDir` |
| `LocalHost`: `root_writer`, `nix_config`, `settings` | `StateDir`, the engine's settings |
| `LocalHost`: `monitor`, `helpers`, pressure | `Machine` |
| `LocalStore`: socket, subprocess | `ManagedDaemon` |

## The annotations

| group (count) | today | final |
| --- | --- | --- |
| the local store: `context.py`, `proxy.py`, `instance.py`, `http_server.py`, `cold_tier.py`, `gc.py` (3) | `LocalStore \| LocalDBStore` | `StoreService`; `gc.py`'s disk reads go to AutoGC |
| output mapping: `context.py` (3), `proxy.py`, `_import.py`, `base.py` | `DaemonStore \| LocalDBStore` | `Store`: a builder's `builds_into`, read with `read_nar` |
| own store: `scheduler.py` (2), `goals/engine.py`, `nar_from_path.py`, `nar_reader.py` (2), `gc.py` | `LocalDBStore` | `LocalBuildStore`, `RoutedStore`, `GcStore` |
| REAPI: `reapi/blobs.py`, `executor.py`, `server.py` (2) | `LocalDBStore` | `StoreService`; blobs through `read_nar`, `LocalFSStore` as a fast path |
| `config.py` | the factory | the factory |

## The 22 sites

| site | final | when the ability is absent |
| --- | --- | --- |
| `recursive.py:287` | the `SandboxBuilder`'s recursive server, over the job's service | no sandbox, no recursive Nix |
| `http_server.py:598` | `isinstance(store, NarHashIndex)` | the hash-part lookup |
| `goals/engine.py:127` | `store.query_closure` | — |
| `gc.py:834` | `require(store, GcStore)` | the op fails after `startWork` |
| `instance.py:1126` | the goals own the substitution queue | — |
| `handlers/_import.py:87` | the instance `Signer`, then `isinstance(store, SignatureStore)` | not signed, no error |
| `substitute_paths.py:52`, `goals/engine.py:363` | substituters and builders | — |
| `nar_from_path.py:70-74`, `nar_reader.py:103,140,160`, `local_db.py:1956` | inside `RoutedStore` | — |
| `pod_build.py:73`, `scheduler.py:184,212`, `instance.py:1098`, `execution.py:889` | `SandboxBuilder` | no sandbox builder |
| `instance.py:1263` | REAPI, a front over `StoreService` | — |
| `goals/engine.py:305` | AutoGC | no AutoGC |

## Flows

Each flow passes with no concrete-class `isinstance`, no `None` check and no
method that raises "cannot".

1. **A build through the S3 store** (`test_bucket_store_build.py`). The
   front sends BuildPathsWithResults to the goals: the store is not a
   `BuildingStore`. The goals read the derivation (`read_derivation`), find
   no substitute, and the scheduler gives the only builder, a
   `RemoteBuilder`. Execution copies inputs with `read_nar` into
   `builds_into` (`WritableStore`), builds, and copies outputs back into the
   served store (`WritableStore`). Temp roots: `GcStore`. The `Signer` signs
   and `add_signatures` republishes the narinfo with the new `Sig:`, which
   nixidae/nixidae#1853 lists as missing today. Realisations:
   `register_drv_output`. Records: `InstanceState`. Marks: `PolicyGcStore`.
2. **A daemon store with shadow.** QueryPathInfo goes to `RoutedStore`: the
   engine and the daemon, compared. A build: the scheduler picks
   `SandboxBuilder(target=engine)` or `RemoteBuilder(host daemon)`. The
   daemon's outputs are in the engine's catalog: it is the daemon's
   database.
3. **Recursive Nix.** The `SandboxBuilder` serves `RestrictedService(job's
   service, inputs)` in the sandbox through the daemon-protocol front. Its
   adds join the allowed set; its builds go through the goals.
4. **Policy GC and the cold tier on S3.** PolicyGC plans over
   `PolicyGcStore` (marks, `GCRoot`, temp roots, held-by; no host walk, no
   local files). The cold tier copies to the cold store and records held-by.
   The delete goes to `BucketContent.remove`. AutoGC never starts.
5. **An untrusted op 7.** The handler applies the untrusted-user rules
   before `startWork`. Then `require(store, WritableStore)`; the store
   computes the content address; the session's temp-roots handle adds the
   root.
6. **A build a second client joins.** The first client's goal started
   through `SharedGroup.spawn` with a snapshot. The second client joins the
   goal and follows its log. Nothing of the first client's session reaches
   the build but its snapshot.
7. **HTTP cache GET and PUT.** GET of a narinfo: `query_path_from_hash_part`,
   `query_path_info`. GET of a NAR by its hash: `isinstance(store,
   NarHashIndex)`, else 404. PUT: `require(store, WritableStore)`, then
   `add_to_store`.

## Open questions for User

- **Configuration.** The design keeps today's config file. A new shape
  (stores, builders and substituters as separate sections) is possible and
  not needed.
- **Parity without pass-through.** A front that writes every byte from a
  method's answer copies each Nix defect itself. Daemonless needs that
  anyway; the parity and differential suites measure it.

## Review log

- **Round 1** (self, scenarios): `LocalBuildStore` for the sandbox; builders
  name `builds_into`; `NarHashIndex`; signing has two halves; abilities
  inherit `Store`; overlay is a catalog layer; the cost of a session context;
  parity.
- **Round 2** (outside): abilities split into "any content" and "local";
  combinator abilities stated; `isinstance` beside `require`, which Nix runs
  after `startWork`; the goal layer named; route checks go to builders and
  substituters; P7; session fields by kind; shared builds.
- **Round 3** (tables from code): `Content` from the engine subclasses'
  overrides; ops; base `Store` and `LocalHost` members; the 41 annotations.
- **Round 4** (outside): P6 failed in base `Store`; the catalog had tables
  and no interface; `Builder` had no methods; P5 was argued, not measured;
  the op and content tables missed rows; configuration, the managed daemon
  and the signer were not placed; flows wanted.
- **Round 5** (code and traces): the class-ability matrix; `WritableStore`
  and `IndexedStore` from Nix's base refusals; the factory composes classes,
  over static pairs and facets; `PolicyGcStore` over the tables the GC
  planner joins; `Builder` from `execution.py`; P5 measured (113 of 115 store
  functions pass `client` on) and five shared spawns found, enforced by a
  `SharedGroup` type; ops from `STANDARD_OPERATIONS` and the extensions;
  every engine override in `Content`; valid part pairs; signing goes to the
  instance `Signer`, and a cache's or bucket's key is part of its content, so
  `SigningStore` goes; the seven flows, which found the daemon cache
  invalidation in `RoutedStore`, the service on each build job, and the
  session's temp-roots handle.

## The steps

After the final review.
