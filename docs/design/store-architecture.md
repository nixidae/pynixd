# The store architecture: the final shape

Status: built, steps 1 to 11. nixidae/nixidae#1855 is still open. Each step's "As
built" says where the code differs from the design. Draft 6 of the design,
after review rounds 1 to 8 (log at the end). Nix 2.35.6 is the reference
(`nixpkgs` `nix.src`). The sections before "The steps" are the design:
"today", the line numbers and the counts in them are of 2026-12-05, and step
11 removed `RoutedStore`, `DaemonSubstitution` and `ManagedDaemon` again.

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
  building here. 22 sites ask `isinstance(store, LocalDBStore)`, and 27
  annotations in 14 files name it.
- Building is a property of a store; a build pod is a store that "holds no
  paths" (`BuildPodStore`).
- Session state is a `client` argument. Of the 115 functions in
  `pynixd/store` that take it, 113 only pass it on or ignore it; the two
  that read it read `options` and the log sink. No store reads the trust
  role. Eight more functions take a `logs: ClientConn`.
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
  `GcStore : virtual Store` does. Each concrete class is declared, `@final`,
  and lists its abilities; a shared implementation base holds the parts and
  the methods. zuban then checks every concrete class against every ability
  it claims (round 7's stub). zuban names only one missing method of
  several (the stub's class lacked two; zuban named one), so a unit test
  also asserts `__abstractmethods__` is empty for each `@final` store class
  and names them all.
- **P2. One interface, Nix's names.** `Store` and its abilities hold Nix's
  methods with plain types: no wire request, connection, scheduler field or
  policy.
- **P3. Any store can be served.** A front serves a `StoreService`: a `Store`
  and what builds for it. Nix's daemon serves any `Store` (`daemon.hh:11`).
- **P4. Building is not a property of a store.** A builder builds into a
  store; the scheduler holds builders.
- **P5. Session state is a context.** A context variable holds the client's
  options, log sink, trace and temp-roots handles, as Nix keeps them per
  worker.
- **P6. An absent ability is an absent class.** None of pynixd's own stores
  has a method that raises because the store cannot. `isinstance(store,
  Ability)` asks; `require(store, Ability)` asks and fails with Nix's "%s
  not supported by store '%s'" (`store-cast.hh`). Nix calls each `require`
  after `startWork` (`daemon.cc:694`, `:705`, `:723`, `:775`, `:1017`): the
  op fails, the session stays. A wire store is the exception, as Nix's
  `RemoteStore` is: its abilities are its peer's, which can change with the
  protocol version (ops 47 to 50 need 1.36 or 1.38) or a reconnect, so it
  declares every ability and relays the peer's refusal. Two more stores
  relay too. A GHA cache learns whether it may write only when it reads its
  credentials at start, so a cache built to write declares `WritableStore`
  and relays the service's refusal. A read-only disk store declares the
  disk store's abilities and refuses at the first write, in Nix's words
  ("attempt to write a readonly database", which nixft's read-only test
  expects).
- **P7. Data has one owner.** A store's catalog holds what is true of its
  paths. The scheduler's records belong to the instance.

## The layers

```
fronts       daemon protocol · HTTP cache · REAPI · FUSE              serve a StoreService
service      StoreService = Store + builds (the goals, or forward to a daemon)
               └─ RestrictedService: recursive Nix
stores       EngineStore family · DaemonStore · BinaryCacheStore family · LocalStoreSubstituter
               └─ RoutedStore (stage: engine + daemon, routes, shadow)
parts        Catalog (Sqlite, Postgres) · Content (Disk, Overlay, Bucket) · Lower
             StateDir (roots, locks, logs) · PathInfoCache · a store key (caches, bucket)
───────
builders     SandboxBuilder · RemoteBuilder · PodBuilder                held by the scheduler
services     PolicyGC · AutoGC · cold tier · output uploads · ManagedDaemon (stage)
instance     InstanceState (records, placements, provisioning) · Signer · Machine
```

## The abilities

| ability | methods | Nix |
| --- | --- | --- |
| `Store` (every store) | `is_valid_path`, `query_path_info`, `query_path_infos`, `query_valid_paths`, `query_path_from_hash_part`, `read_nar`, `read_derivation`, `query_realisation`, `download_size`, `query_valid_derivers` (default: none), `query_derivation_output_map` (default: from the derivation and its realisations), `add_temp_root` (default: nothing to root), `query_closure`, `query_closure_with_info` (default over `query_path_info`), `start`, `close`; `store_dir`, `human_readable_uri`, `keeps_provenance` | `Store`, with its defaults (`store-api.hh:586`, `:862`; `store-api.cc:447`) |
| `WritableStore` | `add_to_store`, `add_to_store_from_dump` (op 7), `add_to_store_scanning` (op 1001), `add_multiple_to_store`, `register_drv_output` | `Store`, refused by a read-only store |
| `IndexedStore` | `query_all_valid_paths`, `query_referrers` | unsupported in base (`store-api.hh:503`, `:575`) |
| `GcStore` | `collect_garbage`, `find_roots`, `add_indirect_root`, `add_perm_root` | `GcStore`, `IndirectRootStore`, `LocalFSStore::addPermRoot` |
| `PolicyGcStore(GcStore)` | `mark_paths`, `plan_collection(policy)`, `roots_report`, held-by records | none: pynixd's ops 101, 110 |
| `LogStore` | `get_build_log`, `add_build_log` | `LogStore` |
| `SignatureStore` | `add_signatures` | `Store::addSignatures` |
| `VerifyStore` | `verify_store` | `Store::verifyStore` |
| `OptimiseStore` | `optimise_store` | `Store::optimiseStore` |
| `NarHashIndex` | `query_path_from_nar_hash` | none: the HTTP cache's `/nar/<hash>` |
| `LocalFSStore` | `files_of(path)` | `LocalFSStore` |
| `LocalBuildStore(LocalFSStore, WritableStore)` | `place`, `register_placed`, path locks | `LocalBuildStoreConfig` (`local-store.hh:36`) |
| `BuildingStore` | `build_paths(_with_results)`, `build_derivation`, `ensure_path`, `query_missing`, `query_substitutable_paths`, `query_substitutable_path_info(s)`, `query_valid_paths(substitute=True)` | `RemoteStore` forwards these |

`require` is `def require[A: Store](store: Store, ability: type[A]) -> A`.
zuban accepts an abstract class there, and narrows after `isinstance`
(round 7).

### The concrete classes

| class | Wr | Ix | Gc | Pol | Log | Sig | Ver | Opt | NarH | FS | Bld | Building |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `LocalEngineStore` (disk; with a lower part, overlay or separate) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | |
| `EngineStore` (bucket) | ✓ | ✓ | ✓ | ✓ | ✓† | ✓ | ✓† | | ✓ | | | |
| `DaemonStore` (relays its peer) | ✓ | ✓ | ✓ | | ✓ | ✓ | ✓ | ✓ | | | | ✓ |
| `WritableBinaryCacheStore` (with a key) | ✓ | | | | ✓† | ✓ | | | | | | |
| `BinaryCacheStore` | | | | | | | | | | | | |
| `LocalStoreSubstituter` | | | | | | | | | | ✓ | | |
| `NixkubeStoreRequest` (`InPlaceStore`) | | | | | | | | | | | | |
| `RoutedStore` | as `LocalEngineStore` |
| `RestrictedService`'s view | ✓ (adds join the allowed set) | ✓ (filtered) | ✓ (roots and collect do nothing, Nix's answer) | | | | | | | | | builds through `builds`; BuildDerivation refused |

The restricted view is Nix's `RestrictedStore` (`restricted-store.cc:41`):
reads filtered to the allowed paths, adds allowed, `GcStore` with no-op
roots and collection, and `addSignatures`, `addBuildLog` and
`buildDerivation` refused (`:129`, `:145`, `:157`). pynixd declares the
same.

† new behaviour, the maintainer's decision: build logs in a bucket and a cache
(`log/`, which Nix's binary caches have), and verify on a bucket (each
path's object hashed against its catalog row). A read-only engine verifies,
collects and writes marks nowhere: each needs `writable` today
(`engine.py:460`-`:624`). A read-only engine is the disk class all the
same (P6): it refuses at the write, as Nix's read-only `LocalStore` does.

A read-only engine still holds temp roots: `TempRoots(read_only=True)`
holds them in memory and writes nothing (`temp_roots.py:372`), which is
`Store.add_temp_root`.

## Every worker op

| layer | ops (code) |
| --- | --- |
| `Store` | IsValidPath 1, QueryPathInfo 26, QueryPathInfos 50, QueryValidPaths 31 (no substitute), QueryPathFromHashPart 29, QueryValidDerivers 33, QueryDerivationOutputMap 41, QueryRealisation 43, NarFromPath 38, AddTempRoot 11, AddTempRoots 49; pynixd QueryClosure 104, QueryClosureWithInfo 105, QueryDerivationOutputMapBatch 106 |
| `WritableStore` | AddToStore 7, AddToStoreNar 39, AddMultipleToStore 44, AddToStoreScanning 1001, RegisterDrvOutput 42 |
| `IndexedStore` | QueryAllValidPaths 23, QueryReferrers 6 |
| `GcStore` | AddIndirectRoot 12, AddPermRoot 47, FindRoots 14, CollectGarbage 20 |
| `PolicyGcStore` | pynixd CollectGarbage 101, RootsReport 110 |
| other abilities | AddBuildLog 45 (`LogStore`), AddSignatures 37 (`SignatureStore`), VerifyStore 35, OptimiseStore 34 |
| `StoreService` | QueryValidPaths 31 with substitute, QuerySubstitutablePaths 32, QuerySubstitutablePathInfo 21, QuerySubstitutablePathInfos 30, QueryMissing 40, EnsurePath 10, BuildPaths 9, BuildPathsWithResults 46, BuildDerivation 36, QueryActiveBuilds 48, SubmitOutput 1000; pynixd SignPathInfo 107 (the instance's keys) |
| instance | pynixd State 111, HostHealth 112, 113 (`Machine`), GhaCacheWait 114 (the cache), ProbeSystems 108, ProbeFeatures 109 (a builder's probe) |
| front only | SetOptions 19 (the session) |

## Engine stores

An engine store is Nix's `LocalStore` without the files as a given. One
implementation base runs add, register, GC and verify over parts; the three
classes above declare which abilities it offers.

**`Catalog`**: the Nix tables and the store's own tables (`PathAccess`,
`HeldBy`, `BuildAccess`, `GCRoot`, `Live`, `LivenessStreak`). The GC planner
joins them with `ValidPaths` in SQL, so they live with the Nix tables.
`SqliteCatalog`, `PostgresCatalog`. A content may own tables in the catalog
(`BucketNar`): it writes them in the catalog's transaction, so a row and the
registration it guards commit together.

**`Content`**: where the bytes are. Its methods are what the engine
subclasses override today. `LocalContent` is the protocol of a content with
a tree on this machine; only it has `tree` and `optimise`.

| `Content` | `DiskContent` (local) | `OverlayContent` (local) | `BucketContent` |
| --- | --- | --- | --- |
| `put(path, source, info, repair)` | restore to a temporary, rename | as disk, in the upper | intent row; upload through `CheckedSource`, or `check_source` against a shared object |
| `publish(info)`, after registrations are ready, and on each `add_signatures` | nothing | nothing | the narinfo, with every `Sig:`† |
| `nar(path)` | dump the tree | dump | stream the object |
| `read_file(path)` (derivations) | read it | read it | from the NAR |
| `contents_good(path)` | hash the tree | hash | hash the object |
| `remove(path)` | delete the tree | whiteout; `remount` after the collection | narinfo; NAR when no row shares it; the row |
| `entries()` | the store directory | the upper | the catalog rows |
| `recover(since)` | drop each valid path with no files, then hash the paths of `PynixdUnsynced` | as disk | sweep rows whose path is not valid |
| `put_dump(path, dump)` (a fast path) | write the tree, copy offload | as disk | none: the engine frames a NAR |
| `put_log(drv, log)` | the log directory | as disk | `log/` in the bucket† |
| `tree(path)`, `optimise()` (`LocalContent`) | the path; hard links | the path; the upper | — |

† new behaviour. The republish fixes the lag of `Sig:` that
nixidae/nixidae#1853 lists.

`import_nar` and `add_to_store_from_dump` are engine algorithms over `put`.
`BucketEngine` reimplements them today; here it does not.

**`Lower`**: a read-only `LocalEngineStore` under the store, as
Nix's `LocalOverlayStore` holds `lowerStore`. Today `LayeredEngine` holds a
full lower engine and consults it at four points, and the part keeps those
four:

- validity: a miss in the upper catalog copies the lower path's closure up
  (`_sync_from_lower`); on a store that cannot write, it raises
  `LowerPathNeedsSync` as today;
- files: a lower path's tree is the lower store's (`files_of`; with an
  overlay, the mount shows both);
- delete: a path the lower store holds loses only its upper copy, and the
  overlay then needs a remount (`OverlayEngine.delete_store_path`);
- realisations: the lower tables, by the keyings it holds (`load_lower`).

Valid configurations, enforced by the factory as the spec validators do
today:

| catalog | content | lower | class |
| --- | --- | --- | --- |
| Sqlite or Postgres | Disk | none | `LocalEngineStore` |
| Sqlite | Disk | separate directories | `LocalEngineStore` |
| Sqlite | Overlay | the overlay's lower | `LocalEngineStore` |
| Sqlite | Disk, read-only | none | `LocalEngineStore` (refuses at the write, P6) |
| Sqlite or Postgres | Bucket | none | `EngineStore` |

A host-daemon builder needs Sqlite at the daemon's database path and Disk at
the daemon's store: the engine's catalog *is* the daemon's database.

The S3 store is `EngineStore(PostgresCatalog, BucketContent(s3, key),
StateDir)`. The bucket's key signs every narinfo it publishes: the key is
the bucket's identity, a part of its content, as a cache's key is.

## Other stores

- **`DaemonStore`**: Nix's `RemoteStore`, over unix, ssh or reverse ssh. Its
  pools, handshakes, `SetOptions`, the trace, its `PathInfoCache`, and the
  translation for older peers (`request_in_the_shape_this_store_reads`,
  `_old_drv_output_id`, `_old_realisation`, today in `ScheduledStore`) stay
  inside.
- **`BinaryCacheStore`**, **`WritableBinaryCacheStore`** and their
  transports; **`LocalStoreSubstituter`**.

## RoutedStore: a stage

`RoutedStore(engine, daemon, routes)` answers each method from the engine,
the daemon, or both with a compare (the shadow). It has the abilities of a
`LocalEngineStore`: the daemon serves the same files and database. It
subscribes to the engine's `on_change` (`engine.py:81`) and clears the
daemon's `PathInfoCache` for each path the engine writes, including the
writes of a `SandboxBuilder` that targets the engine directly. It replaces
`routes`, `_shadow`, `WriteRouter`, `nar_route` and the routes in
`NarReader`.

Two route checks leave the routes, because they are not store operations:

- **BuildDerivation on the daemon** (`goals/engine.py:363`): the host daemon
  is a `RemoteBuilder` that builds into the served store. The scheduler
  picks it or the sandbox like any builder.
- **EnsurePath on the daemon** (`goals/substitute_paths.py:52`,
  `own_ensure_path`): the daemon is `DaemonSubstitution`, for the
  substituters only it reaches.

When every route is `pynixd`, the served store is the `LocalEngineStore`,
and `RoutedStore` and `ManagedDaemon` go. Step 11 did that: see its "As
built".

## StoreService: the store and what builds for it

`StoreService(store, builds)` is what a front serves. `builds` is
configuration, not an ability of the store:

- **`Goals`**: Nix's `Worker` with the substituters, the scheduler, the
  instance's `Signer` and `InstanceState`. Every pynixd instance serves this
  today: BuildPaths runs pynixd's goals whatever the local store is
  (`proxy.py:612`).
- **`Forward(store: BuildingStore)`**: send the build ops to a daemon. A
  build pod's nested builds go to central this way (`restricted_server(...,
  builds_at=central)` today).

Building through the goals needs a `WritableStore`; on any other store the
op fails after `startWork`.

The instance's `Signer` (`secret-key-files`) signs what the goals build and
what an admin adds, and gives the signatures to `SignatureStore`. No store
has a "sign with your own keys" method.

`RestrictedService(service, allowed)` is recursive Nix (Nix's
`restricted-store.hh`): reads and writes see only the build's inputs and its
own adds; its builds go through the same `builds`. Each build job carries
the service it builds for, so a builder holds no reference to it.

## Builders

The `Builder` interface comes from what execution reads today (`Builder`,
`BuildConn`, `Sandbox`, `Roots` in `execution.py`) and from
`ScheduledStore`:

- placement: `systems`, `features`, `mandatory_features`,
  `supports_derivation`, `cores`, `pool`, `session_only`, `probe`;
- health and load: `is_healthy`, `record_success`, `record_failure`,
  `disk_full_until`, `in_flight`, the pressure samples;
- `builds_into: Store`, where outputs appear;
- `build(job) -> BuildResult`: the derivation, the session snapshot, the
  service, the log sink. The builder owns the whole sequence and its roots,
  as `Executor` does today (`execution.py:739`): it copies the inputs and
  builds on one build connection, whose daemon worker roots them; before
  that connection ends it roots the outputs again on a transfer connection
  (`_hold_outputs`, `execution.py:1135`), which holds them through the copy
  out. Callers see one `build`.

| builder | talks to | builds into | copies |
| --- | --- | --- | --- |
| `SandboxBuilder(target: LocalBuildStore, machine)` | itself | the target | none |
| `RemoteBuilder(DaemonStore)`, the host daemon | the daemon | the served store | none |
| `RemoteBuilder(DaemonStore)`, another machine | the daemon | its own store | inputs in, outputs out |
| `PodBuilder` | the pod | the pod's store | as remote |

- A **session-only builder** (a client's `--builders`) lives as long as its
  session; the scheduler offers it to that session's builds only.
- A **reverse builder** keeps its identity; each reconnect gives it a new
  `DaemonStore`. Today a reconnect makes a new store object under the same id
  (`scheduler.py:217`).
- **Pod provisioning** makes `PodBuilder`s.
- **Check and repair** build and compare. Today they need the local store as
  builder. With `builds_into`, a check can build anywhere and compare NAR
  hashes: a `NIX-DEVIATION` candidate, the maintainer's decision.

`SandboxBuilder` holds the VMs, the post-build hook, the realisation
registration and the recursive server. Nix casts to `LocalStore` here;
`LocalBuildStore` is the narrow form of that cast. A store with no local
files takes outputs by copy. A `SandboxBuilder` over a scratch engine store
can build for it, as a remote build does.

## Substituters

Two kinds, as builders have two:

- **`Substituter(store, priority, trusted, last_resort, joins_every_client,
  own_key)`**: a `Store` and its policy. The goals read a path's info and
  NAR from it and add them to the served store. `opened`, `asked_last`,
  `joins_every_client` and `vouches_for` leave `Store` for it.
- **`DaemonSubstitution(daemon: BuildingStore)`**: the host daemon fetches
  into its own store, which is the served store's files: the goals send it
  EnsurePath and then read validity (`_try_substitute_upstream`,
  `goals/ensure.py:1838`). It reaches the substituters pynixd has no client
  for (`--substituters file:///...`). It is the substitution twin of the
  host-daemon builder, with the same invariant, and goes with it at
  daemonless.

## Sessions

| kind | fields |
| --- | --- |
| `Session` (context variable) | log sink, options (`SetOptions`), role, trace, `on_this_machine`, `serves_build`, `delegated`, pynixd's own options, temp-roots handle per store, database reader per catalog |
| method argument (Nix's API) | `substitute=` (service only), `repair=`, `check_sigs=` |
| front only | the writer, `standard_features` |
| the wire, inside `DaemonStore` and a builder's connections | `suppress_last`, `keep_logs`: arguments of `BuildConn.call`, never in a session |

Readers: options (connections, build settings), log sink (every op that
logs), trace (`Connection.call`, spans), role (the handlers only), the rest
one reader each.

The stderr rules hold with a sink in the context. The sink writes each
message to the client as it arrives and buffers nothing: a `DaemonStore`
relays each of its peer's messages to the sink as it reads it, so a
substituting QueryValidPaths does not grow memory (nixidae/nixidae#507).
The terminating `LogError` never goes to the sink; the front writes it as
the op's answer.

`anyio`'s `start_soon` copies the caller's context and takes no other
(anyio 4.15.1, `abc/_tasks.py:138`). A child of an op keeps the session, as
it should. Shared work must not. In the goals, the substitution queue and
the build queue, five sites start shared work under an op:
`goals/goal.py:53` (a goal's run, which clients share),
`goals/engine.py:306`, `substitution_queue.py:429`, `:845`,
`build_queue.py:711`. Each long-lived group becomes a `SharedGroup` whose
`spawn(fn, *args, session=snapshot)` takes the snapshot as a required
argument and sets it at the start of the task: the build's options
(nixidae/nixidae#231), no log sink (clients follow the build's log), the
trace link. Changing the groups' type finds every other site: a `spawn`
without a snapshot does not type-check.

## Data owners

| owner | tables |
| --- | --- |
| a store's `Catalog` | the Nix tables, `PathAccess`, `HeldBy`, `BuildAccess`, `GCRoot`, `Live`, `LivenessStreak`; a content's own (`BucketNar`) |
| `InstanceState` | `DerivationShape`, `BuildObservation`, `BuildObservationSample`, `PlacementDecision`, `PlacementCandidate`, `ProvisionedInstance`, `BuilderPlatform` (`DerivationStats` is gone: a migration drops it) |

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
- **The start of the stores** (`Server._open_stores`, nixidae/nixidae#2377). The
  host starts every configured store at once. A configured store is in
  `ctx.stores` from construction, so its id stays its own and set-up code
  (the cold tier, the module preload, the build-pod stores, the substituter
  list a client names, the handshake's feature matrix) finds it. A store is
  *started* when `add_store` has hosted it: `PynixdContext.started(store)`.
  Before that, `ctx.starting` holds it with the time its start began; the
  constructor fills it for every configured store, so no window opens before
  `_open_stores` runs. Only the readers that send work to a store ask
  `started`:
  - placement: `Scheduler.stores` leaves out a store that has not started;
    the allocator starts with that set, which holds no configured store, and
    gets each store from `on_store_added` when its start ends;
  - substitution: `SubstitutionQueue.substituters` and `http_substituters`
    leave it out. `configured_substituters` keeps it, so a client that names
    its URL gets this backend and not a second one;
  - the choice of the scheduler (`DaemonProxy.use_scheduler_for_builds`): a starting or
    failed builder counts as a builder, so the build queues and does not fall
    to the local daemon's "no builder for this system".

  Refused: a configured store enters `ctx.stores` only when it has started
  (proposed first). The readers above need the store before it starts. GC is
  the worst case: with the cold store missing, `cold_tier_of` gives no tier,
  the uploader never starts, and the age rule deletes paths no cold copy
  covers. Moving about ten readers to a second view costs more than the
  three filters.

  GC while the cold store starts: the age rule deletes an aged path only
  when the local database's record shows a cold copy (`ColdTier.covered`
  reads `PynixdHeldBy`, not the bucket). A starting cold store changes no
  row. With `gc_cold_verify`, the pass asks the bucket before it deletes
  (`_cold_still_holds`); a cold store that has not started cannot answer,
  so that pass deletes nothing and says why. The cold uploader and the
  build-log sweep wait for the cold store's start to end
  (`Server._cold_store_started`, on `PynixdContext.until_started`), not
  only for the open limit: the bucket refuses every call before its start.
  After a failed start they do nothing, so the sweep deletes no log without
  its cold copy.

  GC after the cold store's start failed (nixidae/nixidae#2481): the store is
  out of `ctx.stores`, as is one whose background loop raised, and one that
  another store took the id of. `PynixdContext.cold_store` keeps the last
  object, and the collector, the sweep and the uploader take it from there.
  So a configured cold tier never reads as none: the collector deletes only
  what the record shows in the bucket, and nothing with `gc_cold_verify`.
  `_restart` makes a new store object, so `Server._start_cold_tier` runs
  again when it starts: a new `ColdUploader` and a new `LossWatch`. Those of
  the failed object have ended, and a drive that waits on that uploader ends
  with it (`ColdUploader.stop`). A drain starts neither. When a `gc_stable`
  store comes back, the uploader that runs gets the new object.

  What ends each wait:
  - `stores_opened` (the first scheduling pass, substitution, the `.narinfo`
    server, a build pod): set when every configured store has started or
    failed, or after `STORES_OPEN_LIMIT` (30 s). A `finally` sets it too, so
    a cancelled or failed `_open_stores` (shutdown, a bug) frees every waiter.
  - The local store's start (`_start_inner`: its lease, its schema wait, its
    migration, its open) has no time limit. Without it pynixd serves nothing,
    so a failure raises out of `Server.start` and the daemon ends with the
    error; systemd starts it again. A migration that makes progress is never
    cut off. `pynixd state` cannot answer yet, so the journal shows the wait.
  - One start of another configured store (`_start_store` from `_open_stores`
    or `_restart`, and `add_store` refuses its id until it is removed; a store
    that a client names has the same limit, [](waits.md), change 6): ends when it succeeds, when it raises, or after
    `STORE_START_LIMIT` (120 s) for a store that dials:
    every store but an `EngineStore`. The limit counts the dial: connect,
    login, remote command, handshake. Every engine store that writes migrates
    its database in its start (`EngineStore.start`), and may check an unclean
    stop, which can take minutes; it has no limit, and the build wait below
    bounds what a build pays for it. A migration is one transaction: a cancel
    leaves no table, and the next start migrates clean (measured on SQLite,
    each of 64 statements). Two waits on another process have no limit and
    no log line yet: the big lock (`flock` shared) and PostgreSQL's advisory
    lock. They belong to the liveness design (nixidae/nixidae#2379). A dialling start
    over the limit fails as unreachable, and `_restart` tries again with
    backoff. A store that answers after the limit closes with its cancelled
    start. Shutdown cancels a start, as it closes
    the background task group. A drain cancels the restart loops and the
    attempt inside one (`_stop_singletons`): the successor opens its own
    stores. A first start from `_open_stores` goes on through a drain, and a
    start that fails in a draining process spawns no restart loop.
  - A build that only a starting configured store can take waits for it, by
    the rules for a store whose start failed for want of a connection
    (`Placer._start_waits`, nixidae/nixidae#1901). `Scheduler._start_failures`
    gives each starting configured store as an unreachable `StartFailure`
    marked `starting`. The wait counts from the first pass that found the
    store away, up to the store's `unreachable_wait`. When the store starts,
    `on_store_added` runs a pass. When its start fails, the wait goes on as a
    failed start. The client reads "waits for store X, which is starting
    since 18:01:02 UTC": a clock time, not seconds, so the text stays the
    same from pass to pass and the client is told once. For a store that
    still starts the deadline is final: nothing asks it to start again, so
    the build fails at the deadline, and the message names the store and the
    time its start began. After a failed start the message gives the start's
    error.
  - A build that a started store can take does not wait: placement reads the
    start waits only when no started store took the build, and before it
    fails one. A store added at run time (a session's builder, a reverse
    builder, a build pod) is not in the wait: its adder awaits `add_store`.
  - A store whose systems are not declared supports every build that needs no
    feature until its handshake. Such a build waits for it, as for a failed
    start of the same store today; `unreachable_wait` bounds it.

  What a store that starts late does: `on_store_added` gives it to the
  allocator and runs a pass. A build that waits for it goes to it. A build that
  another store took stays there. Substitution asks it from the next query
  on. A query that ran without it may have built what it could have
  downloaded; the open limit bounds that cost.

  What the open limit costs: each start of pynixd holds its first pass and
  its substitution for at most 30 s, with no message to the client. A Nix
  client sets no limit on a daemon operation, so it waits. A CI job pays it
  once per pynixd start. 10 s was too short: in CI a test server's builder
  took more than 10 s to start under load.

  Seen from outside: the warning `stores_opened_without` names the stores
  still starting, `store_start_failed` gives the reason, and `pynixd state`
  has a row for each store in `ctx.stores` and each failed start:
  `starting_s` while a start runs, `start_error` after a failed one.

  A later reader of `ctx.stores` that sends work to a store must ask
  `started`; the docstring of `PynixdContext.stores` says so. A meta test
  that lists each reader with its reason would enforce it. It is not taken
  here: about 35 readers, and a list that moves with each of them.

  Next step: per-question readiness. Each reader waits for the stores that
  its question needs (a substitution for the client's caches, a build pod for
  central) and not for the whole set.
- **Configuration does not change.** One spec still yields its store, its
  builder and its substituter: the factory maps a spec to those objects, and
  `store-model.md`'s rule that roles are spec settings holds.

## Where each member goes

| today | final |
| --- | --- |
| `Store`: the plain reads, `store_dir`, `human_readable_uri`, `keeps_provenance`, `read_derivation`, `download_size`, `add_temp_root` | `Store` |
| `Store`: `add_to_store`, `add_multiple_to_store`, `register_drv_output`, `add_text_to_store` | `WritableStore` |
| `Store`: `create_conn`, `call`, `execute`, `retire_idle_connections`, `daemon_client`, `daemon_header` | `DaemonStore` |
| `Store`: `feature_matrix`, `features`, `is_healthy`, `in_flight`, `local_builder`, `external_builder_systems`, `take_built_outputs`, `output_source` | builders |
| `Store`: `opened`, `asked_last`, `joins_every_client`, `vouches_for` | `Substituter` |
| `Store`: `answers_active_builds`; `trust_policy` | the scheduler; the instance (`nix.conf` trusted users) |
| `Store`: `db` | `Catalog`; `InstanceState` |
| `Store`: `local_tree`; signing keys | `LocalFSStore.files_of`; the instance `Signer`, or the key of a cache or bucket |
| `Store`: path-info cache, `remember_copied` | `PathInfoCache` in `DaemonStore`, `BinaryCacheStore` |
| `ScheduledStore`: placement, health, probe; the translation for older peers | builders; `DaemonStore` |
| `LocalHost`: `layout`; `root_writer`, `nix_config`, `settings`; `monitor`, `helpers`, pressure | `DiskContent`, `StateDir`; the engine; `Machine` |
| `LocalStore`: socket, subprocess | `ManagedDaemon` |

`LocalDBStore`'s 108 methods, by destination:

| destination | methods |
| --- | --- |
| the engine family (implementation base) | `read_derivation`, `add_text_to_store`, `root_writer`, `db`, `query_closure_sizes`, `register_valid_paths`, `nar_pieces`, `read_nar`, `add_to_store`, `add_multiple_to_store`, `import_settings`, `contents_good`, `start`, `close`, `_run`, `_start_sync` (`Content.recover`), `finish_sync`, and every `own_*` read and write the engine answers (`own_is_valid_path` to `own_query_path_from_hash_part`, `own_find_roots`, `own_query_realisation`, `own_register_drv_output`, `own_query_derivation_output_map`, the `op_query_*` closures and batches) |
| `RoutedStore` | `execute`, `_own_answer`, `_shadow`, `_refuse_routes_without_a_database`, `_refuses_a_database`, `nar_route`, the `op_*` delegations, `own_ensure_path`, `own_nar_from_path` |
| `DaemonStore` (the daemon half) | `daemon_client`, `create_conn`, `transfer_conn`, `call`, `retire_idle_connections`, `daemon_header`, `read_nix_config`, `version` |
| `SandboxBuilder` | `own_build_derivation`, `build_here`, `_vm_for`, `local_build_settings`, `external_builder_systems`, `_session_build_settings`, `_left_to_the_daemon`, `sandbox`, `_recursive_unsupported`, `_check_unsupported`, `_known_paths`, `_ca_derivations`, `_realisations_unsupported`, `_realisation_keys`, `_realised`, `_register_realisations`, `post_build_hook_after`, `_post_build_hook`, `probe_own_builder`, `_send_probe`, `builds_here`, `local_builder`, `features`, `feature_matrix`, `proven_feature_matrix`, `is_healthy`, `in_flight`, `probe`, `output_source` |
| the scheduler | `answers_active_builds`, `op_query_active_builds` |
| `StoreService` (goals) | `own_query_substitutable_paths`, `own_query_substitutable_path_info(s)`, `_substitutable_path_infos` |
| the instance `Signer` | `sign_pulled`, `sign_added`, `sign_paths`, `op_sign_path_info` |
| AutoGC | `_free_space`, `_auto_collect` |
| the instance | `trust_policy`, `keeps_provenance` (a spec setting) |
| the session | `_session_reader` |
| the factory | `__init__` |

## The annotations

27 annotations in 14 files name `LocalDBStore`.

| group | today | final |
| --- | --- | --- |
| the local store: `context.py`, `proxy.py`, `instance.py`, `http_server.py`, `cold_tier.py`, `gc.py` (3) | `LocalStore \| LocalDBStore` | `StoreService`; `gc.py`'s disk reads go to AutoGC |
| output mapping: `context.py` (3), `proxy.py`, `_import.py`, `base.py` | `DaemonStore \| LocalDBStore` | `Store`: a builder's `builds_into`, read with `read_nar` |
| own store: `scheduler.py` (2), `goals/engine.py`, `nar_from_path.py` (2), `nar_reader.py` (2), `gc.py` | `LocalDBStore` | `LocalBuildStore`, `RoutedStore`, `GcStore` |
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
| `pod_build.py:73`, `scheduler.py:184,212`, `instance.py:1098`, `PodBuilder._farm_root` (`builders.py`) | `SandboxBuilder` | no sandbox builder |
| `instance.py:1263` | REAPI, a front over `StoreService` | — |
| `goals/engine.py:305` | AutoGC | no AutoGC |

## Flows

Each passes with no concrete-class `isinstance`, no `None` check and no
method that raises "cannot".

1. **A build through the S3 store** (`test_bucket_store_build.py`). The
   front sends BuildPathsWithResults to `Goals`. The goals read the
   derivation, find no substitute, and the scheduler gives the only builder,
   a `RemoteBuilder`. Its `build(job)` copies the inputs (`read_nar` into
   its store), builds and copies the outputs into the served store
   (`WritableStore`), and hands the roots from the build connection to a
   transfer connection between the two. Temp roots on the served store:
   `Store.add_temp_root`.
   The `Signer` signs; `add_signatures` republishes the narinfo with the new
   `Sig:`. Realisations: `register_drv_output`. Records: `InstanceState`.
   Marks: `PolicyGcStore`.
2. **A daemon store with shadow.** QueryPathInfo goes to `RoutedStore`: the
   engine and the daemon, compared. A build: the scheduler picks
   `SandboxBuilder(target=engine)` or `RemoteBuilder(host daemon)`. A sandbox
   write reaches the engine, whose `on_change` clears the daemon's cache.
   The daemon's outputs are in the engine's catalog: it is the daemon's
   database.
3. **Recursive Nix.** The `SandboxBuilder` serves `RestrictedService(job's
   service, inputs)` in the sandbox through the daemon-protocol front. Its
   adds join the allowed set; its builds go through the same `builds`.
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
   goal and follows its log. Nothing of the first session reaches the build
   but its snapshot.
7. **HTTP cache GET and PUT.** GET of a narinfo: `query_path_from_hash_part`,
   `query_path_info`. GET of a NAR by its hash: `isinstance(store,
   NarHashIndex)`, else 404. PUT: `require(store, WritableStore)`, then
   `add_to_store`.
8. **A daemon-only local store, and a pod's nested build.** A local store
   with no database is `DaemonStore(managed or host)`; `builds` is `Goals`,
   and the host daemon is a `RemoteBuilder` into it, as `proxy.py:612` does
   today. In a pod, `StoreService(pod store, Forward(central))` restricted
   by the job sends a nested BuildPaths to central.

## The maintainer's decisions

- **New behaviour on a bucket and a cache**: build logs (`log/`), verify on
  a bucket, and the narinfo republished on `add_signatures`.
- **`NIX-DEVIATION` candidates**: GC roots on a store with no files (Nix
  gives roots to `LocalFSStore` only); a check that builds anywhere and
  compares NAR hashes.
- **Configuration** stays as it is. A new shape, with stores, builders and
  substituters as separate sections, is possible and not needed.
- **Storage and indexing compose** (2026-12-07). A catalog and a content
  are separate parts, and a store is put together from them. The daemon
  store holds an `EngineStore` as its index; it does not inherit one. Later
  parts must fit without a new class tree: a content-defined chunk store
  (as snix's castore), and a BitTorrent v2 substituter that also serves
  store paths to a swarm.
- **One writer per indexed bucket** (2026-12-07, a known limit). An
  `EngineStore` over a bucket is the only writer to that bucket; its
  catalog is the authority. It must survive objects that disappear (an
  object store that loses data): verify finds them, and the catalog drops
  the path. It never shares the bucket with another owner. As built, the two
  processes of a hand-over both write the bucket, under
  [locks that the catalog gives both](bucket-path-locks.md).
- **High availability is leader and follower** (2026-12-07, future work,
  nixidae/nixidae#1407). Two instances share one catalog only in that mode:
  the follower forwards each connection to the leader and takes over when
  the leader dies. Nothing in the stores assumes a second writer. As built, the
  second instance forwards nothing: it waits for [the lease](upgrade-handover.md)
  and serves nothing until then.
- **nixkube's daemon-writing shapes go daemonless, made explicit**
  (2026-12-09). nixkube refuses the old values at evaluation, with a
  message that names the change. No deployment's writes move from a daemon
  to pynixd without its configuration saying so.

Parity is a measurement, not a decision: a front that writes every byte
from a method's answer copies each Nix defect itself, as daemonless needs
anyway, and the parity and differential suites measure it.

## The steps

Each step keeps every gate and guest suite green and lands on its own. A
step that changes an answer says so and names the test that proves it;
every other step changes no wire byte, and parity and the differential
suite prove that.

1. **Sessions.** `Session` as a context variable, set by the front for each
   op. `SharedGroup` for the long-lived groups, with a required snapshot;
   the five sites move, and the type finds the rest. Then the store layer
   loses its `client` and `logs` arguments, one method family per commit.
   No answer changes; nixidae/nixidae#231's test proves the options.
   As built:
   - `Session` holds the client's connection, and the readers take its
     options, trace and sink from there. The fields of the Sessions table
     stay on `ClientConn` until a step needs them apart.
   - `Connection.call` reads no session: it takes `sink`, `traceparent` and
     `options` as arguments, because a build passes its log clock as the
     sink. `DaemonStore.call` reads the session (`for_the_session`).
   - A goal runs under the whole session of the op that made it, not under
     the snapshot above (options and trace, no sink). Five goal sites act for
     the first watcher with options, through `session.serving(client)`, as
     `_run` of `goals/build_derivation.py` already did. Step 6 makes the
     real snapshot: a build that outlives its client cannot hold that
     client's connection.
   - pynixd's own work inside an op runs `detached()`: a probe, an import
     (`import_nar`, the writes of `LocalDBStore` itself), the copy between
     stores, a lookup the client never sees.
   - The daemon route of OptimiseStore, AddSignatures, AddBuildLog,
     AddPermRoot and AddIndirectRoot carries the session's options and
     streams the daemon's lines, as every other forwarded op. Nix reads no
     setting there, so the answer is the same, and the pool keeps the
     client's connection.
2. **Abilities.** The ability classes and `require`. Today's classes declare
   what they have. `LocalDBStore(spec)` builds `@final` `DiskDBStore` or
   `BucketDBStore`, and a cache with a key builds `Writable<Cache>`, so each
   declares exactly its abilities from this step on; step 9 renames them.
   The handlers ask with `require` after `startWork`. **Changes answers**:
   refusals take Nix's text ("%s not supported by store '%s'"). A unit test
   per ability, and the `__abstractmethods__` test. As built:
   - `LocalDBStore` keeps `BuildingStore` (`WireBuilds`) until 9c:
     `DaemonSubstitution` sends `ensure_path` and `query_missing` to it.
   - A `DiskDBStore` substituter gives the import its files (`files_of`), as
     `LocalStoreSubstituter` does, so the kernel copies them.
   - AddPermRoot needs `GcStore`, not Nix's `LocalFSStore`: pynixd keeps
     roots in the catalog, so a bucket store takes them (NIX-DEVIATION).
   - A writable cache adds text files and registers realisations, in both
     Nix 2.34's `realisations/` and 2.35's `build-trace-v2/` layouts.
   - Nix's base defaults (derivers, the output map, temp roots) move to
     step 5: only the served store is asked for them, and only step 5 lets a
     cache be the served store.
3. **Substituters.** `Substituter` takes `opened`, `asked_last`,
   `joins_every_client`, `vouches_for` and the policy fields off `Store`;
   `DaemonSubstitution` takes the daemon's EnsurePath. As built:
   - `StoreSpecBase.to_substituter(store)` is the factory. A store keeps
     the spec it came from, because `Server` takes stores and not specs;
     the queue makes one substituter for each configured store, and
     `ClientSubstituters` one for each backend a client names.
   - A binary cache's substituter is a `CacheSubstituter`. What changes
     after the store exists stays a fact of the cache and the substituter
     reads it: `nix-cache-info`'s `Priority` when the spec names none,
     whether the cache opened, and the cold tier's own key.
   - `priority` also ranks builders, so `Store` keeps it until step 6;
     `nix-cache-info` no longer overwrites it. `want_mass_query` stays on
     the store.
   - `DaemonSubstitution(daemon, served)` holds EnsurePath, the validity
     read after it, and the daemon's plan (`query_missing`). Both are the
     local store until 9c. `LocalDBStore` keeps `BuildingStore`, which
     the route sends to.
4. **Instance state.** `InstanceState` beside `Catalog` over the same
   database: records, placements and provisioning go through it; `ctx.db`
   splits into the two. As built:
   - `pynixd_store.instance_state.InstanceState` takes the build
     observations and the estimates over them, `placements` and
     `provisioned` from `LocalStoreDB`. `usable` and `writable` are the
     one test of whether the records answer; the trace asks `writable`.
   - `Server.start` sets `ctx.instance_state` over the local store's
     database, or `None` when that store has none. The scheduler, the
     transfer estimator, the executor and the provisioner ask the context,
     never a store. The estimator and the executor read it on each call:
     the scheduler exists before the database opens.
   - No `Catalog` class exists yet: `LocalStoreDB` is the catalog half,
     and `ctx.db` names it. No step names the class; the parts of step 8
     are where it fits.
5. **The service.** `StoreService` with `Goals` or `Forward`; the fronts
   serve it; Nix's base defaults (derivers, the output map, temp roots) go on
   `Store`, and a cache answers QueryValidDerivers with none instead of a
   refusal (**changes an answer**); the goals own the substitution queue; the pod's `builds_at`
   becomes `Forward`; REAPI becomes a front over it. The instance `Signer`
   replaces `sign_added`, `sign_pulled` and `sign_paths`. As built:
   - `pynixd/signer.py`: `Signer(store, key_files, sign_added_paths,
     daemon)`. `Server.start` sets `ctx.signer` over a local store pynixd
     writes; the executor and the import handlers ask the context. The keys
     are the local store's `secret-key-files`, read on each call. A local
     store that is a daemon alone gets no Signer and signs nothing, as
     before. The Signer reads a path's info `detached()`, as the engine read
     was.
   - With a daemon, op 7 still asks the daemon to sign (op 107) on the add's
     own connection, and the op 107 handler still relays to the daemon, not
     to the instance's keys. Both go with the daemon half in 9c.
   - `SignatureStore.add_signatures` and `NarHashIndex.query_path_from_nar_hash`
     are the abilities' first methods. The HTTP front asks `NarHashIndex`
     and takes a `Store` for GET; a PUT still goes through `write_router`,
     which needs a daemon client or `LocalDBStore`.
   - `pynixd/service.py`: `StoreService(store, builds)`, `Builds`,
     `BuildRequest`, `Goals`, `Forward`. `Goals.request()` is a new
     `GoalEngine` for each op, because the build queue tells requests apart
     by the engine's id. The daemon front sends BuildPaths,
     BuildPathsWithResults and QueryMissing to `service.builds`; EnsurePath
     and the substituting QueryValidPaths stay on the goal engine.
   - `Forward(served, daemon)` takes BuildPathsWithResults alone: a build
     pod's QueryMissing stays on the pod's goals, which hold the
     derivations. Nix's `RemoteStore` would forward it, and central would
     not know them.
   - `pynixd/substitutable.py` answers ops 32, 21 and 30 over the queue. It
     sits beside the queue, not in `goals/`, which imports the store.
     `LocalDBStore` keeps three delegates and `substitution_queue`: the
     route table names the methods, and the shadow compares them, until 9c.
   - A store with no wire answers QueryValidDerivers with none and
     AddTempRoot(s) with success, as Nix's base `Store` does (parity, not a
     marker). The output map stays: Nix's base reads the derivation, and a
     cache cannot. No front shows it until 9a serves a cache.
   - Not moved, with the step that takes each: `trust_policy` and
     `keeps_provenance` (the daemon half, 9c: five `ca-derivations` reads
     and the daemon's provenance answer); the local store in `context.py`,
     `proxy.py` and `instance.py` (typed `Store`, the type checker names 50
     reads of GC, the routes, builders and the host's layout); `cold_tier.py`
     (the planner's layout and database, step 10); REAPI (the engine, the
     layout and the database, 9b; it signs at registration, as the sandbox
     does, step 7).
   - Step 2's three sites slipped: `http_server.py:598` moved here;
     `goals/engine.py:127` waits for 9b, because `Store.query_closure` goes
     through `execute`, which marks the paths and probes the daemon;
     the farm root (`PodBuilder._farm_root`, `builders.py`) waits for step 7.
6. **Builders.** The `Builder` interface. `RemoteBuilder` wraps today's
   daemon stores, `PodBuilder` replaces `BuildPodStore`, the scheduler holds
   builders, and `ScheduledStore`'s placement members move to them.
   `builds_into`; `build(job)` owns the copies and the root hand-off; the
   job carries its session snapshot (step 1) and its service (step 5).
   As built, first part:
   - `pynixd/builders.py`: `Builder(store, builds_into)`. The scheduler
     keeps one for each store id (`builder_for`) and drops it where the
     store leaves (`forget_store`, from `_forget_store` and a failed start).
     The placer, the allocator, the estimator and the provisioner hold
     builders. The executor tells the builder a build is charged to from
     the store it talks to (`Executor[S, T, ...]`, `talks=`), so the checks
     "is this the local builder" compare builders.
   - A builder holds what the scheduler and the executor decide: the drain,
     the disk-full hold and `setup_seconds`. Every other placement member
     is read from the store, with the step that takes it: the build limit
     and the pressure (the store's monitor moves the limit on each sample,
     and `pynixd state` shows the limit of a store no scheduler watches),
     the breaker
     (`record_failure`, called when a connection fails, and
     `record_silence`), the feature matrix and
     `supports_derivation` (`None` means "not probed, accept a build with no
     features"; the local half goes with step 7), and the members set once
     from the spec.
   - **Deviates:** a reverse builder does not keep its identity. A reconnect
     is a removal, then an add (`reverse_server.py`), and the removal drains
     the builder; a builder kept under the id handed that drain to the new
     machine, which took no build. Another store object under a known id is
     another builder. Keeping the identity needs the reverse server to tell
     a reconnect from a removal.
   - The output map names a store id. `PynixdContext.store_for_output_path`
     answers the store under it when the store has a builder: the store
     that builder builds into. `Store.output_source` goes; the six
     annotations are `Store`. NarFromPath streams through the store's
     daemon client, or the local store itself.
   - `Scheduler.answers_active_builds` and `query_active_builds` answer op
     48; the proxy sends it there and names the feature from it.
     `DaemonStore.answers_active_builds` stays: it reads the handshake.

   As built, second part:
   - `builders.RemoteBuild` runs a build on a machine that speaks the daemon
     protocol: the inputs and the build on one build connection, the
     outputs held on a transfer connection, then the pull. It answers a
     `RemoteOutcome`; a pull that failed is data in it, and the executor
     fails the build with it. The executor keeps what the answer means: the
     records, the retries, the log, the signing, the post-build hook, the
     build trace and the completion.
   - **Deviates:** `RemoteBuild.build` takes its target and the builder it
     charges as arguments, and the scheduler makes one for every builder. A
     pod's store and the local builder's daemon run the same sequence. The
     design ties the sequence to one builder object.
   - The order moves in two places. The transfer connection closes when the
     pull ends, before the completion. A retry and the kept build log run
     after the build slot is given back, not while it is held.
   - A build runs under no client's session (`detached()`), as it serves
     every client that joins it. The job carries no service: no remote build
     needs one, and the recursive server takes it with step 7.
   - `PodBuilder` is the builder of a `BuildPodStore`. `pod_for` sizes the
     pod, picks the template, roots the farm and opens the attempt; the
     builder learns the fixed cost of its pods (`setup_seconds`). The
     executor runs the build inside the attempt, so it completes before the
     pod is deleted.
   - **Deviates:** `BuildPodStore` stays, as the store the spec makes.
     Placement reads its build limit, breaker and feature matrix, the server
     arms and sweeps it, and it answers the placement's `QueryValidPaths`.
     It goes when those members move to builders.
   - Test gap: `test_records_where_the_output_is` passes when the pull is
     skipped after a success other than `Built`. Four other tests fail then.
   - The Kubernetes provisioning suite fails the same phases with the same
     errors on this step and on main (6e659fa2), with the phases a failure
     skips run by hand on both: `pod-recursive` (nixidae/nixidae#1860),
     `pod-farm`, `pod-evicted`, `sandbox-probe`, `pod-throughput` and
     `sibling`. The other 13 pass on both. `pod-farm` failed on its own
     reads (nixidae/nixidae#1863); fixed, it passes by hand on this step,
     which covers the farm root that `PodBuilder` took.
7. **The sandbox builder.** `SandboxBuilder` takes `build_here` and the
   rest of its table from `LocalDBStore`, which declares `LocalBuildStore`.
   The recursive server takes the job's service.
   As built:
   - `pynixd/store/sandbox_builder.py`: `SandboxBuilder(target, spec, hook)`
     holds the VMs, the action server, the settings override, the usage
     sample interval and the Nix version. It answers `build_derivation`,
     `local_build_settings`, `build_here`, the probe, the proven feature
     matrix's input, `builds_here` and `external_builder_systems`. Only a
     `DiskDBStore` makes one; `Store.sandbox_builder` is `None` on every
     other store.
   - `PostBuildHook` is its own class, and every `LocalDBStore` has one. A
     bucket store builds nothing here and still runs its hook after a build
     elsewhere. The executor takes it as `post_build_hook=`.
   - A bucket store answered op 36 as if it kept files here, and registered
     outputs it had no NAR for (nixidae/nixidae#1864). With no sandbox and
     no daemon, op 36 now fails with the reason.
   - The executor sends a sandbox build through one dispatch:
     `sandbox(builder)` is the sandbox for that builder, or `None`. The
     order is a pod builder, then the sandbox, then the remote sequence. A
     build the sandbox refuses goes to the store's daemon, else it fails.
     `Scheduler._sandbox_of` gives the local store its own sandbox, and
     another local store its sandbox only when it runs no daemon. A test
     that put the local sandbox before a pod builder is gone: the local
     builder is never a pod builder.
   - **Deviates:** op 36 with no scheduler still falls through to the
     store's daemon when the sandbox answers `None`. That is the daemon half
     of the routes, and goes with step 9c.
   - The recursive server takes the job's service. A queued build carries
     the service the first client asked for (`QueuedBuild.service`), and an
     op 36 with no queue reads it from its session (`Session.service`). A
     build that no front asked for, such as the probe, serves the
     instance's (`service.served`). Each recursive build gets its own
     server, over that service and the engine the sandbox builds into.
     `Forward` is a `Builds`, and a build pod sets `PynixdContext.builds`
     to it: its builds go to central, and QueryMissing stays with its
     goals.
   - **Deviates:** the sandbox holds a `RecursiveNix`, which holds the
     instance's context: the session of each recursive server needs it. The
     builder holds no service.
   - The six sites of this step read `sandbox_builder` and
     `post_build_hook`, which every `Store` has. A pod builder gets the
     local sandbox for its farm root from the scheduler.
   - Test gaps: `SandboxBuilder._vm_for` on darwin runs on no runner here.
     A flake under host load: `test_reverse_proof`, an SSH authentication
     that stalled for 10 s; it passed three runs out of three alone. Two
     load timeouts, `test_nixft_eval_store[14-nix-daemon]` and
     `test_gc_cold_tier[foreign-key]`, passed three out of three alone.
   - A race that this step did not make: pynixd drops the daemon connection
     on its own git-hashing refusal, so
     `test_a_git_address_without_git_hashing_is_refused[daemon]` fails in
     about one run of five (nixidae/nixidae#1865).
   - The Kubernetes provisioning suite fails the same phases with the same
     errors as on step 6 and on main, with the skipped phases run by hand:
     `pod-recursive` (nixidae/nixidae#1860), `pod-evicted`,
     `sandbox-probe`, `pod-throughput` and `sibling`. `pod-farm` and the
     other 13 pass. In `pod-recursive`, the pod builds the recursive
     derivation through its sandbox's server, and central refuses the
     pod's add, as on main.
8. **Parts.** `StoreEngine` becomes the implementation base over `Content`
   and `Lower`: `DiskContent`, `OverlayContent` and `Lower` from today's
   engine subclasses, `BucketContent` from `BucketEngine`. **Changes
   answers**, with the maintainer's decision: the bucket keeps build logs, verifies,
   and republishes the narinfo on `add_signatures`. Functional tests on the
   directory and moto buckets.
   As built:
   - `StoreEngine(content, lower)` in `pynixd_store`: `content.py`
     (`Content`, `DiskContent`), `overlay.py` (`OverlayContent`),
     `bucket_content.py` (`BucketContent`), `lower.py` (`Lower`).
     `BucketEngine`, `LayeredEngine`, `OverlayEngine` and `LowerStoreEngine`
     are gone. The engine keeps its Nix-named methods; callers move in
     step 9.
   - `add_to_store` is one algorithm: the content's path lock, validity
     again under it, then `Content.put`. Only the commit of the rows is
     shielded, so a disk add's registration checks are cancellable now.
   - **Deviates:** no `put_dump`. Each content says `keeps_files`; the
     engine adds a dump with `add.add_dump` when the content keeps files,
     and frames it as a NAR otherwise (`framed_dump.py`).
   - **Deviates:** no `LocalContent` protocol. `optimise` is on `Content`.
     `read_file` is `read_derivation`.
   - **Deviates:** `Lower` is a part with two kinds, an overlay's lower
     store (opened read-only) and a build pod's farm, not a
     `LocalEngineStore`. It wraps the lower store's own engine at the four
     points.
   - `Content` has hooks the table does not name: `hold` (the path lock),
     `signed` (the merge of `add_signatures`), `present`, `check_links`,
     `hash_of` and `lost` (verify), and `collected` (the overlay remounts
     after a collection).
   - The bucket republishes the narinfo on `add_signatures` under the
     path's lock, and writes it **before** the row commits: `nix store
     sign` sends only a signature the path info lacks (`sigs.cc:137`), so a
     row that took a signature the narinfo refused is never sent again. A
     refused narinfo fails the client after `startWork` and changes
     nothing.
   - The bucket keeps a build log as `log/<drv>`, where `nix log` reads a
     cache's log. A second log of one derivation replaces the first, as
     `BinaryCacheStore::addBuildLog` does; a disk store keeps the first, as
     `LocalStore::addBuildLog` does. `BucketDBStore` declares `LogStore`.
   - The bucket verifies (`BucketDBStore` declares `VerifyStore`). It asks
     the bucket for each object once. A bucket that cannot answer stops
     verify and keeps every path: the database is the only catalog. A path
     whose object is lost loses its row, its narinfo, and its object when
     no row shares it. With `--check-contents`, a lost object is an error
     line and verify goes on. It has no link pass and prints nothing for
     it. Verify prints "disappeared, removing" before `lost` checks again
     under the lock, which keeps a path whose object came back.
   - An object whose bytes do not decode is an error line for its path, and
     verify goes on (`BucketObjectDamaged`). An object that ends early reads
     as damaged; so does one cut short by a dropped connection.
   - `--repair` on a bucket path runs `Store::repairPath`: substitute, else
     build the deriver. A path with neither answers Nix's "cannot repair
     path".
   - A client never reaches the bucket's optimise: `BucketDBStore` does not
     declare `OptimiseStore`, so `require` refuses it in Nix's words. On the
     engine, a read-only bucket store refuses optimise, as every read-only
     store does; before, it answered empty statistics.
   - A store with no files refuses a tree of files with "keeps no files on
     this machine", in place of naming the bucket.
   - Flakes under host load: the zygote timeout and
     `test_temp_root_waits_for_collector::test_a_root_waits_while_a_dying_collector_holds_the_lock`,
     each green three times out of three alone. The fake goal of
     `test_keep_going_and_max_jobs::test_the_answer_keeps_the_order_of_the_request`
     lacks the field a slow goal reads (nixidae/nixidae#1812); the
     test and the goal code are the same as on main, and no run alone was
     made. nixidae/nixidae#1865 as in step 7.
   - The Kubernetes provisioning suite fails the same five phases as step
     7 and main after the `Lower` commit, which the build pod's farm uses.
9. **The split**, three landings, smallest first:
   - **9a. The bucket** is served as `EngineStore`, not `LocalDBStore`
     (after 2, 5 and 8). It proves P3 before the builder moves.
     As built:
     - `BucketStore` (`store/bucket_store.py`) is a `@final` `EngineStore`
       that pynixd serves directly. `local_store_for(spec)` builds it for a
       `bucket`, and a `LocalDBStore` otherwise. `BucketDBStore` is gone.
     - `EngineStore` holds the wire answers (`OWNED`, `EXTENDED`, each
       `own_*`) and answers each operation itself in `execute`. Nix's base
       defaults (`wire_adapter`) do not answer in front of it: the engine
       answers QueryValidDerivers, and the host refuses AddTempRoot, which
       the handler answers for a client. `LocalDBStore` holds one and sends
       it the batch ops and each op on the `pynixd` route; it keeps the
       daemon and shadow routes.
     - `engine_store_of(store)` and `route_of(store, op)` replace 17 of the
       18 `isinstance(..., LocalDBStore)` sites. The NAR handler's
       `_streams_for` asks for a `LocalDBStore` or an `EngineStore`.
     - **Deviates from step 2:** a served engine store's plain reads go
       through `execute`, as on every served store: they mark the paths
       they name, which the collector reads, and probe the host. Its wire
       answers read the engine. A caller that reads the engine itself marks
       nothing. `query_all_valid_paths` stays over the engine: its request
       names no path, so it skips only the probe and the database gate of
       `execute`.
     - **Deviates:** `BucketStore` keeps `BuildingStore`. The goals send
       EnsurePath and QueryMissing through `DaemonSubstitution(local,
       local)`, which asks no ability; the host refuses them. It goes in 9c.
     - **Deviates:** `LocalDBStore(spec)` still gives a `DiskDBStore`, and
       refuses a bucket spec with the factory's name: 60 tests build one
       that way. It goes with `LocalDBStore` in 9c.
     - `EngineStore` answers for its host and its spec where `Store` has a
       default that answers with no error: the daemon client, no local
       builder for a store with no files here, the features and feature
       matrix, version, health, provenance, header, nix.conf, the gc fields,
       op 38's route and `read_nar`. A unit test holds each but provenance,
       which an unstarted store cannot tell from the default; the ssh-ng and
       HTTP test holds `read_nar`.
     - Flake under host load:
       `test_pool_lanes::test_state_shows_each_pool_and_who_waits` ran out
       of its 1 s limit on a mock store; alone it passed 3 of 3 times.
   - **9b. The disk store with no daemon** is `LocalEngineStore` (after 7
     and 8).
     As built:
     - `LocalEngineStore` (`store/local_engine_store.py`) is a `@final`
       `EngineStore` with the disk store's abilities. Its `SandboxBuilder`
       builds into the store itself, and its post-build hook runs for it.
       `local_store_for` (`store/served.py`) builds it for a disk spec with
       no daemon. `LocalDBStore` refuses such a spec, as it refuses a
       bucket: only a store with a daemon has routes.
     - `ServedLocalStore` names the three classes the factory builds, and
       the local store's annotations use it.
     - `local_store_for` builds `DiskDBStore` itself, and `LocalDBStore(spec)`
       fails with the factory's name. `__new__` is gone: the tests build
       through the factory. The refusal found a site a search for the call
       missed, the differential fleet's default argument.
     - An engine store is its own `engine_store`; on `BucketStore` the
       attribute was `None`, and only `engine_store_of` gave the store.
     - The two sites of this step's row ask `engine_store_of` since 9a,
       which answers for every local store, and the five annotations name
       `EngineStore`. The goals' `closure` (`goals/engine.py`) reads the
       engine, not the store: a plain `query_closure` through `execute`
       marks its paths and probes the host.
     - `LocalDBStore` always has a daemon now. Its host is a `LocalStore`,
       and its proven feature matrix and provenance ask the engine store.
       It keeps 46 members, most of them delegates, until 9c.
     - `WireBuilds` stays on both engine stores until 9c, as `DaemonSubstitution`
       asks no ability. A store with no daemon reaches it when a client
       names a substituter that no backend covers, or names one and the
       instance has no substitution queue (`daemon_substitutes`); the
       host's `NoDaemonError` is not one of the errors the goals catch
       there. The nixft `pynixd` arm takes `file://` and HTTP caches, which
       pynixd answers itself.
     - A unit test pins what the store answers for its host, its spec and
       its sandbox, on the class before and after. With the sandbox
       removed, 20 tests fail. The Kubernetes provisioning suite fails the
       same five phases with the same errors as 9a; its build pods with a
       farm run with no daemon, so it serves a `LocalEngineStore` with a
       `Lower`.
     - The guest suite with `PYNIXD_NO_DAEMON=1` gives every test store no
       daemon, so each is a `LocalEngineStore`. Against the commit before
       9b, it found two tests that built or read the old class, now fixed.
       It then fails what it failed before 9b, and the drip test of
       `test_upstream_faults.py`, which passed 3 of 3 times alone.
     - The switch test (`internal.tests.switch`) passes all 13 phases, the
       three that move a running machine to pynixd with no daemon among
       them.
     - Flakes under host load: nixidae/nixidae#1865 as in step 7, and two
       dynamic-derivation tests that saw the feature disabled once
       (nixidae/nixidae#1887); each passed 3 of 3 times alone.
   - **9c. The daemon store with routes** is `RoutedStore(LocalEngineStore,
     DaemonStore)` and `ManagedDaemon`; the host daemon becomes a
     `RemoteBuilder` and `DaemonSubstitution` (after 3, 6 and 9b).
     `LocalDBStore` is gone.
     As built:
     - `RoutedStore` (`store/routed_store.py`) is a `@final` store with the
       disk store's abilities. `local_store_for` builds it for a disk spec
       with a daemon. `LocalDBStore` and `DiskDBStore` are gone; their body
       is its body.
     - **Deviates:** `RoutedStore` holds an `EngineStore` and the daemon
       client, and is no subclass of `LocalEngineStore` or `DaemonStore`.
       The maintainer chose composition in 9a. Its daemon half is eight one-line
       forwards to the daemon client.
     - `ManagedDaemon` (`store/managed_daemon.py`) runs the private `nix
       daemon`: the spawn, the socket probe, the output forwarder, the stop
       and the kill at exit. `LocalStore` holds one for a managed store and
       talks to the socket. The machine's own daemon gets none.
     - `DaemonSubstitution.of(served)` is the daemon client of the served
       store, or `None` when it runs no daemon. It talks to the daemon
       itself, not through the routes. No local store declares
       `BuildingStore` now; `DaemonStore` keeps it.
     - **Changes an answer:** with no daemon, a substituter that only a
       daemon reaches is left out, with one warning, as Nix drops a
       substituter it cannot open (`store-registration.cc:88`). Before, a
       client that named an unreadable `file://` cache got "store local
       runs no Nix daemon, and pynixd has no answer of its own to
       QuerySubstitutablePathInfosRequest" on `nix build`, `--dry-run` and
       `--repair`. The daemon route is the reference in
       `test_no_daemon_substitution.py`.
     - The host daemon is a builder since step 6: the scheduler holds
       `Builder(local.local_builder, builds_into=local)`, and the sandbox
       comes first through `_sandbox_of`. No `RemoteBuilder` class exists;
       `RemoteBuild` runs its sequence.
     - `write_router` moved to `store/engine_store.py`, beside
       `engine_store_of`, which it asks.
     - Stay, with the step that takes each:
       - The NAR handler and `NarReader` ask `engine_store_of` and
         `route_of` since 9a. Their annotations name `RoutedStore`,
         because `Store` has no `transfer_conn`. They go with the routes
         (11).
       - `repairs_here` (`goals/engine.py`) and `pynixd_substitutes`
         (`goals/substitute_paths.py`) ask `route_of` for op 36 and op 10.
         A route decides there which builder repairs and who substitutes;
         a change is a change of answers. They go with the routes (11).
       - Op 36 with no scheduler still falls through to the daemon when
         the sandbox answers `None` (step 7), and op 7 asks the daemon to
         sign, with op 107 relayed to it (step 5). The daemon half (11).
       - `trust_policy` and `keeps_provenance` forward to the daemon client
         and the engine store. The instance takes `trust_policy` with the
         daemon half (11).
       - The three substitutable delegates are on `EngineStore` since 9a;
         `RoutedStore` has none.
     - Negative controls: every operation sent to the daemon in
       `RoutedStore.execute` fails four tests of `test_op_routes.py`; the
       shadow call removed fails two.
     - The switch test passes all 13 phases. The Kubernetes provisioning
       test fails the five phases it failed at 9b: `pod-recursive`
       (nixidae/nixidae#1860), `pod-evicted`, `sandbox-probe`,
       `pod-throughput` and `sibling`. The no-daemon lane
       (`PYNIXD_NO_DAEMON=1`) fails 64 tests, all of them in its baseline of
       66 at 9a. The other two pass since 9b's no-daemon run; their
       cause is not proven.
     - Flakes under host load (load average 229): the killer test of
       `test_build_child.py` and the `local-http` case of
       `test_nixft_binary_cache.py`; each passed 3 of 3 times alone.
10. **GC services.** `PolicyGcStore`, PolicyGC and AutoGC out of `gc.py` and
    the write router (after 2 and 4).
    As built:
    - AutoGC (`auto_gc.py`) is `AutoGcService`: one `AutoGC` per client
      session, as each Nix worker keeps its own. `EngineStore` builds it
      over its engine and the disk of its store directory, and a bucket
      store has none. Every `Store` carries `auto_gc`, so the goals ask the
      served store and not `engine_store_of`.
    - The service holds no route. The engine store's wiring gives it two
      gates: pynixd collects (op 20) and pynixd builds (op 36). The write
      router keeps one `before_import` hook at Nix's point
      (`local-store.cc:1151`, `:1533`).
    - `PolicyGcStore.garbage_planner` answers what PolicyGC reads: the
      roots, the database and the disk. The collector's planner, its disk
      reads and the cold tier ask it through `require`.
    - **Deviates:** the design gives `gc.py`'s disk reads to AutoGC. They
      are PolicyGC's own: the watermark and the target of a pass. They go
      to `PolicyGcStore.garbage_planner`.
    - The collector ran only over a served store already. A store with no
      database starts no GC loop, and op 101 requires `PolicyGcStore`.
    - Stays with the routes (11): `gc.py:833` asks `engine_store_of` and
      `engine_collects`, and `_delete_on_engine` names `EngineStore`. Both
      branches already send op 20 where its route says. The branch picks a
      delete strategy: one `DELETE_DEAD` on the engine, or groups of 100
      with bisection on a daemon connection. The daemon strategy goes with
      the daemon.
    - A new test reaches AutoGC through an import: op 7 (`nix store
      add-path`) and op 44 (`nix copy`), on the local, daemon and pynixd
      arms. `gc-auto.sh` reaches it only through a build.
    - Negative control: the two import hooks and the build spawn unwired
      fail the import test on the pynixd and daemon arms, and the build
      test on the pynixd arm. On the daemon arm, pynixd's engine takes the
      import, and with it the collection.
    - The full standard suite fails the golden baseline's tests and no
      other (`out-10b`). The AutoGC run (`out-10a`) also failed a 90 s timing test of
      `test_reverse_store.py`, which waited 82 s for a nix-daemon
      connection on the daemon route under load; it passed alone
      (`out-10a-re`). A test stub without the new `auto_gc` default failed, and has it now. The
      no-daemon lane fails 64 tests, all of them in its baseline.
      The switch test passes all 13 phases. The Kubernetes test runs once
      over the whole stack, before it lands.
11. **Daemonless** (`daemonless.md`): when every route is `pynixd`, the
    served store is the engine store, and `RoutedStore`, `ManagedDaemon`,
    the host-daemon builder and `DaemonSubstitution` go.
    As built:
    - A local store spec names one of two cells, and `managed` alone picks
      it. An owned store (`managed` true, or unset off the machine's store)
      is an engine store: `LocalEngineStore`, or `BucketStore` for a
      bucket. Its host is a `NoDaemonStore`, which refuses each daemon
      operation. A relay (`managed` false) is a `LocalStore`: a client of
      the machine's Nix daemon, with no database of its own. The spec
      refuses every other cell, and a spec that still names `daemon`,
      `use_db`, `pynixd_writes` or `op_routes` (`REMOVED_STORE_KEYS`), with
      the change to make.
    - **Changes an answer:** a store pynixd manages runs no Nix daemon. Its
      writes stay where they were for every deployment: the croshome hosts
      and nixkube were daemonless already, and a spec that wrote through a
      daemon is now a relay, which still sends each write to that daemon.
      nixkube refuses its old daemon shapes at evaluation (2026-12-09).
    - The routes, `OpRoute`, `StoreMode`, the shadow, `RoutedStore`,
      `DaemonSubstitution` and the host-daemon builder are gone. The store's
      class says who answers. The route sites ask `isinstance(store,
      EngineStore)`; `NarReader` takes `dump_from`.
    - `ManagedDaemon` moved to the tests (`tests/_conftest`). A test that
      compares pynixd with Nix starts its own plain `nix daemon` and talks
      to it directly or through a relay. The old reference arm was pynixd on
      its daemon route, so it compared pynixd with pynixd. The plain daemon
      found five differences (nixidae/nixidae#1892), all fixed or marked.
    - Writes have two classes. `EngineWrites` writes on the engine and
      refuses as Nix refuses; `RelayWrites` sends each write to the daemon
      unchecked, and roots what it adds for the session. `write_router(store)`
      gives the handlers one of them. No write falls through from the
      engine to a daemon.
    - A relay keeps the instance's records (`InstanceState`) in pynixd's
      own file, `InstanceDB` (`instance_db`, default
      `/var/lib/pynixd/instance.sqlite`), as "Data owners" says. The
      Kubernetes test found the gap: a NixOS host in `replace` mode is a
      relay, and with provisioning pools it refused to start, for want of
      the store database that held the records before this step.
    - PolicyGC deletes on the engine alone, through
      `PolicyGcStore.delete_dead`; the daemon delete with bisection is gone.
    - A client's `--builders` root (`ssh-ng://localhost?remote-store=...`)
      is an engine store in process. A build into it keeps its log here,
      warns for `--keep-failed` and runs the local post-build hook, as a
      remote build does. It has no substitution queue, so it has nothing
      substitutable.
    - **Deviates:** wirelog exempts `cpu_user` and `cpu_system` of a build
      result: pynixd reports them, and the plain daemon of the parity test
      sends none.
    - Bugs found and fixed on the way: a daemon's features from `nix.conf`
      lacked `ca-derivations` and `recursive-nix` (Nix adds them per
      experimental feature, `store-api.cc:397`), and placement read the
      inputs of a builder by store id, not from the store it builds into.
    - The full standard suite fails the golden baseline's tests and no
      other; the client suite's collection error is nixidae/nixidae#1896,
      also on `main`. The Nix functional suite passes 179, skips 31 and
      fails 2 in both arms, after seven tests that timed out under load
      passed alone. The no-daemon lane has no knob to set now. The switch
      and Kubernetes tests run once, before landing.

Order: 1 to 4 in any order; 5 after 2; 6 after 1 and 5; 7 after 6; 8 after
2; 9a after 2, 5 and 8; 9b after 7 and 8; 9c after 3, 6 and 9b; 10 after 2
and 4.

What each step removes. The columns sum to the 22 sites, the 27
annotations and the 108 methods of `LocalDBStore`. The rows of steps 2 and 5
are as built; what they did not remove moved to the step that takes it.
9a took its 39 methods from the rows of 9b, 9c and 10, and `_session_reader`,
which step 1's row names, was still on `LocalDBStore` until 9a. The row of 9b
is as built: 9a took its two sites and five annotations. The row of 9c
is as built. The row of 10 is as built: its other site and annotation stay
with the routes (11). The columns no longer sum, and the sum row is the
proposal's.

| step | sites | annotations | `LocalDBStore` methods |
| --- | --- | --- | --- |
| 1 | — | — | 1 (`_session_reader`) |
| 2 | — | — | — |
| 5 | 2: `handlers/_import.py:87`, `http_server.py:598` | 1: `http_server.py` | 4: `sign_pulled`, `sign_added`, `sign_paths`, `_substitutable_path_infos` |
| 6 | — | 6: output mapping | 2: active builds |
| 7 | 6: `recursive.py:287`, `instance.py:1098`, `pod_build.py:73`, `scheduler.py:184`, `:212`, `PodBuilder._farm_root` (`builders.py`) | 2: `scheduler.py` | 29: the sandbox builder's table |
| 9a | — (17 sites ask `engine_store_of` and `route_of` until their own step) | — (the local store unions name `BucketStore`) | 39, to `EngineStore`: the wire answers (26 `own_*`, `own_answer`, the 4 batch ops), the lifetime (4), `_session_reader`, `_free_space`, `_auto_collect` |
| 9b | — (both ask `engine_store_of` since 9a) | — (they name `EngineStore` since 9a) | 1: `__new__`; 46 stay, most of them delegates, until 9c |
| 9c | 1: `write_router`, to `engine_store.py`; the other 9 ask `engine_store_of` and `route_of` since 9a, and stay with the routes (11) | — (they name `RoutedStore` and `ServedLocalStore`) | the class: its 46 members are `RoutedStore`'s, which the design gives the routes (23) and the daemon half (8); the substitutable delegates left in 9a |
| 10 | 1: `goals/engine.py:305`; `gc.py:834` stays with the routes (11) | 4: `gc.py` (3), `cold_tier.py`; `_delete_on_engine`'s `EngineStore` stays (11) | 2: `_free_space`, `_auto_collect`, to `AutoGcService` |
| sum | 22 | 27 | 108 |

## Review log

- **Round 1** (self, scenarios): `LocalBuildStore` for the sandbox; builders
  name `builds_into`; `NarHashIndex`; signing has two halves; abilities
  inherit `Store`; overlay is more than content; the cost of a session
  context; parity.
- **Round 2** (outside): abilities split into "any content" and "local";
  combinator abilities stated; `isinstance` beside `require`, which Nix runs
  after `startWork`; the goal layer named; route checks go to builders and
  substituters; P7; session fields by kind; shared builds.
- **Round 3** (tables from code): `Content` from the engine subclasses'
  overrides; ops; base `Store` and `LocalHost` members; the annotations.
- **Round 4** (outside): P6 failed in base `Store`; the catalog had tables
  and no interface; `Builder` had no methods; P5 was argued, not measured;
  the op and content tables missed rows; configuration, the managed daemon
  and the signer were not placed; flows wanted.
- **Round 5** (code and traces): the class-ability matrix; `WritableStore`
  and `IndexedStore`; `PolicyGcStore` over the tables the GC planner joins;
  `Builder` from `execution.py`; P5 measured, the shared spawns typed; ops
  from `STANDARD_OPERATIONS`; every engine override in `Content`; signing
  to the instance; seven flows, which found the daemon cache, the service on
  each job and the session's temp-roots handle.
- **Round 6** (outside): the "eight classes" count was wrong; "forward when
  `BuildingStore`" changed behaviour; P6 needed a scope for wire stores; the
  builder's root lifetime; the read-only, overlay and `IndexedStore` rows
  were unchecked; a stub wanted; `LocalDBStore`'s members unmapped; counts
  corrected.
- **Round 7** (code and stub): three static engine classes and two cache
  classes, `@final`; a zuban stub (`--strict`) shows `require` with an
  abstract ability, `isinstance` narrowing and the `Store` diamond pass, and
  a `@final` class that misses an ability method fails ("has abstract
  attributes"); P6 scoped to pynixd's own stores; Nix's base defaults for
  derivers, the output map and temp roots move to `Store`; the read-only
  engine verifies, collects and marks nowhere (`engine.py:460`-`:624`);
  `Lower` is a part over a read-only engine store, not a layered catalog
  (`_sync_from_lower`, `load_lower`, `OverlayEngine.delete_store_path`);
  BuildPaths runs the goals on every local store today (`proxy.py:612`), so
  `builds` is configuration, `Goals` or `Forward`; `RoutedStore` hears the
  engine's `on_change`; `LocalDBStore`'s 108 methods mapped; 27
  annotations, not 41.
- **Round 8** (outside, then code): the builder does not copy on one
  connection: it roots the outputs again on a transfer connection before the
  build connection ends (`execution.py:1135`), and owns that hand-off; zuban
  names one missing ability method of several, so a test checks
  `__abstractmethods__`; the daemon's EnsurePath is `DaemonSubstitution`, the
  twin of the host-daemon builder (`goals/ensure.py:1838`); `suppress_last`
  and `keep_logs` belong to the wire, and the context sink keeps the stderr
  rules (nixidae/nixidae#507); `RestrictedService` gets Nix's row
  (`restricted-store.cc:41`); the steps reordered (the service before the
  builders), step 2 adds the `@final` subclasses, step 9 is three landings
  with the bucket first, each answer change marked, and a table of what each
  step removes that sums to 22, 27 and 108.
