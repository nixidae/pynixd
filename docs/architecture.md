# pynixd architecture

pynixd serves the Nix daemon protocol, from version 1.35. A store it manages has no Nix daemon, and pynixd answers
every operation from its own store engine (nixidae/nixidae#1155). Any other store is a relay: its Nix daemon reads
and writes the store and does the local builds. The setting `managed` names one of the two. A store at `/` with no
value is refused (`UndecidedStoreError`, `pynixd/config.py`), and the NixOS module's `replace` sets `true`
(nixidae/nixidae#2315). pynixd's own goals run each `BuildPaths` and `BuildPathsWithResults` on
both. It also places builds on other stores: SSH builders, reverse builders, and the stores a client names in
`builders`.

`tests/unit/test_architecture_doc.py` holds this file to the code: each file path and each class or constant
name in back quotes must exist. The [glossary](glossary.md) defines the terms. The designs behind each part are in
`docs/design/`.

## Packages

| package | holds | imports |
| --- | --- | --- |
| `nix-daemon-protocol` | the wire types: requests, responses, store paths, path infos, derivations | nothing of the others |
| `pynixd-native` | the work per file in Rust: hash, reference scan, permissions, sync. Without it, `pynixd-store` does this in Python | nothing |
| `pynixd-store` | the engine: Nix's `LocalStore` in Python, and the local builder | `nix-daemon-protocol`, `pynixd-native` |
| `pynixd` | the server: transports, sessions, handlers, stores, the router, goals, the queue, the scheduler | `nix-daemon-protocol`, `pynixd-store` |

A program that needs only the wire protocol depends on `nix-daemon-protocol` alone. The operations that only pynixd
has, such as `PynixdState`, are in `pynixd/daemon_extensions/`, not in that package.

pynixd imports no other project of nixidae at run time. Its tests use [huggorm](https://nixidae.org/huggorm/), which
runs Nix's own client code: it is the oracle of `tests/differential/` and the client of `tests/client/`.

## One client operation

1. **A transport** accepts the connection: `pynixd/unix_server.py`, `pynixd/ssh_server.py`, or a reverse builder
   through `pynixd/reverse_server.py`. `pynixd/http_server.py` serves a binary cache and the metrics, not the
   protocol. `Server` (`pynixd/instance.py`) owns them and the task group they run in.
2. **The session** is a `DaemonProxy` (`pynixd/proxy.py`): the handshake, the client's role (`pynixd/trust.py`),
   then `DaemonProxy.dispatch` for each operation.
3. **The answer** comes from one of two registries.
   - `HANDLER_REGISTRY` (`pynixd/handlers/`): an operation that needs the session, such as roots, writes,
     builds and the admin operations. Each handler applies Nix's trust rules at Nix's point.
   - `WIRE_REGISTRY` (`nix-daemon-protocol/src/nix_daemon_protocol/wire_ops.py`, with pynixd's request types in
     `pynixd/serde/`): every other operation. `DaemonProxy.execute` gives a build to the goals, and most other
     requests to `Store.execute` of the session's local store.
4. **The local store** answers or delegates (below). `EngineStore.OWNED` and
   `EngineStore.EXTENDED` name a method for each operation that the engine answers. A `DaemonStore` sends the
   operation over the wire with `Store.call`.

An operation that the engine of a managed store does not answer fails with `NoDaemonError`
(`pynixd/exceptions.py`), which names the operation. While the store database is not open, each operation
fails with `StoreClosed`.

## Stores

`Store` (`pynixd/store/base.py`) is the interface every store implements.

- `EngineStore` (`pynixd/store/engine_store.py`) is pynixd's own store. It holds three parts:
  - `StoreEngine` (`pynixd-store/src/pynixd_store/engine.py`): the database, the files, the locks and Nix's
    algorithms. It imports nothing of `pynixd`.
  - The host, `NoDaemonStore` (`pynixd/store/no_daemon.py`): the store's facts, read from Nix and nix.conf. It
    starts nothing and refuses what only a daemon answers.
  - `EngineWrites` (`pynixd/write_router.py`): the engine's writes, each refused first as Nix refuses it. A relay's
    writes are `RelayWrites`, which sends each to the daemon. `write_router(store)` gives the handlers one or the
    other.
  `local_store_for` (`pynixd/store/served.py`) builds the store pynixd serves: a `BucketStore` for a bucket, else a
  `LocalEngineStore`. A store that pynixd does not manage is a relay: a `LocalStore` (`pynixd/store/local_daemon.py`),
  the client of the daemon that answers it.
- `DaemonStore` (`pynixd/store/daemon.py`) is a store over the wire protocol: `LocalStore`, `ExternalUnixStore`,
  the SSH stores `SSHSubprocessStore` and `SSHSocketStore`, and `ReverseStore`. `ConnectionPool`
  (`pynixd/store/pool.py`) holds their connections.
- `BinaryCacheStore` (`pynixd/store/binary_cache.py`) is a binary cache: `HTTPBinaryCacheStore`,
  `LocalBinaryCacheStore` and `S3BinaryCacheStore`.
- `LocalStoreSubstituter` (`pynixd/store/local_store_substituter.py`) is another local store, read as a
  substituter.
- `NixkubeStoreRequest` (`pynixd/store/nixkube_store_request.py`) is nixkube's store-request socket, as a
  substituter. nixkube puts the files in place, so a substitution only registers them (`InPlaceStore`).

## Builds

A `BuildPaths` or `BuildPathsWithResults` from a client goes through these stages:

1. **Goals** (`pynixd/goals/`, described in `pynixd/goals/README.md`). `pynixd/goals/requests.py` makes the root goals of a
   request. `GoalEngine` (`pynixd/goals/engine.py`) holds the goals of one request.
   `pynixd/goals/ensure.py` makes each derived path valid: it substitutes (`pynixd/goals/substitute.py`, over
   `SubstitutionQueue` in `pynixd/substitution_queue.py`) or builds (`pynixd/goals/build_derivation.py`).
2. **The queue.** `BuildQueue` (`pynixd/build_queue.py`) holds each `QueuedBuild` once, whatever number of
   clients wait for it.
3. **Placement.** `Scheduler` (`pynixd/scheduler.py`) chooses a store for each queued build. It reads
   `pynixd/placement.py` (the slots, and what a delegation costs) and `pynixd/allocator.py` (the ranking).
   `pynixd/placement_trace.py` sends each decision to the trace collector.
4. **Execution.** `pynixd/execution.py` gives the build its inputs on the chosen store, sends `BuildDerivation`,
   and brings the outputs back.
5. **The build itself.** On a managed store, its `SandboxBuilder` builds with
   `pynixd-store/src/pynixd_store/builder/local.py`, and refuses a build that this cannot do. On a relay, the
   nix-daemon builds. The local builder runs
   the sandbox helper `pynixd-store/src/pynixd_store/builder/child.py`, or an external builder through it. A
   `BuildSite` (`pynixd-store/src/pynixd_store/builder/site.py`) runs the helper: `HostSite` on the host's
   kernel, `VmSite` in a libkrun microVM (`pynixd-store/src/pynixd_store/builder/vm.py`). `choose_site` picks
   one for each build.

A sandboxed builder that asks for recursive Nix reaches a `RestrictedProxy` (`pynixd/recursive.py`).

## Maintenance

- Garbage collection: `CollectGarbage` (op 20) runs `pynixd-store/src/pynixd_store/collector.py` on the engine, or
  goes to the daemon. `PynixdCollectGarbage` (op 101) is pynixd's own collector, `pynixd/gc.py`.
  `pynixd-store/src/pynixd_store/autogc.py` collects when free space falls under `min-free`.
- `VerifyStore` (op 35) and `OptimiseStore` (op 34) are engine methods: `pynixd-store/src/pynixd_store/verify.py`
  and `pynixd-store/src/pynixd_store/optimise.py`.
- `pynixd state` (`pynixd/state.py`) reports what the instance holds.

## Experiments

An experiment is a field of `LocalSocketStoreSpec` whose annotation carries an `Experiment`
(`pynixd/experiments.py`): what its default does, its issue, and its tests. `pynixd state` lists each store's
experiments that are off their default, in the section `experiments`. `tests/unit/test_experiments.py` holds
this table to the declarations.

| switch | turns on |
| --- | --- |
| `lower_store` | an immutable store under this one, whose files stay where they are; no daemon |
| `bucket` | each path's NAR and narinfo in a binary cache, and no file here; no daemon, no local build |
| `seed` | another Nix store whose paths this one takes in when a read names one |
| `deferred_optimise` | with `auto-optimise-store`, each built output linked after its build answers, while no build runs on the store; a provisioning pool gives it to its builders, and `pynixd state --federated` shows each pass |
| `sync` | `background`: with `fsync-metadata`, a new path registers at once and `syncfs` runs each minute; a start after a power loss checks the paths that it did not cover (nixidae/nixidae#1080); opt-in |
| `read_only` | a read-only store; `immutable` when its storage cannot change |
| `build_vm` | sandboxed builds in a libkrun microVM |
| `darwin_build_vm` | sandboxed darwin builds in a macOS guest |
| `sibling_sandbox` | sandboxed builds in a Kubernetes pod's sandbox container |
| `runner_sandbox` | each build in a Kubernetes pod's runner container, which nixkube's NRI plugin makes the sandbox |
| `derivation_plugins` | plugins that change the sandbox of a derivation that requires their feature: `containerfile` (`design/containerfile`), `impure-cache` (`design/impure-cache`), `extra` (directories and variables, `design/build-terms`); a provisioning pool gives them to its builders |
| `postgres` | the store database on a PostgreSQL server; no daemon |
| `roots_host_root` | GC root targets outside the store read under the host's `/`, for a host store served from a pod |

Nix's `external-builders` is a Nix setting that pynixd's builder follows, not an experiment of pynixd.
