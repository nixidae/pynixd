# The store interface: Nix's methods on every store

Status: built, proposed 2026-12-04. nixidae/nixidae#1844 is still open. `store-architecture.md`
then replaced `LocalDBStore`: an engine store and a relay stand where this
page names it, and `EngineWrites` and `RelayWrites` where it names
`WriteRouter`. "Today", the line numbers and the counts are of the proposal's
date.
It is the middle layer that `store-engine.md` names `StoreInterface`. The
bucket-backed store (nixidae/nixidae#1845) and a FUSE view (nixidae/nixidae#1846)
are the two consumers it is sized for.

## The problem

- pynixd's own code asks a store through `store.execute(<WireRequest>)`:
  QueryValidPaths 7 times, QueryPathInfo 6, IsValidPath 5, and 15 other ops.
  A new store must therefore decode wire requests, even when no client
  speaks the wire to it.
- 31 sites ask `isinstance(store, LocalDBStore)`. A new store that is not
  that class loses each of those features without an error.
- Transfers take `DaemonStore | LocalDBStore` only. No store has a write
  method; writes go through `write_router(store)`, which refuses any other
  class.

## The shape

Nix's `Store` is a set of virtual methods with plain types. `daemon.cc` maps
the wire to them, and `RemoteStore` maps them back to the wire. pynixd takes
the same shape.

1. **Plain methods on `Store`, with Nix's names.** Arguments and results are
   the types of `nix-daemon-protocol` and `pynixd-store`: `StorePath`,
   `ValidPathInfo`, `Source`, a set of paths. No request or response model.
   A path that is not there is `None` or `False`. A failure raises.
2. **Two directions, one per class.**
   - A *wire store* (`DaemonStore`, `LocalDBStore`) keeps `execute`. The base
     class implements each plain method over `self.execute`, so a wire store
     gets them with no code of its own.
   - A *native store* (`BinaryCacheStore`, `LocalStoreSubstituter`, the
     bucket store) overrides the plain methods. Its `execute` is the one wire
     adapter,
     `pynixd/store/wire_adapter.py`. The adapter maps a request to a plain
     method that the class overrides, and raises `OpNotImplementedError`
     ("`<class>` does not support `<request>`") for every other op. It
     checks the override: `Store`'s own method asks `execute` and would loop.
     The `op_*` executors are not abstract, so a native store has none.
3. **Internal callers call the plain methods.** `execute` stays for the
   handlers, which forward a client's op as it is.
4. **Capabilities are accessors.** Each one returns an object or `None`, as
   `db`, `daemon_client`, `output_source` and `local_tree` do today. A
   Protocol types the object. A Protocol does not test a store:
   `isinstance` with a runtime Protocol only sees that methods exist, and
   `Store` has them all.

## The names

`Store` already holds five of Nix's names. They are wire executors:
`query_path_info(request, client, suppress_last)`, and the same for
`is_valid_path`, `query_path_from_hash_part`, `query_valid_paths` and
`nar_from_path`. `DaemonStore.execute` finds them by name through
`Store._executors`, and `LocalDBStore.OWNED` and `EXTENDED` name methods as
strings too. A plain `query_path_info(path)` under the same name would get a
request. So the first step renames every wire executor to `op_<name>`, the
two tables included, before any plain method exists.

## The first methods

The set is what internal callers and the bucket store need. Others follow
when a caller needs them.

| method | Nix | replaces |
| --- | --- | --- |
| `is_valid_path(path) -> bool` | `isValidPath` | op 1 |
| `query_path_info(path) -> ValidPathInfo \| None` | `queryPathInfo` | op 26 |
| `query_path_from_hash_part(hash_part) -> StorePath \| None` | `queryPathFromHashPart` | op 29 |
| `query_valid_paths(paths, *, substitute=False, logs=None) -> set[StorePath]` | `queryValidPaths` | op 31 |
| `query_all_valid_paths() -> set[StorePath]` | `queryAllValidPaths` | op 23 |
| `query_closure(paths) -> set[StorePath]` | `computeFSClosure` | op 104 |
| `query_closure_with_info(paths) -> list[ValidPathInfo]` | none, pynixd's | op 105 |
| `read_nar(path, nar_size)` | `narFromPath` | exists (`store-model.md`) |
| `find_realisation(key, drv_path, *, by_path)` | `queryRealisation` | exists |
| `register_drv_output(realisation)` | `registerDrvOutput` | op 42 |
| `add_temp_root(path)` | `addTempRoot` | op 11 |
| `add_to_store(info, source)` | `addToStore(info, source)` | op 39 |
| `add_multiple_to_store(paths)` | `addMultipleToStore` | op 44 |
| `ensure_path(path, *, logs=None)` | `ensurePath` | op 10 |
| `query_missing(targets, *, logs=None)` | `queryMissing` | op 40 |

`add_to_store` and `add_multiple_to_store` take the shapes that
`DaemonWrites` and `WriteRouter` already have. For `LocalDBStore` they are
the router's methods, so the route stays the router's choice.

The pynixd-private ops (`PynixdHostHealth`, `PynixdRootsReport`,
`PynixdState`, `PynixdGhaCacheWait`) are administration of one daemon, not
store operations. They stay on `execute`.

## What `execute` does besides the call

Each behaviour gets one home. A behaviour with no home would vanish silently
from internal callers.

| behaviour | home |
| --- | --- |
| probe, `skip_probe` | inside `DaemonStore.execute`, unchanged; a plain method runs it as today's internal calls do |
| `mark`, the access marks | a context variable: `with unmarked():` around the collector's queries; `LocalDBStore.execute` reads it. Not a parameter, because only one class marks |
| routes, the fall-through metric | inside `LocalDBStore.execute` and its router, unchanged |
| a client's log stream | `logs=` on the methods that substitute or build (`query_valid_paths`, `ensure_path`, `query_missing`); the 10.4 GB rule holds because nothing buffers |
| `suppress_last`, the injected `StderrNext` | the handlers; an internal call has no client |
| an error | the default method raises the daemon's `LogError`. Today `call` defaults to `raise_on_error=False`, so the step that moves a caller checks what that caller did with an error |

## Capabilities

The 31 `isinstance` sites ask four kinds of questions. One kind is not a
capability: the store answers it inside a method.

| question | sites | becomes |
| --- | --- | --- |
| which route answers | `nar_reader.py:44,163`, `handlers/nar_from_path.py:71,74`, `transfer.py:291`, `goals/substitute_paths.py:52`, `gc.py:841`, `local_db.py:1901` | a plain method; `LocalDBStore`'s override picks the route |
| has pynixd's database | `scheduler.py:361,395,425`, `placement.py:277,369`, `http_server.py:604`, `instance.py:1126`, `cold_tier.py:128`, `s3_binary_cache.py:321` | `store.db is not None` (`db` exists) |
| has files or builds here | `nar_reader.py:143`, `execution.py:889`, `pod_build.py:73`, `scheduler.py:182,210`, `recursive.py:287`, `instance.py:1098,1267`, `goals/engine.py:127,305,363`, `handlers/_import.py:87` | `local_tree(path)` (exists) for files; a new `local_builder` for builds |
| streams a NAR | `gha_cache.py:371`, `s3_binary_cache.py:317` | `Store.read_nar` |

The step for each site reads its context again. A site can move to another
row when its code says so.

Step 5 found a fifth question: **is this pynixd's own store**, with its
engine, its write router and its op routes? The sites use those members
directly: `engine`, `router`, `routes`, `recursive_server`, `action_server`,
`sign_added`, `add_text_to_store`. A method on `Store` for each would only
copy `LocalDBStore`'s surface onto the base class, so these sites keep
`isinstance`.

| site | without `LocalDBStore` |
| --- | --- |
| `instance.py` (recursive server), `goals/engine.py` (GC while building, repairs here), `handlers/_import.py` (admin signing) | the feature is off, with no error |
| `instance.py` (REAPI), `goals/engine.py` (`_local_db`), `recursive.py`, `execution.py` (farm), `pod_build.py` | raises |
| `gc.py`, `goals/substitute_paths.py` | the daemon answers |

The bucket store (nixidae/nixidae#1845) decides this row. An engine under
`LocalDBStore` (seam B) needs no change here. A new store class (seam A)
needs a home for each site first.

Step 7 moved the route sites of the NAR and of writes.
`LocalDBStore.read_nar` picks the route of op 38, and `NarReader` takes the
route from its caller. `LocalDBStore.add_to_store` and
`add_multiple_to_store` hand the write to the router. A transfer and the
HTTP cache call those methods. Two sites keep `isinstance`, because each
serves a client's op and not an internal call:

- `handlers/nar_from_path.py` forwards the daemon's log lines and NAR bytes
  to the client as they are, or dumps the files on the `pynixd` route.
- `write_router(store)` gives the handlers the router, with the client's
  options, roots and log stream (`WriteClient`). The plain methods carry
  none of those.

Step 8 checked each annotation that names `LocalDBStore`. Three kinds stay:

- The local store (`local_store`, `LocalStore | LocalDBStore`). Its callers
  read the store's layout, its GC targets and the host monitors, which only
  those two classes have. A bucket store under `LocalDBStore` (seam B)
  stays in the union.
- `output_source` and `store_for_output_path`
  (`DaemonStore | LocalDBStore`). The `NarFromPath` handler forwards the NAR
  of a mapped path over the store's `transfer_conn`, so the store must speak
  the wire.
- pynixd's own store: `scheduler.py`'s `here` and `_sandbox_at` (the
  `Sandbox` that `build_here` builds into), the REAPI server, `NarShadow`
  and the goal engine. Each uses the engine, the database or the builder.

`Answers` in `execution.py` lists only the plain methods: execution calls
no `execute`. The execution fakes answer those methods directly.

**`local_builder`** is the builder that builds into this store, or `None`.
The scheduler reads it for every store, so a store that speaks the worker
protocol and builds nothing is no candidate. With `None` on the local store,
the scheduler builds on remote builders only, and a check or a repair, which
builds on the local store alone, fails. That is the ssh-ng-only node of
nixidae/nixidae#1845.

## Transfers

`stream_paths_store_to_store(src, dst)` takes two `Store`s. It reads the
closure with `src.query_closure_with_info`, filters with
`dst.query_valid_paths`, reads each NAR with `src.read_nar` and writes with
`dst.add_multiple_to_store`. A wire store keeps its fast paths inside its
own methods: the kernel copy through `local_tree`, and the engine route.

Each `read_nar` takes a connection from the source's pool and gives it back
at the end of the NAR, so the next path gets the same connection. A store
with no daemon gets `add_multiple_to_store` as `add_to_store` per path, as
Nix's `Store::addMultipleToStore` does.

## What each consumer needs

The design is right when this table is small and has no exception.

| | bucket store (nixidae/nixidae#1845) | FUSE view (nixidae/nixidae#1846) |
| --- | --- | --- |
| reads (`is_valid_path` to `query_closure_with_info`) | implements | uses |
| `read_nar` | implements | uses; needs the NAR parser below |
| `add_to_store`, `add_multiple_to_store` | implements | not used |
| `ensure_path`, `query_missing` | unsupported | not used |
| `db` | its database | not used |
| `local_tree` | `None` | not used |
| `local_builder` | `None` | not used |

Both consumers need a NAR parser that gives entries one at a time:
nixidae/nixidae#1843 for the checks on an add, nixidae/nixidae#1846 for a listing. That
parser belongs to `pynixd-store`, beside `nar_fs`.

## The steps

Each step changes no wire byte. The guest suites pass after each step, and
parity and the differential suite prove that no answer moved.

1. Rename the wire executors to `op_<name>`: `Store`, every subclass,
   `_executors`, `OWNED`, `EXTENDED` and the tests.
2. The read methods on `Store` over `execute`, the `unmarked()` context, and
   the error rule. Move the read callers, one op per commit.
3. The other methods of the table, and their callers. `add_to_store` and
   `add_multiple_to_store` wait for step 7: the transfers are their only
   internal caller, and the transfer decides their shape.
4. `local_builder`; the scheduler, placement and execution take it.
5. The capability sites, one row of the capability table per commit: the
   database and the NAR stream. The routes move to step 7, and pynixd's own
   store waits for the bucket store's seam.
6. The wire adapter. `BinaryCacheStore` and `LocalStoreSubstituter` become
   native stores, and their own `execute` goes. `BuildPodStore` keeps its
   own: it refuses each op with its own error, "holds no paths".
7. `add_to_store` and `add_multiple_to_store` on `Store`, and transfers
   over two `Store`s.
8. Check the annotations that name `LocalDBStore` (33, in 20 files). None
   becomes `Store`: see the capabilities section. `Answers` in
   `execution.py` lists the plain methods it calls, and the test fakes
   implement them.

The bucket store work (nixidae/nixidae#1840 to nixidae/nixidae#1845) starts after step 7.
