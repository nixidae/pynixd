# The store engine: pynixd's local store, apart from the daemon

pynixd is on the way to a full local store without a Nix daemon
(`daemonless.md`, nixidae/nixidae#1155). The result is a second
implementation of the store side of Nix. It must also serve as a platform
for experiments: a change that works here can become a proposal for Nix.
This document gives the layering that both goals need, and the steps that
reach it from the code of today.

## Where the code is today

`store-architecture.md` holds the shape that replaced this plan's last
steps; this section says where the code is after it.

- An `EngineStore` is a store pynixd manages, with no Nix daemon. Each
  answer is an `own_*` method that takes a wire request model and asks the
  engine. A relay (`LocalStore`) is a client of a daemon pynixd does not
  run, and has no engine.
- `StoreEngine` (`pynixd_store/engine.py`, step 2 below) holds the writes
  and the reads. Its parts are `pynixd_store/add.py` and
  `pynixd_store/register.py`. The engine is the package `pynixd-store`
  (step 6 below).
- `write_router(store)` (`store/engine_store.py`) gives each writer the
  writes of its store: `EngineWrites` on an engine store, `RelayWrites` on
  a relay. The writers are the write handlers, the substitution queue and
  the HTTP cache's upload. Each one makes one call with Nix's name.
- The write path reads its bytes through one `Source` (step 1, below).

## The layers

Nix has three layers, and pynixd takes the same three.

| Nix | pynixd | holds |
| --- | --- | --- |
| `daemon.cc` | the handlers | wire decode and encode, the trust rules before `startWork` |
| `Store` interface | `StoreInterface` (new) | the operations, with Nix's names and plain types |
| `LocalStore`, `RemoteStore` | the engine, and the daemon backend | the work |

**The engine** is pynixd's local store. It has Nix's method names:
`add_to_store`, `add_to_store_from_dump`, `register_valid_paths`,
`nar_from_path`, `query_path_info`, `add_temp_root`, `collect_garbage`. Its
arguments are plain types: a store path, a `ValidPathInfo`, a byte source, a
flag. It imports no request or response model, no handler, no connection
pool. It owns the file system, the database, the locks, the temporary roots
and the settings it reads; its temporary roots go through the store's root
writer thread (`temp_roots.RootWriter`). `nar_fs`, `content_address`, `signing`, `add`,
`register`, `local_store_db`, `temp_roots`, `liveness` and the collection's
reads (`gc`, `gc_sql`) are its parts. It reads its settings with `nix config
show --json` (`nix_config`), which opens no store, so it needs no daemon for
them.

Each engine is a `StoreEngine` over parts. Its `Content` says where the bytes are: `DiskContent`, or
`OverlayContent` for an OverlayFS mount. Its `Lower`, when it has one, is a read-only store it reads after
its own catalog: an overlay's lower store, or a build pod's farm. `BucketContent` keeps no file on this machine. Its NARs and narinfos are in a binary cache, which it
takes as a `NarBucket` Protocol, because pynixd-store has no HTTP client (nixidae/nixidae#1845). An engine
with `keeps_files` false answers `files_of` with `NoFiles`, and the collector walks its
`store_dir_entries` and skips `.links`.

**The daemon backend** implements the same interface over a Nix daemon
connection. It is `DaemonStore` with the method names above.

**The writes** are one interface with two implementations. The store's
class picks one: `EngineWrites` on an engine store, `RelayWrites` on a
relay. `EngineWrites` refuses a write the engine cannot take, with the
reason from one declared table (`REASONS`). The handlers, the substitution
queue and the HTTP cache call `write_router(store)` and never ask which
one they got.

**The handlers** stay what `daemon.cc` is: decode, check trust, call one
method, encode. Every byte that goes to a client comes from here.

## One byte source

The engine reads every dump and NAR through one async protocol, as Nix reads
a `Source` (`pynixd_store/source.py`). `read(n)` gives at most `n` bytes, and `b""`
at the end. `FramedReader` is one directly: the client's frames. `Pieces`
makes one of an async iterator: a cache, a daemon, or a decompressed upload
read on a worker thread. `Bounded` is Nix's `EnsureRead` with a cap, for a
NAR that shares its stream with the next record (op 44). `Metered` counts
the bytes. The worker-thread bridge (`BlockingReader`) is inside the engine,
where the synchronous unpacking runs.

## Experiments, and how Nix learns from them

An experiment is a variant of one engine method, behind the router like any
other route. It is off by default, and a measurement decides it.

The divergence markers stay the ledger of what pynixd does differently:
`NIX-DEFECT` where Nix is wrong, `NIX-DEVIATION` where pynixd answers
otherwise on purpose (nixidae/nixidae#412, #416). An experiment that
changes an answer gets a marker, a measurement and a test, as a deviation
does today. That ledger is the list to propose to Nix.

## The package boundary

The engine is a package of its own: `pynixd-store`
(`pynixd-store/src/pynixd_store`). It imports no module of `pynixd`. pynixd
keeps the handlers, the router, the backends for the daemon, HTTP caches and
builders, the scheduler and the collector. This is the boundary of the
standing permission to split pynixd (2026-11-02).

The engine takes its data types from the library `nix-daemon-protocol`: a
store path, a `ValidPathInfo`, a `BasicDerivation`. These are the types of
the store, and Nix's daemon sends the same ones. It takes no request or
response model. A second set of plain types would change no answer, and
every call site would convert.

## The steps

Each step changes no wire byte, and lands with every suite green, Nix's
functional suite included. Parity and the differential tests are the proof
that nothing moved.

1. The byte-source protocol and its adapters. The write path takes it. (Done.)
2. The engine class over the code of today: it owns the layout, the
   database, the settings and the temporary roots, and `store/add.py` and
   `store/register.py` become its methods. (Done: the methods have Nix's
   names, and the two modules are their parts.)
3. The router and its reason table. The five call sites call it. (Done:
   `REASONS` in `write_router.py`, first match wins. Since step 11 of
   `store-architecture.md` no route chooses: a reason refuses the write on
   the engine, and nothing falls through to a daemon.)
4. The handlers of ops 7, 39 and 44 call one router method each. (Done:
   `DaemonWrites`, `store/daemon_writes.py`, is the daemon backend with the
   engine's names. `EngineWrites` and `RelayWrites` hold
   `add_to_store`, `add_to_store_from_dump`, `add_multiple_to_store` and
   `import_nar`, and `WriteClient` is what a write needs of the session.)
5. The read answers (`own_*`) move into the engine with plain types, and
   `LocalDBStore` stops being a subclass of `DaemonStore`. (Done:
   `LocalDBStore` holds its daemon client and forwards to it, and
   `Store.daemon_client` names the client that builds for a store.)
6. The package split. (Done: `pynixd-store` holds the engine and its parts.)
7. The collector splits. The collection over the database and the roots
   moves into the engine; the client stream and the other stores stay in
   pynixd. (Done: `pynixd_store/gc.py` holds the weights, the disk
   pressure and `GarbagePlanner`, which reads the roots, the mirror and
   the database. `pynixd_store/gc_sql.py` holds the age rule's plan. The
   collector in `pynixd/gc.py` chooses the rule, asks the substituters,
   streams to the client and deletes. The delete is a write, so it stays
   on the daemon. The engine gets `collect_garbage` when the writes move
   to it.)

New operations go into the engine from step 2 on, not into `LocalDBStore`.
