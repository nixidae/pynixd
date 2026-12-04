# The served store: how a custom store becomes pynixd's local store

Status: proposal, awaiting User (2026-12-05). Nothing here is implemented.
Nix 2.35.6 is the reference (`nixpkgs` `nix.src`).

## The question

pynixd serves one store to its clients: the local store. Only
`LocalDBStore` can be that store today. The managed S3 store
(nixidae/nixidae#1838) is a second one: a Nix database for the queries,
every path a NAR and a narinfo in a bucket, no builds. It runs today as a
`LocalDBStore` with a `BucketEngine` (nixidae/nixidae#1845, "seam B").

The store interface (`store-interface.md`, nixidae/nixidae#1844) makes a
store that pynixd *uses* small: a binary cache implements the plain
methods. It does not make the store pynixd *serves* small. Code asks "is
this `LocalDBStore`" at 22 sites, and 41 annotations name the class.

How seam B was chosen: `store-interface.md` proposed it on 2026-12-04, and
an automated message in User's turn chose it, not User. User reopens the
choice here, and names multiple inheritance as one option.

## What Nix does

- Every store is `virtual Store`. Optional abilities are mixins with virtual
  inheritance: `GcStore`, `LogStore`, `IndirectRootStore`, `LocalFSStore`
  (`gc-store.hh:117`, `log-store.hh:8`, `indirect-root-store.hh:39`).
  `RemoteStore : virtual Store, virtual GcStore, virtual LogStore`
  (`remote-store.hh:49`); `UDSRemoteStore : virtual IndirectRootStore,
  virtual RemoteStore` is a diamond (`uds-remote-store.hh:62`).
- The daemon serves any `Store` (`processConnection(ref<Store>, ...)`,
  `daemon.hh:11`). An op that needs an ability asks for the mixin:
  `require<GcStore>(*store)` is a `dynamic_cast` that fails with
  "%s not supported by store" (`store-cast.hh`, `daemon.cc:694`, `:705`,
  `:723`, `:775`, `:1017`).
- A method a store lacks calls `unsupported()`, which Nix itself calls "a
  last resort" against a pure virtual or a subclass (`store-api.hh:1090`).
- **The builder does not use the mixins.** The worker casts to the concrete
  class: `dynamic_cast<LocalStore *>` for a local build
  (`derivation-building-goal.cc:400`, `:451`) and for auto GC
  (`worker.cc:293`, comment "TODO GC interface?"; `:394`). So Nix has the
  same question as pynixd's 22 sites, and answers it with the concrete
  class too.

## What pynixd has

- One root, `Store(ABC)`. `ScheduledStore` adds the scheduler's state,
  `DaemonStore` the wire, `LocalHost` this machine (layout, root writer,
  monitors, helpers).
- **One diamond already exists**: `LocalStore(LocalHost, DaemonStore)`, both
  under `ScheduledStore`. Each `__init__` takes the spec and calls
  `super().__init__(spec)`, and Python's method order runs each base once.
  It has caused no bug on record. `store-model.md` refuses *virtual*
  multiple inheritance; Python has no such thing, and needs none.
- `LocalDBStore(Store)` composes, and does not inherit: `_daemon` (a
  `LocalStore` or a `NoDaemonStore`), `engine` (`StoreEngine`,
  `OverlayEngine`, `BucketEngine`), `router` (`WriteRouter`), `routes` (op
  to `pynixd`, `daemon` or `shadow`). Its 108 methods hold 1450 lines.
  Counted by name: about 450 build here (`build_here`, the probe, the VMs,
  the post-build hook, realisations), about 175 run the daemon and the
  routes (`execute`, `_shadow`, the delegation to `_daemon`), about 75 sign,
  and the rest answer ops from the engine.
- A bucket store uses the engine answers, the signing, and from `_daemon`
  the layout and the root writer. It carries the build code, the routes
  (all `pynixd`), and a `NoDaemonStore` with monitors it does not need.

## What the sites ask

The 22 sites ask five questions. The last column is what the S3 store
answers.

| role | sites | S3 store |
| --- | --- | --- |
| **engine**: pynixd answers from its database | `recursive.py:287`, `http_server.py:598` (NAR hash), `goals/engine.py:127` (closure), `gc.py:834`, `instance.py:1126` (substitution queue) | yes |
| **signs** what an admin adds | `handlers/_import.py:87` | yes, its `secret_key` |
| **routes**: a daemon beside the engine | `goals/substitute_paths.py:52`, `handlers/nar_from_path.py:70-74`, `store/nar_reader.py:103`, `:140`, `:160`, `store/local_db.py:1956` (`write_router`) | no daemon: every route is `pynixd` |
| **builds here** | `pod_build.py:73`, `scheduler.py:184` (`here`), `:212` (`_sandbox_at`), `instance.py:1098` (recursive), `:1263` (REAPI), `execution.py:889` (farm), `goals/engine.py:363` | no |
| **collects while it builds** | `goals/engine.py:305` | no: `min-free` is off |

The roles nest. Routes need a daemon, and a daemon needs the store's files
on this machine. Building here needs those files. Signing and the engine
need neither. So two levels hold every store pynixd has or plans:

1. a store that pynixd answers from an engine, and signs: the S3 store;
2. that, with its files on this machine, building here, with or without a
   daemon and its routes: `LocalDBStore`.

The annotations: 41 name `LocalDBStore`; 16 are unions
(`LocalStore | LocalDBStore`, `DaemonStore | LocalDBStore`). Step 8 of
`store-interface.md` tried `Store` for all and got 47 type errors: the
callers read the layout, the GC targets and the monitors.

## The alternatives

Each sketch shows the S3 store as it would be.

### A. Today: the engine is the seam

```python
LocalDBStore(spec)  # spec.bucket set: engine = BucketEngine, local_builder = None
```

- For: works and is tested; a custom store is an engine (`BucketEngine`
  is 510 lines); no refactor.
- Against: the S3 store carries the build code, the routes and a
  `NoDaemonStore`. "Builds nothing" is a `None` and flags on the spec
  (`local_builder`, `new_auto_gc`, no probe), so each site must remember to
  check. The 22 sites stay. A store with no engine cannot be served.

### B. One split, single inheritance

```python
class EngineStore(Store):      # answers every op from self.engine; signs; GC; roots
    engine: StoreEngine
class LocalDBStore(EngineStore):  # + files here, the daemon, the routes, build_here
    ...
EngineStore(spec)              # the S3 store: no subclass, BucketEngine underneath
```

- Sites: the engine and signing rows ask `isinstance(store, EngineStore)`;
  the routes, build and GC rows keep `LocalDBStore`. Annotations split the
  same way.
- For: follows the nesting above, so no role is a `None`; the type checker
  narrows on the class; one class moves, and no new idea enters.
  `require(store, LocalDBStore)` with Nix's message replaces the hand-made
  `TypeError`s.
- Against: one axis. A role that does not nest (a store that builds and
  keeps no files, or routes without builds) does not fit, and then B grows
  into C or D. The move is large: the 750 lines of engine answers and the
  start, close and probe code split along the line.

### C. Mixins, multiple inheritance (Nix's shape)

```python
class EngineStore(Store): ...
class Signs: ...                       # needs self.engine, a key
class Routed: ...                      # needs self._daemon, self.engine
class BuildsHere: ...                  # needs self.engine, self.layout, a sandbox
class LocalDBStore(BuildsHere, Routed, Signs, EngineStore): ...
class BucketStore(Signs, EngineStore): ...
```

- Sites: `isinstance(store, BuildsHere)`, `isinstance(store, Signs)`, as
  `require<GcStore>` in Nix.
- For: each ability is a class, by construction; the checker narrows on
  each; roles that do not nest combine freely; a Nix reader knows the
  shape. Python's method order makes the diamond simple, and pynixd's
  `LocalStore` shows cooperative `__init__(spec)` works here.
- Against: the mixins share state. `BuildsHere` needs the engine, the layout
  and the routes of its siblings, and zuban checks such "self needs X"
  contracts poorly (a Protocol for `self` per mixin, or abstract
  attributes). Two mixins can define one name, and the later one wins with
  no error. Nix shows mixins do not remove the concrete check: its worker
  still casts to `LocalStore`. Reverses `store-model.md`'s "no multiple
  inheritance".

### D. Roles as members (composition)

```python
class ServedStore(Store):
    engine: StoreEngine
    signer: Signer | None
    here: HereBuilder | None   # build_here, sandbox, VMs, recursive and REAPI servers
    daemon: Daemon | None      # the daemon and its routes
ServedStore(engine=BucketEngine(...), signer=Signer(key), here=None, daemon=None)
```

- Sites: `if (here := store.here) is None: ...`.
- For: what `LocalDBStore` already does inside (it holds `_daemon`,
  `engine`, `router`), and what step 4 did for `local_builder`; each role
  tests alone; no method order; roles combine freely.
- Against: an absent role is a `None` that each site must check, which is
  Nix's `unsupported()`; the roles call each other (the builder registers
  through the engine and signs through the signer), so each takes the others
  by reference; the largest move, because the build code leaves the class.

### E. Runtime Protocols

`@runtime_checkable class BuildsHere(Protocol)`, and `isinstance` against
it. For: no base class changes. Against: `isinstance` checks only that the
names exist, so a role held as `None` passes; the check is slow on a hot
path. Not a candidate alone; it can type the "self needs X" of C.

### F. A separate class with no role work ("seam A")

A `DBS3Store(Store)` that implements the plain methods. It is not servable
until the 22 sites have a home, so it reduces to B, C or D.

## Comparison

| | A | B | C | D |
| --- | --- | --- | --- | --- |
| "builds nothing" by construction | no (`None`, flags) | yes | yes | no (`None`) |
| S3 store code beyond its engine | 0, carries about 625 lines it does not use | 0 | a class line | a constructor call |
| type narrowing at a site | none | class | class | `is None` |
| roles that do not nest | n/a | no | yes | yes |
| size of the move | none | large | large | largest |
| matches Nix | no | partly | yes | no |

## Recommendation

**B**, with the C door open. The five roles nest today, so one split gives
every site and annotation a class to narrow on, and the S3 store becomes
`EngineStore` with no `None` role. B is also the first step of C: if a role
that does not nest appears, the parts of `LocalDBStore` become mixins on
`EngineStore` then, with a real case to design them against. D costs most
and keeps the `None` checks that B removes.

Before the move: a type-check trial of `EngineStore` against the 41
annotations, as step 8 did, in its own workspace. It proves the split line
before any code moves.
