# pynixd without a Nix daemon: the inventory

Status: inventory, written 2026-11-01 at nixidae bf7f5b93, brought up to date
2026-11-11, and again 2026-12-09, after step 11 of `store-architecture.md`.
nixidae/nixidae#1155 holds the goal; this page says what pynixd answers itself.

A store pynixd manages runs no daemon at all, and every answer is pynixd's.
A case pynixd cannot answer fails with "runs no Nix daemon". "What is left" at
the end lists those cases.

## Who answers

A local store spec names one of two cells, and `managed` picks it. A store
at `/` with no value is refused; the NixOS module's `replace` sets `true`.

1. **An engine store** (`EngineStore`: `LocalEngineStore`, or `BucketStore`
   for a bucket) is a store pynixd manages. It runs no daemon. Its host is
   a `NoDaemonStore`, which refuses each daemon operation.
2. **A relay** (`LocalStore`, `managed = false`) is a client of a Nix daemon
   that pynixd does not run. It sends every store operation to that daemon,
   and keeps no database of its own.

The goal engine (`pynixd/goals/`) answers `BuildPaths`,
`BuildPathsWithResults` and `QueryMissing` for both. The tables below are
the engine store's answers.

Remote stores (SSH builders, reverse builders, HTTP caches) are out of scope.
They are other stores. The goal is a local store with no daemon under it.

## The operations

"Owned" means pynixd answers with no daemon. The columns "the daemon's part"
and "to own it" are of the first inventory: a case that they name fails now.

### Reads

| op | today | the daemon's part | to own it |
| --- | --- | --- | --- |
| 1 IsValidPath | owned (SQLite; session reader first) | none while the database is active | the inactive-database case (overlay stores) |
| 26 QueryPathInfo | owned (cache, then SQLite) | none while the database is active | as above |
| 23 QueryAllValidPaths | owned (SQLite) | none | — |
| 29 QueryPathFromHashPart | owned (SQLite, hit and miss) | a hash part that is not 32 characters, which Nix refuses | — |
| 31 QueryValidPaths | owned; with `substitute=true` the goal engine substitutes each missing path that is not a derivation, then SQLite answers | none | — |
| 6 QueryReferrers | owned (SQLite, Nix's own statement) | none while the database is active | — |
| 33 QueryValidDerivers | owned (SQLite, Nix's own statement) | none while the database is active | — |
| 41 QueryDerivationOutputMap | owned (SQLite; with `ca-derivations`, the derivation file and each output's realisation) | a drv that is not valid, or whose file or closure hashes pynixd cannot read | — |
| 43 QueryRealisation | owned (SQLite: `Realisations` by hash, or `BuildTraceV3` by path; both wire shapes). Without `ca-derivations` it answers none, as `Store::queryRealisation` does (`store-api.cc:657`) | none | — |
| 14 FindRoots | owned (the walk of `liveness.py`, validity from SQLite), censored by the handler | none | — |
| 32 QuerySubstitutablePaths | owned: the scheduler's race over pynixd's substituter backends (a `NIX-DEVIATION`): HTTP caches, `s3://` caches (`S3BinaryCacheStore`), `unix://` stores, `file://` caches pynixd can read (`LocalBinaryCacheStore`), local stores at another root (`LocalStoreSubstituter`), nixkube's store-request socket (`NixkubeStoreRequest`), and `ssh-ng://` stores (`SSHSubprocessStore`), which read OpenSSH's config files as Nix's `ssh` does: `IdentityFile`, the known hosts files, `HostName`, `User` and `Port`. A client's `substituters` replaces the daemon's list, and each one gets a backend on first use (`pynixd/substituters.py`). A backend whose start fails is left out while a cooldown runs, and starts again after it (a `NIX-DEVIATION`). A substituter no backend stands for is left out with a warning, as Nix drops a substituter it cannot open (`store-registration.cc:88`): `ssh://` (Nix's legacy SSH store), an `s3://` URL with `versionId` or a parameter pynixd does not read, a `file://` directory pynixd cannot read, a `unix://` URL with no path | none | — |
| 21, 30 QuerySubstitutablePathInfo(s) | owned: pynixd answers what the highest-priority backend holding each path knows (`misc.cc:90`), from the same race | as op 32, and a path named with a content address | — |
| 40 QueryMissing | owned by the goal engine: validity from SQLite, availability from the race; a content-addressed output's path from the realisation the first substituter holds (`misc.cc:250`, `.doi` files of a binary cache) | none | — |

### Writes to the store

Each of these registers a path in `db.sqlite`, writes the store file system,
or both. The engine's `register_valid_paths` (`pynixd_store/register.py`) writes
`ValidPaths`, `Refs` and `DerivationOutputs` as `registerValidPaths` does, with
Nix's statements, in an engine that writes. AddToStore, AddToStoreNar
and AddMultipleToStore call it. `register_drv_output`
(`pynixd_store/register.py`) writes the build trace, in `BuildTraceV3` or
`Realisations` as `registerDrvOutput` does. `add_build_log`
(`pynixd_store/build_log.py`) writes a derivation's log under `logDir`, as
`addBuildLog` does. `optimise_store` (`pynixd_store/optimise.py`) hard-links
identical files into `.links`, as `optimiseStore` does. `verify_store`
(`pynixd_store/verify.py` and the engine) cross-checks the database and the
store directory, as `verifyStore` does. `collect_garbage`
(`pynixd_store/collect.py` and `collector.py`) deletes what no root keeps, as
`collectGarbage` does.

| op | today | to own it |
| --- | --- | --- |
| 7 AddToStore | owned: pynixd adds the flat or NAR dump as `addToStoreFromDump` does (`local-store.cc:1168`): restore into a locked `tmp-*` directory while hashing, the path from the address and references, a temp root, then the path lock, move, NAR hash, canonical metadata, registration. Repair, `auto-optimise-store` and `fsync-store-paths` run here too. A Git address needs `git-hashing` in the store's own features. pynixd refuses a header Nix refuses in Nix's words before it reads the body, and a name or an address Nix cannot make a path of after the hash, as Nix does. A text address with another algorithm than SHA-256 aborts Nix's worker; pynixd refuses it (`NIX-DEFECT`, Lillecarl/nix#414). BLAKE3 hashes with the `blake3` package, as `git-hashing` and `blake3-hashes` gate it in the store's own features | — |
| 39 AddToStoreNar | owned: pynixd imports it (`pynixd_store/add.py`): signatures, path lock, restore into a locked `tmp-*` directory, NAR and content hash, canonical metadata, registration. Repair, `auto-optimise-store` and `fsync-store-paths` run here; a Git address needs `git-hashing`. With `auto-optimise-store` the restore names each file from the bytes it writes, and a small file or a symlink that `.links` already holds becomes a hard link with no write (`nar_fs.InlineLinks`, nixidae/nixidae#1937); the placement links the rest by those names and reads nothing back, where Nix's `optimisePath` reads every file again | — |
| 44 AddMultipleToStore | owned: pynixd imports each path as AddToStoreNar does, in stream order, one registration per path (`daemon.cc:505`). The first error ends the op and keeps the paths before it. A Git address is as for AddToStoreNar | — |
| 37 AddSignatures | owned: pynixd merges the signatures into `ValidPaths.sigs` as `addSignatures` does (`local-store.cc:1583`), in Nix's set order. A path that is not valid raises, where Nix dereferences a null pointer and the worker segfaults (`NIX-DEFECT`) | — |
| 42 RegisterDrvOutput | owned: pynixd records the realisation as `registerDrvOutput` does (`local-store.cc:664`), in `BuildTraceV3` by the derivation's base name (Nix 2.35) or `Realisations` by its hash (Nix 2.34), in Nix's signature order. An id already present with another output path raises Nix's message. The scheduler's own registration runs the same route (`goals/ensure.py`). Without `ca-derivations` it refuses in Nix's words (`local-store.cc:656`) | — |
| 45 AddBuildLog | owned: pynixd writes the log as `addBuildLog` does (`local-store.cc:1645`), `<logDir>/drvs/<name[:2]>/<name[2:]>.bz2`, bzip2, a temporary file and a rename, and keeps a log already there. Admin only (`daemon.cc:1015`). The log is read whole, as Nix drains it. `logDir` is a sibling of the state, so the layout carries it (`NIX_LOG_DIR`) | — |
| 11, 49 AddTempRoot(s) | owned: pynixd writes the session's root to `temproots` | — |
| 12 AddIndirectRoot | owned: pynixd links `gcroots/auto/<SHA-1 of the path>` to the client's path (`pynixd_store/roots.py`) | — |
| 47 AddPermRoot | owned: pynixd takes the session's temporary root, links the root to the store path, then adds the indirect root. It refuses a root in the store and a file that is not a link into the store, with Nix's messages | — |
| 38 NarFromPath | owned: pynixd streams `nar_fs.dump_path` of the store's files. pynixd's own reads (the HTTP cache, a copy out of the store, a substitution from a local store) take the same route through `NarReader` (`pynixd/store/nar_reader.py`); a dump of another size than the path info's fails | — |

### Builds and substitution

| op | today | to own it |
| --- | --- | --- |
| 36 BuildDerivation | owned: pynixd builds in pynixd's own sandbox (`builder.md`, `pynixd_store/builder/`), check and repair included. A build Nix refuses before or as it starts is refused here in Nix's words (`tests/functional/test_no_daemon_refusals.py`). `unsupported` (`builder/local.py`) names what pynixd's builder refuses | the rows of "What is left" |
| 9, 46 BuildPaths(WithResults) | goal engine; leaves are ops 36 and 10. Check and repair run in the goals when the store holds each derivation; a repair also needs pynixd's builder and substituters (`engine.py`, `_the_store_answers`) | — |
| 10 EnsurePath | owned: `SubstitutePathGoal` fetches from the race and imports as op 39 does. A client's own substituters take part as in op 32. A content-addressed output takes its path from a substituter's realisation, which the goal then records (`derivation-goal.cc:105`). A substituter no backend stands for, or whose start fails, is left out, as in op 32 | none |

### Maintenance

| op | today | to own it |
| --- | --- | --- |
| 20 CollectGarbage | owned: pynixd collects as Nix 2.35's `collectGarbage` does (`gc.cc:356`): the big lock held for writing, the roots socket served for the whole walk (a process that adds a temporary root meanwhile sends it there, and its answer waits while that path is deleted), then from each candidate a walk through its referrers that keeps the closure when it reaches a root, a temporary root or a live path, and otherwise deletes it referrers first. `keep-outputs` and `keep-derivations` widen the walk of the whole store only, as in 2.35. It sends each line Nix prints. `ignore-liveness` is refused for every client (`daemon.cc:774`). pynixd's own collector (op 101, `gc.py`) plans in Python and deletes on the engine, through `PolicyGcStore.delete_dead` | — |
| 34 OptimiseStore | owned: pynixd hard-links identical files into `.links` as `optimiseStore` does (`optimise-store.cc`): each regular file and symlink hashed over its NAR, the first of a hash linked as `.links/<Nix32 NAR hash>`, a later file replaced by a hard link through a temporary link and a rename. It holds a temporary root on each path, as Nix does, so the daemon's collector does not remove one mid-walk. It reports the bytes it freed, as Nix's `printInfo` does (`optimise-store.cc:328`). Every client may run it (`daemon.cc:887`) | — |
| 35 VerifyStore | owned: pynixd cross-checks the database and the store directory as `verifyStore` does (`local-store.cc:1380`), under the big garbage-collector lock held for reading: a valid path the directory lost is removed from the database when its referrers can go too; with `--check-contents` each `.links` entry and each valid path is re-hashed, a modified one is an error and a missing hash is filled. It sends each line Nix prints, at Nix's level, and drops a line above the client's verbosity as `TunnelLogger::log` does (`daemon.cc:89`). A `repair` request runs `repairPath` in the goals; an untrusted repair is refused (`daemon.cc:896`) | — |
| 19 SetOptions | owned (kept per session, sent per connection) | stops sending once nothing goes upstream |

## What the writes need first

These are not operations. Every write op above needs them, so they come
first.

- **Privilege.** Writing `/nix/store` and `db.sqlite`, and building as
  `nixbld` users, need the store's owner.
- **Locks Nix honours.** A Nix that runs as root can open the same store
  without a daemon, and then two programs write one store. Nix takes the global GC lock and a `.lock` file per path,
  and SQLite's own lock. A pynixd writer must take the same ones.
- **Canonical paths.** mtime 1, no write bits, no setuid, owner root. This
  is `canonicalisePathMetaData` in Nix.
- **One registration routine.** `ValidPaths`, `Refs`, `DerivationOutputs`
  and the path-info cache in one transaction, so every write op shares it.

## Order

Reads first, writes second, builds last.

1. The read ops with a SQL answer: QueryReferrers (done), QueryValidDerivers (done),
   QueryDerivationOutputMap (done), QueryRealisation (done), and the QueryPathFromHashPart
   miss (done). No privilege, no lock, and the parity run compares each answer with
   the daemon's.
2. NarFromPath (done: a client, the HTTP cache, `transfer.py` and the
   substitution queue): a read of the file system, and every copy out of
   the store uses it. `nar_fs.restore_path`
   unpacks a NAR for the write path.
3. The registration routine (done: a differential against Nix's own rows in
   `tests/functional/test_register_valid_paths.py`), then the write ops on
   top of it, beside a running daemon. A daemon worker keeps no path-info
   cache (`pathInfoCacheSize = 0`, `daemon.cc:439`), so a pooled worker sees
   a registration by pynixd at once.
4. Substitution, through `HTTPBinaryCacheStore` and the write path.
5. Roots, the live set, and deletion.
6. The builder. This is where the experiments in nixidae/nixidae#1155 live.

## What is left

With no daemon, each of these fails with "runs no Nix daemon". The issue
holds the current list.

| case | what Nix does |
| --- | --- |
| a build on any system but Linux and darwin | builds |

## The switch

A store pynixd manages runs no daemon and answers every operation it owns
itself; a relay sends every operation to its daemon. The store's class says
which (`EngineStore` or `LocalStore`). `pynixd_op_fallthrough_total` counts
an operation a managed store could not answer, and so refused.

Each write has a functional test that runs it on an engine store and reads
the result back: `tests/functional/test_add_to_store_nar_import.py`,
`tests/functional/test_add_multiple_to_store_import.py`,
`tests/functional/test_add_to_store_import.py`,
`tests/functional/test_add_build_log_import.py`,
`tests/functional/test_optimise_store_dedup.py`,
`tests/functional/test_verify_store_invalidates.py`,
`tests/functional/test_collect_garbage_engine.py` and
`tests/functional/test_substitution_import.py`. A test that compares pynixd
with Nix starts its own plain `nix daemon` (`tests/_conftest/reference_daemon.py`).
