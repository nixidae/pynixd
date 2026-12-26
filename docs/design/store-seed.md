# A store's seed, and a bucket central's boot closure

Status: built (`pynixd/store/seed.py`), designed 2026-12-14. Builds on `store-architecture.md` (built,
steps 1 to 11). Two problems that a move from a disk central to a bucket
central shows (nixkube `internal.ciMatrix.central-migrate`):

1. The new store must answer for every path the old store holds, without a
   copy of the whole old store first.
2. A bucket store keeps no files on this machine. pynixd still needs its own
   closure on a local disk to start.

The maintainer's decision (2026-12-14): "If a path is available on a store that isn't
local store and required for the local_store it should of course be
imported." And: at pod start, the boot closure comes from the bucket onto
the local disk.

## The failure

sg1 moved its central from a disk store (209 GiB, about 383 000 paths) to
a bucket store. It named the old store as a substituter
(`local?root=/data&trusted=1`). Nodes then failed to mount `cacheEnv`:
"path ... is required, but there is no substituter that can build it". The
old store held both `cacheEnv` paths.

- A node's pynixd uses central as a substituter. It asks QueryPathInfo and
  QueryValidPaths, and nothing else.
- These ops are `Store` ops. The bucket store answers them from its own
  catalog. The substituters belong to the goals, and only a realise
  (EnsurePath, BuildPaths) asks them.
- `nix build --store central` and `nix copy --from central` realise first.
  They work. A node's query does not realise. It fails.

Nix behaves the same: a daemon answers QueryPathInfo from its database and
does not substitute.

## Three answers, and the one chosen

**A. Copy the old store first.** 209 GiB does not fit the Ceph pool (164 GiB
free, two copies), and most of it is dead. Rejected.

**B. Substitute on a query miss.** The front sends a missed Store op to the
goals, and the goals ask every substituter. Rejected:

- A `Store` op then has the semantics of a `StoreService` op. That breaks
  the layers (P2: no substituter policy in `Store`).
- Each miss asks every substituter over the network. A `nix copy --to
  central` asks QueryValidPaths first, and central would then download from
  a cache what the client is about to send.
- An operator's old store is part of what the new store holds. A substituter
  is a policy about where to fetch. They are different relations.

**C. A seed: a part of the store.** Chosen. The store's contents are its own
paths plus each path its seed holds. The store takes a seed path in, bytes
and all, the first time a read names it. After that, the store answers for
the path from its own catalog alone, as for any other path.

## Why not `Lower`

`Lower` is Nix's `LocalOverlayStore` lower store. Its paths are valid in the
upper store, and their files are shared: the overlay mount, or the farm's
bind mounts. So the upper store registers a lower path's info and copies no
byte (`_sync_from_lower`). Several reads fall through to the lower store
and copy nothing (`query_path_info`, referrers, derivers, the hash part,
realisations).

A bucket shares no file with a disk. A fall-through answer would name a path
whose NAR the bucket does not have. So a bucket refuses `lower_store`, and
it must. The seed is a different relation: the store takes the path in, and
never answers for a seed path it has not taken in. One source of truth: the
store's own catalog.

| | `Lower` | `Seed` |
| --- | --- | --- |
| the other store | a local engine store, files shared | any `Store` |
| a hit | register the info (files are there already) | import info and NAR, references first |
| reads after a hit | some still fall through to the lower store | only the store's own catalog |
| content | disk or overlay | any (`DiskContent`, `BucketContent`) |
| lifetime | for as long as the store exists | until the operator removes it, usually after a migration |

## The seed

`LocalSocketStoreSpec.seed`: a Nix store URL, read the way a substituter URL
is read (`store_url.spec_for`). Any store: `local?root=/data`, an
`s3://` cache, `ssh-ng://`. The store opens it read-only as a store in its
own right.

The served store (`EngineStore`) holds the seed, `pynixd/store/seed.py`.
The engine does not know it: the engine's reads stay its own catalog's (and
`Lower`'s), and every internal reader of the engine (the add, the
collector, verify) sees only what the store holds. The seed reads its store
through the `Store` interface alone (P2), so every kind of store works:

| the seed needs | from `Store` |
| --- | --- |
| which paths it holds | `query_valid_paths` |
| a path's closure | `query_path_info`, over the references (Nix's `computeFSClosure`) |
| a path's NAR | `read_nar` |
| the path of a hash part | `query_path_from_hash_part` |
| the realisation of an output | `find_realisation` |

### Where the store asks it

Every op of the served store goes through `execute`, so the `own_*`
answers are the one place to ask. A read that names a path, and misses the
store's own catalog:

- `is_valid_path`, `query_path_info`, `query_valid_paths`,
  `query_path_infos` (ops 1, 26, 31, 50);
- `query_path_from_hash_part` (op 29, and the HTTP front's narinfo GET);
- `query_realisation` (op 43): the realisation comes in with its output path;
- the closure queries (ops 104, 105) take their roots in first.

Nothing else asks it:

- the add's own validity check. An add of a path the seed holds is an
  ordinary add, from the client's bytes;
- the collector, verify, delete, `query_referrers`,
  `query_all_valid_paths`. A seed path the store has not taken in is not
  the store's yet, so it is no referrer and no entry.

### The take-in

1. `closure(held)` from the seed, minus what the store holds already.
2. Each path in reference order, through the engine's `import_nar`, with the
   NAR from `nar(info)`. The seed is configuration, trusted as `Lower` is:
   no signature check. The NAR hash is still checked as it streams
   (`CheckedSource`), and the bucket signs the narinfo it publishes, as for
   every add.
3. The read then answers from the store's own catalog.

`import_nar` holds the path's lock and a temporary root. Two clients that
ask for overlapping closures import each path once. One log line per
take-in names the root, the path count and the bytes.

The first read of a large closure is slow: it moves the closure. That is the
cost of the migration, paid once per live path, and only for live paths.

### Failures

- The seed does not open at start: the store does not start. A seed is
  configuration, and a store that silently lacks part of its contents is
  worse than one that does not start.
- A lookup fails later (a remote seed is down): a warning, and the read
  answers "not held". A substituter failure is a warning in Nix too.
- A take-in fails part way: the op fails with the reason. Each path is one
  atomic add, so the next read goes on where this one stopped.

### Interactions

- **GC.** The collector never asks the seed. A collected path that the seed
  still holds comes back on the next read that names it. A seed is a
  migration aid: remove it when the old store is no longer needed.
- **Combinations.** A seed needs a store pynixd writes: the spec refuses it
  with `read_only`, with a relay, and with `lower_store` or `overlay` (one
  part that answers for other paths is enough).
- **The substituter entry** for the old store becomes redundant: the seed
  covers the realise path too, because EnsurePath asks validity first.

## The boot closure

A bucket central keeps no files here, so pynixd cannot run from its own
store. The pod needs one closure on a local disk: `cacheEnv`.

The central pod already has the right shape. Its init container
(`appstarter init`, role `cache`) realises `cacheEnv` into the disk store at
`/data` from its substituters. On a disk central it seeds the store from the
image's copy when that fails. pynixd is not running yet, so it cannot serve that fetch.

The bucket is a Nix binary cache: narinfos and NARs, `nix-cache-info`, each
narinfo signed with the store's key. Plain Nix reads it. So the init
container gets the bucket as one more substituter, and pynixd changes
nothing:

- `ekn deploy` pushes the new `cacheEnv` to central, so it is in the bucket.
- The pod restarts. `appstarter init` substitutes `cacheEnv` from the bucket
  onto the local disk and points `nix/var/result` at it.
- pynixd starts from it. The image's copy is no fallback here: its pynixd can
  be too old for the bucket (nixidae/nixidae#1930).

nixkube adds the substituter when central's store names a bucket:
`file://<path>` for a `local-binary-cache`, `s3://<bucket>?endpoint=...` for
an `s3-binary-cache`. The init container has pynixd's `HOME` and
`extraVolumeMounts`, so Nix reads the bucket's credentials where pynixd does
(nixidae/nixidae#2243). The substituter is `trusted=1`, as appstarter's own
`local?trusted=true` is: the bucket is the store this pod is about to serve,
and only pynixd writes it. The cluster's `nix-key` signs its narinfos, but
that key is a Secret made at run time, so the rendered nix.conf cannot name
it.

The init container mounts the claim at `/data` too, read-write: Nix creates
directories in a `file://` cache when it opens one, and a read-only mount
makes it skip the cache (measured in vivarium, 2026-12-14).

The local disk stays the PVC for now: it also holds the catalog
(`store_path`) and the old store, which is the seed. After the migration,
the boot store can move to an `emptyDir` and the catalog to a small PVC (or
`postgres`). That is a later change.

## Proof

nixkube `internal.ciMatrix.central-migrate`: a disk central serves and
builds, the deployment moves it to a bucket central with the old store as
its seed, a node mounts a path that only the old store held, and a build
on a build pod still works. Then a variant without the old store's
`cacheEnv` proves the boot from the bucket. Unit tests: the take-in over a
local seed, a seed path's closure, the hash-part read, a failing seed, and
the reads that must not ask the seed.
