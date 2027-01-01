# GC roots from Kubernetes objects

Status: design, reviewed two times, nixidae/nixidae#1223. Not built. A Kubernetes object of the kind `PynixdGCRoot` names store paths,
and pynixd's central in a cluster keeps them and their closures. The maintainer decided the start (2027-01-01), and that the program
which builds a system writes its root itself. The group, the version and the fields are a proposal.

## Problem

A program in the cluster builds a system and writes its store path into an object of its own. Until a pod mounts the path, nothing
tells pynixd that somebody needs it. A collection deletes it, and the next pod cannot start.

## What exists

| What | Where | Used here |
| --- | --- | --- |
| Links under `<state>/gcroots`, at any depth | `pynixd_store/liveness.py` `_walk_tree` | yes: each collector, `pynixd roots` and Nix itself read them |
| What an open session holds, in memory and as a temporary root | `pynixd_store/asked.py` `AskedPaths.note`, `release` | yes: central holds the paths of all objects as one session does |
| A root of a client | `AddPermRoot`, `pynixd_store/roots.py` | `make_symlink` only. The operation also writes a link in `gcroots/auto` |
| The refusal of a collection without a permit | `Collector.run`, `GCNotPermittedError` | the pattern of the wait below |
| Work that central runs beside pynixd | `BuilderManager` in `central_main.py` | the pattern |
| A cluster-wide watch of an object type | `bundle_controller.py`, `ClusterRole.nixkube-bundles` | the pattern |
| Holds that a plugin adds (`GcHolds`) | [Plugins](plugins.md), not built | not needed: a link is a root already |

Searched for: root, hold, pin, keep, lease, in the code, the settings, the design pages and the issues.

## Options

| Option | Gain | Cost and risk |
| --- | --- | --- |
| **A. A link for each path** (chosen) | each collector knows it. A restart loses nothing. `pynixd roots` shows the name of the object | links must follow the objects, also those deleted while pynixd was down |
| B. Roots in memory only, as nixidae/nixidae#1223 first said | no files | Nix on the same store never sees them, and a restart has none. Refused |
| C. An annotation or a ConfigMap | no new kind | no schema, no status, and a right to write ConfigMaps becomes a right to hold disk space. Refused |

## The object

```yaml
apiVersion: nixkube.nixidae.org/v1alpha1
kind: PynixdGCRoot            # namespaced; plural pynixdgcroots
metadata:
  name: my-system
spec:
  storePaths:                 # 1 to 64 full store paths
    - /nix/store/<hash>-<name>
status:                       # pynixd alone writes it
  missing: []                 # the paths that are not in the store
  conditions:
    - type: Rooted            # True: each path is in the store, and held
      status: "True"
      observedGeneration: 3
```

- The group is the one of nixkube's other two kinds. nixkube installs the kind and runs its controller.
- `storePaths` is an `atomic` list: it is what the last writer sent. As a `set`, server-side apply merges the lists of two writers, and a path
  that one of them forgot stays for ever. One object has one writer, with one field manager.
- The API server refuses a path below a store path, and a hash with a letter that Nix does not use. pynixd checks each path again
  (`StorePath.canonical_in_store`).
- Reasons of `Rooted=False`: `PathsMissing`, `InvalidPath`, `NotLinked` (the disk refused the links, so the hold ends with the process),
  `NamespaceNotAllowed`. With `PathsMissing`, each path that is not in `missing` is in the store and held. An invalid path costs the object its
  `Rooted`, and nothing else: its good paths are held.
- A missing path is not an error. It is held from the moment it comes. pynixd does not fetch it.
- An `ownerReference` ties the root to an object of the same namespace, or to one of the cluster. Kubernetes deletes a root whose owner is in another
  namespace, and tells nobody.
- There is no finalizer: an API server that cannot reach pynixd must not keep an object alive.

### What a writer does

1. Write the object **before** the build, when the path is known. That is so for each input-addressed derivation. For a content-addressed one, keep the
   connection to pynixd open after the build, and write the object then.
2. Wait for `Rooted=True` with the `observedGeneration` of what it wrote. Only then close the connection, or shorten an older object.
3. Keep the previous path in the list while a pod can still start on it. Each path is held on its own: a missing one costs the others nothing.
4. When somebody else builds, and later, name the `.drv` too until the build has ended. It holds its inputs.

The hold of a build's output ends with the connection of the client, so a writer that builds, leaves and then writes can lose the path. nixidae/nixidae#1223
also gave the output of each build the 900 s that other answers have. That is help for a writer that is late, and not the rule.

## Design

**Where.** `pynixd_nixkube/gc_roots.py`, started in `central_main.py` beside `BuilderManager`. pynixd gets one new thing: a collection can be told to
wait. It learns nothing of this kind.

**The links.** `<state>/gcroots/kubernetes/<namespace>/<name>/<hash part>` links to the store path. The hash part and not the whole name: a
name of 244 characters plus the suffix of the temporary link is over the limit of 255. This tree belongs to this code alone.

**One pass** reads everything and makes the store equal to it.

1. List the objects of the whole cluster, all pages, before anything else. An error ends the pass and changes nothing. Take those whose
   namespace counts.
2. Hold all their paths: `asked.note` with a new holder, in memory and in one file of temporary roots. Then `release` the holder of the pass before. An
   unchanged set keeps its holder.
3. Collections may start (below).
4. Write the links that are missing. Remove those that no object names, and the empty directories.
5. Ask the store which paths are valid, and write each status that changed, with the `uid` and the `resourceVersion` of the listed object. An object that
   changed since gets its status from the next pass.

Each call to the API server has 30 s, and each page of the list. The statuses of objects in namespaces that do not count come last,
and have 5 s in each pass. An error in step 4 or 5 is logged, and the next pass tries again. It never ends the loop, because the failure
of a task ends central. A metric has the time of the last complete pass.

The hold is why step 3 does not wait for the links. A disk with no free byte refuses them, and a collection is what makes space. pynixd's own collections
respect the memory. `Rooted` needs the link too, as only that survives a restart.

**When.** A pass runs at the start, after an event of the watch, and every 60 s. Events during a pass lead to one more pass, not
to one each. The watch only makes a pass come early: it opens with no `resourceVersion`, so an object that came while it was closed shows up
as `ADDED`. The pass of each 60 s finds an object that was deleted meanwhile. While a path is missing, central asks its own store every 2 s
whether it came, and then starts a pass: the store sends no event for it.

**The wait at the start.** The objects can have changed while pynixd was down. A second replica, or an empty volume, has old links or none. So no
collection of pynixd deletes before step 3 of the first pass, in each process, also when links are there.

- `Collector.run` refuses `EXECUTE` beside the check of the permit, with an error of its own. Inside the engine alone the refusal is lost: `delete_dead` takes
  it for a failed delete, and the pass counts as a success.
- `StoreEngine.collect_garbage` refuses `DELETE_DEAD` and `DELETE_SPECIFIC` too. That covers `nix store gc` and `nix store delete`. Each listing works.
- `_gc_tick` skips each poll before it reads the state of the store. A tick that ran and was refused would remember the full disk as a
  state that it tried already, and stay silent until the next scheduled pass.
- `min-free` does nothing meanwhile, and logs nothing.
- Central sets the wait on the engine before the server starts, so no client comes first.
- Each failed pass logs a warning, which says that collections wait. A metric says so too.

| The API server | Then |
| --- | --- |
| does not answer at the start | no collection, and the store can fill up. That costs space; a collection would cost paths that somebody needs |
| fails later | links and holds stay as they are, and collections run. A new object gets no `Rooted`, so its writer knows |

`appstarter` runs Nix on the same volume before pynixd starts, and that Nix collects by itself when `min-free` is set. Central's settings refuse `min-free`
together with this option.

**Who may hold.** `nixkube.pynixd.gcRoots.namespaces` lists the namespaces that count, and is empty by default. Central has a `ClusterRole`: `get`, `list` and
`watch` on the objects, `patch` on their status. A `Role` in each namespace would be narrower. But then one namespace that somebody deletes fails the list,
and after the next restart no collection runs. A cluster-wide list has one way to fail, and a namespace that does not exist is just empty. The objects hold
names of store paths and no secret.

The kind is installed whenever central is, also with an empty list, and a prune never takes it. Kubernetes deletes all objects of a kind that goes. With an
empty list central asks nothing, removes the tree of links and starts its collections.

A root holds disk space that no collection frees, so the right to write one is a right to fill the disk. A quota on
`count/pynixdgcroots.nixkube.nixidae.org` bounds the objects, and the schema bounds the paths of each. Each client of central can read the names of the objects, in
`pynixd roots` and in the message of a refused delete, as it can read each other root's.

**Two replicas.** Only the holder of the lease starts this code. Each pod has its own volume, so the old holder never sees the temporary roots of the
new one. The lease protects there, as it does for each other root: an old holder cannot delete.

**What this does not cover.** A path whose files are damaged or lost leaves the database at a start, in a verify, or when the bucket lost its object. A root does
not stop that. The next pass says `PathsMissing`.

**The name.** The store database has a table `PynixdGCRoot`, a cache of all roots that the walk found. The two never meet: a link becomes a row
there, as each link does.

## Not in this version

- A root that nixkube makes for each pod. The first user does not need it, and the node holds the paths of its pods already.
- SSH keys from objects: nixidae/nixidae#2509.
- Roots for a pynixd outside the cluster.

## Tests

| Level | What |
| --- | --- |
| Engine | while it waits: each deleting action is refused, each listing works, `min-free` is silent. After it: all work |
| Instance | the wait over a full store that does not change: after the release the next tick collects. A refused pass counts as no success |
| One pass, on a fake API and a real state directory | new, changed and deleted objects. The second page of a list fails: nothing changes. A list that never ends. One present and one missing path. A name of 253 characters. An invalid path beside a good one. A namespace that does not count. A failed status. An empty configuration |
| A full disk | the links fail with "no space" in the first pass, and collections still start and keep the paths |
| Order | a collection that runs already, and one that starts between hold and link, keep the path, or the status says that it is missing |
| Cluster guest | an object, a collection, the path stays. The object goes, the path goes. One object deleted and one written while central is down. Server-side apply by another account keeps the status. The API server refuses a bad path |
| Planted faults | an act on the first page, no hold, links removed after an error, no wait at the start, a wait that never ends |
