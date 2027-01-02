# GC roots from a plugin

Status: built, nixidae/nixidae#1873. The maintainer decided (2027-01-02) that GC roots from outside come through a hook for plugins, as
[SSH keys](ssh-key-sources.md) do, and that `PynixdGCRoot` ([GC roots from Kubernetes objects](kubernetes-gc-roots.md)) stays as it is for its users.

## Problem

Some deployments know from elsewhere which store paths are needed. nixkube's central has code for one such source, Kubernetes objects. That code
reaches into the engine: it sets the wait, holds the paths, writes links and asks the database. A second source would have to copy it, and the engine has room for one wait.

## What exists

| What | Where | Used here |
| --- | --- | --- |
| The plugin and its life | `ServerPlugin`, `LoadedPlugin` in `pynixd/server_plugins.py` | yes. This is its second hook |
| A wait of all collections that delete | `StoreEngine.gc_waits_for`, one text | yes, as a set of texts |
| A hold in memory and as a temporary root | `AskedPaths.note`, `release` | yes |
| A tree of links that equals a list | `sync_links` in `pynixd_nixkube/gc_roots.py` | moves into pynixd |
| Removal of generations before a collection | nixidae/nixidae#2489 | no. It takes roots away, and gets a hook of its own |
| `GcHolds.held`, asked by each collector | [Plugins](plugins.md), not built | replaced by this page, below |

Searched for: root, hold, keep, wait, source, sweep, in the code, the design pages and the issues.

## The setting

```toml
[[server_plugins]]
use = "some_package.roots:Roots"
gc_roots = "my-service"    # this plugin feeds GC roots, and they have this name
```

**The setting says it, and not the plugin.** A plugin that does not import cannot say that it has roots. For SSH keys that is harmless: pynixd serves without them. For roots a
collection would then delete what the plugin names. So `Server` starts one wait for each `gc_roots` of its settings before it opens the store, and no failure of a plugin ends it.

- The name is lower-case letters, digits and hyphens. Two plugins with one name stop the start.
- A plugin that asks for the hook without the setting does not load, and the error names the setting. One that has the setting and does not ask for the hook does not load either.
- A store that pynixd does not manage, or that another process collects (`gc_elsewhere`), has collections that pynixd does not control. There the setting stops the start.
- The wait is that of pynixd alone. Nix on the same store must not collect before pynixd runs: nixkube refuses `min-free` beside the setting.

## The hook

```python
class ServerHooks:
    def gc_roots(self) -> RootSet: ...


class RootSet:
    store_dir: str

    async def replace(self, roots: Mapping[str, Collection[str]]) -> frozenset[str]: ...
    async def missing(self) -> frozenset[str]: ...
```

`replace` takes all roots that count now: a name, such as `<namespace>/<object>`, and full store paths. pynixd keeps each path and its closure. In this order:

1. Hold all paths with new holders, and then let go of those before. An unchanged set keeps its holders, unless a link was refused. A call that is cancelled here lets go of the new holders.
2. End the wait of this source. Collections run again once no source waits.
3. Write the missing links, and remove those that no root names. A path whose new link the disk refuses keeps its old one.

The answer is the names that have a link missing. Those paths are held until pynixd ends, and not longer. A full disk refuses the temporary root too, and then the hold binds the
collections of this pynixd alone. Step 2 does not wait for step 3, because a collection is what makes space. `missing` says which paths of the last `replace`, or of those that it
is asked about, are not in the store. Such a path is held from the moment it comes. The store tells nobody that a path
came, so a plugin that wants to know asks again.

**Rules of `replace`.**

- A name has parts with a `/` between two. A part has 1 to 255 bytes, is not `.` or `..`, and does not start with `=`. The namespace and the name of a Kubernetes object are always good.
  `check_name` is this rule, and `StorePath.canonical_in_store` the one for a path.
- A wrong name or a path that is no store path raises `ValueError`, and nothing changes. It is no person's input: the plugin checks that first, because only it can tell the person. That differs
  from `KeySet`, where a bad entry is left out. A root that is left out in silence is a path that goes.
- An empty mapping is good, and ends the wait. So a plugin passes on only an answer that is complete.
- Calls run one after the other, in the order in which they came.
- The checks and the links run in a thread. Holds go in parts, so many paths do not stop the event loop.
- A hold of a source ends with the source. It is not an answer to a client, which holds its path for 15 minutes more.

**The links** are in `<state>/gcroots/pynixd-plugins/<gc_roots>/<name>/=<hash part>`. The directory `pynixd-plugins` belongs to this code alone. The `=` keeps a name from going through
the link of another one, into the store path behind it. Every 5 minutes pynixd writes again what is not there.

A plugin that somebody takes out of the settings leaves its links. pynixd warns of them at each start, and a person removes the directory. It does not remove them itself: a second pynixd on
the same store can have that plugin.

**A push, and not a question at each collection.** `GcHolds.held` of [Plugins](plugins.md) would be asked by each collector. Then a collection waits for a network, Nix on the same store never
sees the roots, and a path can go between the question and the next one. `pynixd roots` shows a link with its name.

## When something fails

| What fails | Then |
| --- | --- |
| the import, the constructor or `attach` | an error in the log. pynixd serves, and no collection deletes until a start at which the plugin loads |
| `run`, before the first `replace` | the same, and `run` starts again after its pause |
| `run` never answers | the same. With `gc_enabled`, the log says every `gc_interval` which roots pynixd waits for |
| `run`, later | holds and links stay as they are, and collections run |
| the disk, in step 3 | the answer of `replace` names the roots. The next `replace` tries again, and so does the look every 5 minutes |
| the database, in `missing` | the error reaches the plugin |

The disk can fill up while a source never answers. That costs space, and a collection would cost paths that somebody needs. `nix store gc` and `pynixd gc --execute` say which plugins they wait for.
Metrics for each plugin: whether its wait lasts, the number of its paths, and the time of its last `replace`.

**A drain.** The old process runs its plugins until its last client is gone, beside those of the new one. It holds what its plugin names, as a client of it can still ask for a collection.
It writes no links: the two lists can differ, and the links belong to the new process. Its `replace` still says which links are on the disk.

The old process drains only once the new one serves, so for a moment both write. Each can then remove a link of the other. The path stays, as each holds its own in memory and as temporary roots, and
the process that goes on writes the link again within 5 minutes.

## `PynixdGCRoot` on the hook

- `pynixd_nixkube.gc_roots` becomes a `ServerPlugin`. It keeps what knows Kubernetes: the list, the watch, which namespaces count, the check of each path, and the status.
- Central adds it to the `server_plugins` of its settings, with `gc_roots = "kubernetes"`. With no namespaces it asks the API server nothing, and gives an empty answer, which removes the links. A
  plugin of a person cannot have this name.
- Nothing changes in the kind, the option, the reasons, `status.missing`, the order of hold and link, or the environment variable.
- On a store with `gc_elsewhere`, central starts only with no namespaces: its roots would bind no collection.
- `pynixd_gc_roots_waiting` gets the label `plugin`. The other two metrics of nixkube stay.
- An error in the plugin's constructor does not stop central. It serves, and deletes nothing.
- The links move from `gcroots/kubernetes` to the directory above. No release had the old place.

## Refused

- **The hook takes the wait when the plugin asks for it.** A plugin that does not import never asks.
- **A plugin that fails to load stops all collections, whatever it feeds.** A broken source of SSH keys would fill the disk.
- **pynixd removes the links that no setting names.** Two processes with different settings on one store would take each other's roots.
- **The plugin gets the engine.** Then each source writes the order of hold, wait and link itself.
- **A time limit for the wait.** It would delete needed paths at the moment when the source is down.

## Tests

| Level | What |
| --- | --- |
| Engine | two waits: the end of one leaves the other. The message names both |
| Unit, `RootSet` | the order. Changed, unchanged and empty sets. A cancelled call holds nothing more. Two calls at once. A bad name, a bad path. A disk that refuses. A name that is a prefix of another |
| Functional | each way not to load: a client's collection is refused, and a listing works. After `replace` it runs, and keeps the path and its closure. A restart without the setting keeps the path by its link. The setting on a store that is not managed. A drain writes no link |
| Event loop, by hand | 100,000 paths in one `replace`, and their end: no pause over 33 ms (2027-01-02) |
| nixkube | the tests of `gc_roots.py` go on with the same expectations. The cluster guest's phase `gcroots` |
| Planted faults | a failed load ends the wait. One source ends the wait of another. The links come before the end of the wait. A name goes through a link. A refused temporary root is never written again |
