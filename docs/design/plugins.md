# Plugins (design proposal, 2026-12-25)

Not decided. User's direction: provider- and workload-specific code, such as EBS volume tracking, does not belong
in pynixd proper. It may live in the pynixd tree, in a plugin folder that is always included, but behind a plugin
interface, so a plugin for GCP, Azure or Hetzner needs no change in core. Plugins are classes, created at start,
with methods that hook pynixd's actions, and they may run tasks from start to exit. The first user is
"Domicile-optimised AWS builds" (`research/builder-storage.md`).

Three studies read the code for this page: the extension points of today, the hook sites and runtime, and the
Domicile case written as plugins.

## What exists

- **Derivation plugins** (`pynixd_store/builder/plugin.py`) are the one real plugin interface:
  `DerivationPlugin`, optionally `ReclaimingPlugin`, built in (containerfile, impure-cache) or a
  `module:callable` factory. They run on the builder, per build of a derivation that names their feature. They
  have no start, no stop and no task. A provisioning pool accepts the built-in kinds only (`config.py`
  `_builtin_plugins`), because the controller must know a feature before any machine exists.
- **The setting `plugins`** is a list of files that `import_plugin` loads as log filters. Every file is loaded
  under one module name (`pynixd_plugin`), so each load replaces the last; a failed import only warns. dynhetz
  uses the setting.
- **Providers** (EC2, Kubernetes, nomac) are a closed list: a new cloud takes about six edits in core
  (`ProviderName`, a settings field and its validator, the `match` in `instance.py`).
- **The EBS store volume** is core code inside `Ec2Provider` (`converge`, `_store_volume`) and a config
  validator.
- **Scheduler hooks** are single callable slots (`claim`, `launchable`, `single_use`, ...) that `Provisioner`
  overwrites. A second user of a slot would replace the first without a word.
- `pre-build-hook` is parsed and never run. "Custom ranking and dynamic feature providers" are promised in
  `plugins.py` and do not exist.

## Proposal

### A plugin is a class; each hook family is a protocol

```python
class Plugin[O: BaseModel](ABC):
    name: ClassVar[str]  # unique: the namespace of its logs, metrics, state and tables
    options_model: ClassVar[type[BaseModel]]
    api: ClassVar[int] = 1  # core refuses another major

    def __init__(self, options: O, ctx: PluginContext) -> None: ...
    async def start(self, tasks: PluginTasks) -> None: ...  # after the lease and the store; raise: refuse start
    async def stop(self) -> None: ...  # bounded; the database is still open
```

A class implements a hook by defining the methods of its protocol. At start the loader tests each protocol once
and keeps a tuple of implementers per hook (`PluginHooks`). A call site is `if hooks.permits: ...`: with no plugins
that is one attribute load, no allocation, no import and no task. A base class with a no-op method for every hook
would call every plugin on every hot path.

`PluginContext` is a narrow facade, not the server: a logger, metrics, `state_dir` (`<state>/plugins/<name>/`),
`db` (the plugin's own fenced tables), `role` (controller, builder, standalone), the lease epoch, a scheduler handle
(`trigger()` and a read-only queue view) and `holds` (GC roots every collector honours). In-tree plugins use the
context too, so the interface is tested by its first users.

### Hooks

| family | where | contract |
| --- | --- | --- |
| `PlacementFilter`, `PlacementScore`, `PlacementPermit` (reserve, unreserve) | the scheduler pass, `placement.py` | synchronous, in memory, no I/O: the pass has no await between choosing a store and starting the build. `unreserve` always runs, from the `finally` in `_run_worker` |
| `AttemptHook.prepare` | each build attempt, in the worker | async context manager, bounded. Attach a volume here, not in the pass. `RetryElsewhere` or `Fatal` |
| `BuildObserver.on_event` | attempt ended, build finished, outputs in | delivered through a bounded queue, off the build path. Failures get events too, unlike today's `on_built` |
| `FeatureSource.features` | feature reporting | static set; a change calls `scheduler.trigger()` |
| `GcHolds.held` | all four collectors | add holds only; an error or a timeout means that pass deletes nothing |
| `ProvisionerHook` | launch additions, converge, before terminate, spot notice | additions merge in config order; converge returns its next interval |
| `ProviderPlugin` | replaces the `match` in `instance.py` | a provider is a plugin |
| `LogFilter` | structlog processing | replaces today's log-filter files |
| `derivation_plugins()` | the builder half | one package carries both halves |

`PluginTasks` gives three kinds of task: `lifetime`, `singleton` (stops at drain, so the old and the new process
never both act on cloud resources during a handover) and `every(period)`. A crashed task restarts with backoff by
default.

"Holder only" needs no new event: a standby waits for the lease before anything starts, and a lost lease shuts the
server down. Plugins stop between `scheduler.close` and the database close, with their own time limit.

### Configuration and state

```toml
[[plugins]]
use = "pynixd.plugins.aws_cache_volumes:CacheVolumes"   # module:Class; built-ins by short name
required = true                                          # false: a failed start disables it, health says degraded
options = { idle_days = 14, iops_attached = 6000 }       # validated by CacheVolumes.options_model, extra forbidden
```

- Two stages: a spec with the plugin's options as its own JSON, then the class's model, at settings load, so a
  standby refuses a bad config too.
- The key is `plugins`. Today's log-filter files under that key become plugins with the `LogFilter` hook. This
  breaks the old setting on purpose (User, 2026-12-25: hardly anyone uses it); dynhetz's config changes with it.
- Pools name plugins the same way for their builders, and the join ticket gets a version field.
- Tables: `PynixdPlugin<Name>*`, versioned in their own table, created inside the core migration before the fence
  trigger is applied. A table created later gets no fence trigger, and a deposed holder could still write it.
- Plugins run in config order. Any veto wins. Two plugins that add the same key (a tag, a feature) are a start
  error. No priority numbers.

## Stays in core

What more than one plugin or cloud needs:

- A generic **resource with capacity** in the scheduler: a build that names a held key waits, with a rising
  generation as a fencing token. A waiting build must count neither as "no candidate" nor as "held by pressure",
  or the provisioner launches a machine that only waits.
- **Locations**: opaque strings, most specific first (`store:<id>`, `ec2:eu-north-1a`), in ranking, `Want` and
  `Provider.launch`. Neither `Want` nor `Machine` has one today.
- **A grant sent with each build and a report sent back with its result** (the first half: [the terms of a build](build-terms.md)), so a controller half can pass its
  builder half what to mount, and learn how full it is. `PluginBuild` today carries the derivation, the build user
  and `on_host` only.
- Plugin state with compare-and-set in the store database, the task runner, an idle guard, deferred optimise, and
  the HA store member with its lease.

## The Domicile case as plugins

Controller half (holds the cloud credentials):

1. `claims(drv)` at enqueue maps the cache key to a core resource of capacity 1.
2. Placement prefers the location that holds the key's volume.
3. `prepare` creates or attaches the volume, raises its IOPS within four modifications per 24 hours (counted from
   AWS, so a takeover cannot spend the budget twice), and grows it from the last report.
4. The volume stays attached while its builder lives; the lease fences one build. A second build of the key on
   that builder costs no cloud call.
5. When the builder leaves, `before_terminate` lowers IOPS, detaches and records "last detached".
6. An `every` task deletes volumes not attached for N days, after taking the key's lease. An unknown "last
   detached" counts as now.

All cloud work converges desired state from the plugin's rows, so crash and HA recovery run the normal path.
Builder half: mount, `mkfs`, `xfs_growfs`, unmount after each build, and the free-space report.

The same walk on Hetzner volumes needs no new hook: no IOPS dial, no snapshots and no spot make those steps empty,
and a miss of the location builds cold.

## Pitfalls

- A lease freed before the builder unmounted lets the next build attach a busy volume. The lease ends after the
  builder half reports the unmount.
- A hook that hangs inside a shielded close blocks shutdown: every stop has a time limit.
- A trusted client can make a build that names a new key, and so a new paid volume: keys need an allowlist or a
  quota.
- Placement hooks that do I/O stall every build: the contract forbids it, and the in-tree plugins run under the
  loop audit in tests.
- Plugin rows across upgrades and handover: plugin schemas are versioned, and singleton tasks stop at drain.

## Migration

1. The interface, `PluginHooks`, the task runner and plugin state, with no plugin: prove the default path unchanged.
2. Chain the scheduler slots through the hooks; the provisioner becomes their first user.
3. Providers behind `ProviderPlugin`; old provider keys as aliases. Log filters move to `LogFilter`, with no
   alias.
4. Move the EBS store volume unchanged into the plugin folder.
5. The core resource, locations, and the grant and report; then the AWS cache-volume plugin.

## Open questions

1. Providers as plugins: recommended yes.
2. A plugin that fails to start stops pynixd by default (`required = true`): recommended yes.
3. Plugins reach only the context object, in-tree ones too: recommended yes.
4. The per-key lease cluster-wide or per pool: recommended cluster-wide.
5. Retire `store_volume` or move it: recommended move it unchanged now, retire it after the per-key volumes are
   measured.
6. How an external plugin's builder half reaches a provisioned builder: in the installer bundle, or a closure the
   ticket names.
