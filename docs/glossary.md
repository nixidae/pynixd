# Glossary

The words that the code and the design pages of pynixd use. A change that brings
a new one adds it here.

## Foundational Nix Concepts

### Expression
The high-level code written in the Nix language (typically in `.nix` files). Expressions are evaluated to produce Derivations.

### Derivation (.drv)
A low-level build recipe. It is a static representation of a build task, containing paths to all required inputs (sources and other derivations), the builder script, and the intended output names.

### StorePath
A unique, immutable path within the Nix store (e.g., `/nix/store/z12...-hello-2.12`). The hash in the path comes from the derivation that makes the item, or from the content for a content-addressed path.

### NAR (Nix Archive)
The serialization format Nix uses to represent a file system object (file, directory, or symlink) as a single byte stream. It is used for transferring paths between stores.

### Hash
Nix primarily uses SHA-256 hashes to identify store paths and ensure the integrity of the store's contents.

## pynixd Core Concepts

### Store
A polymorphic representation of a Nix store. `pynixd` can interact with local stores, remote SSH stores, S3 buckets, etc., using a unified interface.

### Wire Store, Native Store, Wire Adapter
Two kinds of `Store`, by the direction of their answers (`docs/design/store-interface.md`). A wire store (`DaemonStore`, `EngineStore` with `BucketStore` and `LocalEngineStore`) answers a request in `execute`, and `Store`'s plain methods (`is_valid_path`, `query_path_info`, ...) build the request and ask `execute`. A native store (`BinaryCacheStore`, `LocalStoreSubstituter`) overrides the plain methods, and its `execute` is the wire adapter (`pynixd/store/wire_adapter.py`): it maps each request to the plain method that the store overrides, and refuses every other request.

### S3 Bucket
The transport to one S3 bucket, with no store rules (`pynixd/store/s3_bucket.py`): SigV4 signatures, one write at a time to each object, multipart uploads from a byte `Source`, HEAD, DELETE and `ListObjectsV2`. A store holds one; `S3BinaryCacheStore` is the first.

### Stage and Publish
The two steps of a write to a binary cache (`BinaryCacheStore`, `pynixd/store/binary_cache.py`). `stage` puts the NAR object; `publish` puts the narinfo, which is the commit: a client sees the path only after it. NARs stage in parallel, and narinfos publish references first. `add_to_store` does both, so a transfer can end in a cache. The S3 bucket, a `file://` directory and the GitHub Actions cache are the transports.

### Stream Check
The checks of an added path made from its NAR's bytes, with no file on disk (`NarCheck`, `pynixd-store/src/pynixd_store/nar_check.py`): the NAR grammar, the NAR hash and size, and the content address. It refuses in the same words as the on-disk add. `CheckedSource` puts it in front of an upload, so a refused NAR never reaches the commit. `check_source` reads and checks a stream with nothing written. `NarParser` (`nar_parse.py`) is the grammar under it and under `restore_path`.

### Drv Reader
Where registration finds a `.drv` and its input drvs (`register.DrvReader`): `on_disk` reads the store's files, and `with_added` takes the bytes of drvs that the same add carries, such as a stream check's `NarChecked.drv`.

### Path Locks
Locks per store path held in the process (`PathLocks`, `pynixd-store/src/pynixd_store/path_locks.py`), for a store with no `<path>.lock` file to `flock`. They are enough only while one process writes the store.

### Bucket Store
A local store whose NARs and narinfos are in a binary cache, with no file on this machine (`LocalSocketStoreSpec.bucket`, `BucketContent` in `pynixd-store/src/pynixd_store/bucket_content.py`). The store database is the authority: `PynixdBucketNar` names each path's NAR object, so a read takes no narinfo request. Two paths with one NAR share one object, which goes with its last path. The bucket is a cache any Nix reads, signed by the store's key. One store database owns a bucket: during a hand-over two pynixd write it, under locks that the database gives both (`SharedLocks`). pynixd serves it as `BucketStore` (`pynixd/store/bucket_store.py`), an `EngineStore` with no daemon; `local_store_for` builds it from the spec.

### Bucket Id
The id that ties a bucket store's database to its bucket (`BucketContent.claim`, nixidae/nixidae#1923). The bucket's object `pynixd-store-id` and the table `PynixdBucketId` hold the same id. At start, before any write or delete, pynixd refuses a bucket whose object is missing or holds another id (`ForeignBucket`), and a bucket that cannot answer. A database with no id adopts its bucket. During a hand-over the database decides the id.

### Watermarks
Two fractions that bound a store under pressure. Over the high one (`gc_high_watermark`) the collector starts, and at the low one (the store's `gc_target_usage`) it stops. They are fractions of what `store_usage` (`pynixd/gc.py`) reads: the file system that holds the store, or the `bucket_capacity` of a bucket store. A bucket reports no size, so its usage is the catalog's sum of object sizes, plus what a listing finds that no path names (`BucketMeter`, `pynixd-store/src/pynixd_store/bucket_gc.py`).

### Root Group
The roots an operator removes together: a profile's generations, the `result` links, the running processes (`link_group` and `label_roots` in `pynixd-store/src/pynixd_store/root_labels.py`). `pynixd roots` counts exclusive storage per group, because roots that share their paths each keep little alone. The processes of one session under one cgroup unit are one root.

### Content
The part of a `StoreEngine` that says where a store's bytes are (`Content`, `pynixd-store/src/pynixd_store/content.py`). The engine runs Nix's algorithms (add, register, collect, verify) and calls its content for the bytes: put, read, remove, hash, keep a build log. `DiskContent` keeps a tree in the store directory; `OverlayContent` (`overlay.py`) keeps the upper layer of an OverlayFS mount; `BucketContent` keeps NAR objects in a binary cache and keeps no file on this machine (`keeps_files` is false).

### Lower
The part of a `StoreEngine` for a read-only store under it, as Nix's `LocalOverlayStore` holds `lowerStore` (`Lower`, `pynixd-store/src/pynixd_store/lower.py`). It has two kinds: an overlay's lower store, and a build pod's farm. The engine consults it for validity (a miss copies the lower closure up), files, delete and realisations.

### Database Slot, Episode
A slot is the right to use one of the connections that read a store database (`DatabaseSlots`, `pynixd-store/src/pynixd_store/db_slots.py`). The writes have one slot and one connection of their own. An episode is the time from the first caller that finds no free slot until nobody waits. An episode with a long wait logs `db_slots_waited_for`, which names who had the slots.

### Coalesced Read
One query that answers every caller who asked before it began (`CoalescedReads`, `pynixd-store/src/pynixd_store/coalesce.py`). The first caller leads: it reads for the others of its batch, and nobody waits for the read of another without a limit. `NixTables` reads validity and realisations so: the goals of a large build then use one database slot for each kind of read, not one for each goal, and clients find a free slot.

### Framed Dump
A dump that a store with no files takes as a NAR (`pynixd-store/src/pynixd_store/framed_dump.py`). The engine spools and hashes the dump. A flat or text dump is one file, so its NAR is the dump inside a regular file's framing; a NAR dump is its own NAR. The engine then adds that NAR as any other add. A disk store writes the dump as a tree instead (`add.add_dump`).

### DAG (Directed Acyclic Graph)
The dependency graph of derivations. The goals (`pynixd/goals/`) keep its order: they queue a build when its inputs are in the store. The scheduler does not read the graph, and can place every build in the queue.

### Content-Addressed (CA) Derivation
A derivation where the output path is determined by the hash of the *actual produced content* rather than the derivation's inputs. This allows for "early cutoff" optimizations.

### Realisation
The concrete mapping between a derivation output and its final `StorePath`. For CA derivations, this mapping is only known after the build is complete.

### Deferred Output
Nix's word for an output whose path is not known before its inputs are built, because an input is content-addressed. `resolve_derivation` (`pynixd/goals/resolution.py`) computes the path once the inputs are realised. A *deferred path* is something else: see the next entry.

### Deferred Path
A path that a build needs and that the local store does not hold (`DeferredPath`, `pynixd/deferred.py`). Only a derivation that the local store can never build has such inputs. A *deferred input* is at a substituter (`docs/design/deferred-inputs.md`). An output that a build left on its builder is there (`docs/design/deferred-outputs.md`), and `OutputHolds` (`pynixd/output_holds.py`) roots it until the request ends, or until its connection to the builder breaks. *Staging* (`pynixd/staging.py`) is the step of a run that brings into the local store the ones that the target lacks. `--fallback` turns both off.

### External Builder
A program in Nix's `external-builders` setting that runs the builds of the systems it lists. Nix, or pynixd's own builder, prepares the build as for an unsandboxed one, writes `build.json` in the build's top directory, and runs the program with that file as its last argument. The program prints a line that starts with `\2` when its set-up is done. `external_builder` in `pynixd_store/builder/local.py` selects it, before the platform check.

### Build Site
Where the sandbox helper of a local build runs: `HostSite` on the host's kernel, `VmSite` in a libkrun microVM, `DarwinVmSite` in a macOS guest, or `SiblingSite` and `RunnerSite` in a Kubernetes pod. The local builder prepares each build the same way and asks its site for what differs: the recursive builder's socket, the helper's command, how the helper reports its end, and how the build's use of the machine is measured. `choose_site` in `pynixd_store/builder/site.py` picks the site, and says why a build stays on the host.

### Derivation Plugin
Deployment code that owns one system feature and changes how pynixd's sandbox builds a derivation that requires it (`pynixd_store/builder/plugin.py`, nixidae/nixidae#1918). It can refuse the build, give the sandbox the network or drop the syscall filter (`SandboxShape`), and add binds and variables for the length of the build (`prepare`). The derivation does not change, so a store without the plugin refuses it as a missing system feature. The store's `derivation_plugins` setting loads them; one plugin owns a feature. A build has one of them, and any number of the kind **`extra`** beside it (`builder/extra.py`), which only adds directories and variables from the settings and has the feature `extra-NAME`.

### Server Plugin
A class from outside that feeds the whole server (`ServerPlugin`, `pynixd/server_plugins.py`, nixidae/nixidae#2509), which the setting `server_plugins` names. It gets `ServerHooks` at the start, and takes the hooks that it feeds. pynixd runs its `run` again when it ends, and works without it when it does not load. It has nothing to do with a derivation plugin.

### Key Source
A server plugin that names SSH keys with a `KeySet` (`pynixd/ssh_key_sources.py`). Each `replace` gives all its keys. They are those of untrusted users, a key file goes before them, and pynixd ends the connections of a key that no source names any more. The design: `docs/design/ssh-key-sources.md`.

### GC Root Source
A server plugin that names store paths with a `RootSet` (`pynixd/gc_root_sources.py`), and whose setting has `gc_roots`. Each `replace` gives all its roots. No collection deletes before the first one, also when the plugin does not load. pynixd links them under `gcroots/pynixd-plugins`. The design: `docs/design/gc-root-sources.md`.

### Plugin State
What a derivation plugin keeps between builds, such as an engine's layer cache (nixidae/nixidae#1946). A `ReclaimingPlugin` lists it in pieces, each with the time a build last used it and its file system. The collector deletes pieces after the store paths in the same pass, by the same rules (`plan_plugin_state`): `gc_max_age` without a target, oldest first under pressure with one. A piece that a build uses stays.

### Containerfile Build
A derivation that runs a container engine in pynixd's sandbox and writes the image to `$out` as an OCI image layout (`docs/design/containerfile.md`, nixidae/nixidae#1944). It requires `containerfile`, the feature of the `containerfile` derivation plugin, and `uid-range`. Its output path names its inputs, not the image.

### Zygote
The process that forks the sandbox helper of each build on a Linux host (`pynixd_store/builder/zygote.py`). One per store, started by the store's first build. It holds the helper's imports and runs no thread and no event loop, so its fork is safe; pynixd has threads and never forks itself. It dies with pynixd, and each helper dies with it.

### Experiment
A store spec field that turns on what pynixd does beyond its default, such as `read_only` or `build_vm`. Its annotation carries an `Experiment` (`pynixd/experiments.py`), which names the default it replaces, its issue and its tests. `pynixd state` lists the experiments each store has turned on.

### Store Mode
How a local store runs. A spec names one of two cells (`LocalSocketStoreSpec.owned`): a store pynixd manages, with no daemon, and any other store, a relay to its daemon. A store at `/` with no `managed` names neither, and pynixd does not start on it (`LocalSocketStoreSpec.undecided`). The storage is `live`, `read-only` or `immutable` (`Storage` in `pynixd/store_mode.py`, `LocalSocketStoreSpec.storage`). An engine store's host is a `NoDaemonStore` (`pynixd/store/no_daemon.py`): the store's facts, read from Nix and nix.conf, and a refusal for each operation that needs a daemon. `local_store_for` (`pynixd/store/served.py`) builds the store pynixd serves: a `BucketStore` for a bucket, else a `LocalEngineStore` (`pynixd/store/local_engine_store.py`). A relay is a `LocalStore` (`pynixd/store/local_daemon.py`).

### Scheduled Store
What the scheduler reads of a store it places builds on: what it builds, its host's pressure, its build limit and its health (`ScheduledStore`, `pynixd/store/scheduled.py`). `DaemonStore` adds the wire to a Nix daemon: pools, probes and reconnect. `LocalHost` (`pynixd/store/local_host.py`) adds what a store on this machine knows: nix.conf, the machine's samples and the derivation files. `LocalStore` is both, and `NoDaemonStore` is a `LocalHost` alone.

### Managed Daemon
`ManagedDaemon` (`tests/_conftest/managed_daemon.py`) is a `nix daemon` a test runs over a test store, as the reference pynixd's answers are compared with: the spawn, the socket probe, the output forwarder and the stop. pynixd runs no daemon: a relay talks to one someone else runs.

### Engine Writes, Relay Writes
Who writes a store (`pynixd/write_router.py`). `EngineWrites` writes on an engine store's `StoreEngine`, and refuses a write the engine cannot take, as Nix refuses it. `RelayWrites` sends each write to a relay's Nix daemon, which checks the signatures, and roots each path it adds for the session. `write_router(store)` (`pynixd/store/engine_store.py`) gives a writer the one its store has; no write falls through from the engine to a daemon.

### Instance State
pynixd's records of itself, not of a store: what each build cost (`BuildObservation`), which machines the provisioner started, and what each builder that dials in can build (`PynixdBuilderPlatform`). `pynixd_store/instance_state.py`; the server keeps it on `ctx.instance_state`. A store pynixd manages holds the records in its store database; a relay's records go in pynixd's own file, `InstanceDB` (`PynixdSettings.instance_db`, `/var/lib/pynixd/instance.sqlite`). No store owns them (`docs/design/store-architecture.md`, "Data owners").

### StoreService, Goals, Forward
What a front serves: a store, and what builds for it (`pynixd/service.py`, `docs/design/store-architecture.md`, "StoreService"). `Goals` is Nix's `Worker`: pynixd's goals, one `GoalEngine` for each request. `Forward` sends the builds to a daemon that builds into another store, with the derivations copied there first and the outputs copied back: a build pod's nested builds go to central this way (nixidae/nixidae#1560). What builds is configuration, not an ability of the store.

### Signer
The instance's `secret-key-files` (`pynixd/signer.py`): it signs what a configured builder built, once pynixd pulled it, and what an admin adds with `sign_added_paths`. The server keeps it on `ctx.signer`. No store has a "sign with your own keys" method; a store only takes signatures (`SignatureStore.add_signatures`).

### Provisioner, Pool, Instance
The provisioner starts builders at a cloud provider while builds wait for a store, and ends them when they are idle (`pynixd/provisioning/`, nixidae/nixidae#1198). A pool is one kind of machine it starts: its systems, its features, how many at most, and how many builds each takes. An instance is one machine of a pool. It is pending until its builder registers over reverse SSH, then running. `pynixd/provisioning/decide.py` holds the rules for what to launch and what to end.

### Steering (`pynixd-pool://`)
A trusted client names a pool with a `pynixd-pool://NAME` line in its `builders` (`pynixd/session_builders.py`). Its builds then run only on that pool's machines and on the local store, and the pool's `mandatory_features` no longer keep them off: naming the pool asks for it. A build that waits for such a pool counts as demand for it. `Pool.builds` is the one rule for both launch and placement (`demand.launchable`). An unknown name fails the build, and an untrusted client's `builders` is dropped, as Nix drops it.

With the option `pynixd-pool-only`, the local store takes none of them either: the build is **not here** (`QueuedBuild.not_here`), and waits for a machine (`QueuedBuild.only_rented`). When several requests hold one build, each has its own wish (`Reach`, `pynixd/reach.py`), and the build is not here only while all of them say so (`QueuedBuild.settle`).

### Route, Rule, NEL
A **rule** is in a file of the host (`rules.files`, `pynixd/host_rules.py`) or in a trusted client's `pynixd-rule` (second name: `pynixd-route`): a function that gets facts (`Facts`: the derivation, and the client that waits) and answers with a **route** (`Route`), the place that must build it, or nothing. A place is a pool with those that come after it, or builders of the settings. Beside the place, or without one, it can hold **limits** (`Limits`): Nix's `cores`, `timeout` and `max-silent-time` for this build alone, which `limited` (`pynixd/session_options.py`) puts into the options that the build runs with, and `memory`, which is one of the [terms](#terms-of-a-build). `EnsureDerivedPathGoal._ask_for_a_route` asks it when a derivation must be built, before its inputs are, and once for each `.drv` of a request (`RequestRule`, `pynixd/routes.py`). It asks the files in their order and then the client's rule, and the last one that names a place decides (`GoalEngine.planned_route`). pynixd reads a file only when nobody else can change it (`pynixd/trusted_file.py`). An answer can also hold **labels**: names with values that the rules after it get as an argument, and nobody else. A route becomes a `Reach` (`Scheduler.routed`). A build that names several pools counts against the first of them that has a machine for it (`assigned`, `pynixd/provisioning/decide.py`). pynixd knows no language: `rules.plugin` names the plugin that opens a rule, a class (`RulePlugin`). **NEL**, the Nix Expression Language (`pynixd-nel/`), is the plugin for Nix, on huggorm. For a user: `docs/guides/build-routes.md`, and `docs/rules.md` for each fact and each key of the answer. The design: `docs/design/build-routes.md`, and `docs/design/rules.md` for what comes next.

An `ssh-ng://` client sends no `SetOptions`, so it names the pool on its SSH command instead: `?remote-program=nix-daemon%20--option%20pynixd-pool%20NAME` (`pynixd/command_options.py`). The SSH server reads only `pynixd-` settings there, and warns the client of every other one. `ssh-ng://localhost` (that authority exactly) runs `remote-program` locally with no ssh (`fakeSSH`, `ssh.cc:82`), so it never reaches pynixd's SSH server: use `user@host` or an address.

### Terms of a build
What a build must get from its builder and its derivation does not say (`Terms`, `pynixd/terms.py`): a memory limit, which a rule sets with `limits.memory`, a derivation plugin, from `sandbox.plugins`, or a [saved tree with a name](#saved-tree), from `sandbox.tree`. They travel in an operation of their own, `BuildWithTerms`, a `BuildDerivation` with one more field, for administrators only. Each term needs a feature of the builder: `pynixd-memory-limit`, `pynixd-rule-plugins` and the feature of the plugin, or `pynixd-tree-names`. So `effective_required_features` reads the request and not the derivation alone. A builder that cannot hold a term is no candidate, and the build never runs without it. With `rules.sign_plugin_outputs = false`, pynixd does not answer for an output that a plugin of a rule can have changed (`vouched_for`, and the rows of `UnvouchedPaths`). The design: `docs/design/build-terms.md`.

### Pool store
The Nix store below `store/` in the bucket of a pool, which all its machines write and manage (`bucket.catalog`, `pynixd/pool_store_writer.py`). Its *catalog* is a PostgreSQL that has Nix's tables and the last use of each path (`SharedCatalog`). Readers see a plain binary cache and need no database. Not `results/` beside it, which only a rule of the bucket cleans. The design: `docs/design/shared-pool-store.md`.

### Saved tree
What the plugin `impure-cache` keeps of a build for the next one, in a bucket when its setting `bucket` names one (`pynixd_store/builder/tree_bucket.py`). It belongs to an `impureCacheKey` and has a name, `main` when no rule says another one (`SavedTree`). `tree.json` beside a tree on a machine (`Mark`) says what the bucket had for the name when the tree was put there. The designs: `docs/design/cache-in-a-bucket.md` and `docs/design/named-trees.md`.

### Guest
A build that runs on a machine which another client's rule rented, although it lacks a feature that the pool requires (`QueuedBuild.guest`, `pynixd/sharing.py`). It starts no machine, gives way to builds with a route, and does not renew the machine's idle time. `pool.share = false` in the route keeps guests, and all other builds, off.

### `set-options-by-name`
A handshake feature of huggorm's Nix (`huggorm/nix/patches/nix-set-options-by-name.patch`). A client that names it sends every overridden setting by name in `SetOptions`, the header ones included, plus its unregistered `pynixd-` settings; over ssh-ng it sends `SetOptions` only when the daemon names it too. So `pynix --store ssh-ng://host --option pynixd-pool NAME` steers. `pynixd/session_options.py` decides what a session keeps: `pynixd-` names on every transport, and from a remote client by name only the settings in `remote_settings`, over the daemon's own header (`DaemonHeader`).

### Join ticket
The user data a provisioner gives a machine it launches (`JoinTicket`, `pynixd/provisioning/ticket.py`): a one-time token, the acceptor's address and public key, and the pool's features, slots, derivation plugins, `deferred_optimise`, `only_no_chroot` and the controller's `enforce_sandbox`, which the installer writes into the builder's configuration. The builder sends the token in its reverse registration, and the acceptor admits it under its instance's store id. The token admits one registration; a builder that leaves cannot come back, and its machine ends.

### `unsandboxed`
The feature of a pool with `allow_no_chroot` (nixidae/nixidae#2360). A build that requires it runs outside Nix's sandbox on a machine of its own, and pynixd does not answer for its outputs: `vouched_for` in `pynixd/system_features.py` is the one rule, and signing, the post-build hook, deferred outputs and the pull all read it. The machine's store has `only_no_chroot`, and refuses every derivation without `__noChroot`. pynixd keeps the name for itself: it signs no output of a derivation that requires it, and runs no hook on it, also without such a pool. So do not use it as a label of your own.

### Boot time, idle limit, lease
An instance's boot time is the time from its launch to its registration, as the provisioner measures it. Its idle limit is how long it may run no build before the provisioner ends it: its boot time, but at least the pool's `idle_seconds` and at most its `idle_max_seconds`, because a second launch costs that boot again. An instance that holds an output for a request that still runs is not idle (`OutputHolds`). The lease (`Lease`, `pynixd/provisioning/ticket.py`) carries both, and how long the provisioner waits for the housekeeping, to the builder at registration, as the `pynixd-lease` command over the reverse SSH connection. The builder writes it for its idle guard, which then ends the machine a margin after the provisioner would.

### Housekeeping
What a rented machine does for its pool after its builds: it writes large results and inputs into the bucket (`pynixd/housekeeping.py`), and with a catalog it manages [the pool store](#pool-store). It starts 5 seconds after the last build and goes aside for a new one, so no build waits for it. The machine's health samples say `working` or `done`, and the provisioner keeps the machine until it is done, for at most the pool's `housekeeping_seconds` (`Held.works_until`). `docs/design/shared-pool-store.md`.

### End notice
What the provider of a rented machine says before it takes the machine back: on EC2 two minutes before, in the metadata service of the machine, which reads it every 2 seconds (`pynixd/end_notice.py`). The machine passes it on in each health sample (`ends_in`), and starts its uploads at once. The provisioner gives the machine no new build, and brings here the outputs that only it holds. `docs/design/end-notice.md`.

### Idle guard
The program on a builder that ends it when its controller does not (`nix/installer/idle_guard.py`). A systemd timer runs it each minute, and it powers the machine off after a quiet spell. In a GitHub Actions job it ends the job instead. A builder is quiet when no build process runs, its pynixd serves no operation, no session holds a temporary root, and the store database does not change. An operation that only watches the machine, such as the controller's health stream, does not count (`watching` in `pynixd state --section clients`). Before a lease arrives, the limit is the template's `idle_poweroff`, or `idle_seconds` for GitHub Actions.

### Store volume
An EBS volume that keeps the whole `/nix` of an EC2 template from one builder to the next (`store_volume`, `docs/design/remembered-store.md`). One builder at a time has it. `Provider.converge` attaches it: a step of the provisioner that brings a machine to what its launch asked for, once the machine runs. A builder on a store volume runs `pynixd-spot-notice`, which powers the machine off at the interruption notice of EC2.

### Claim
A pool with a `claim_weight` claims each build its history expects to run at least that many boots of the pool's machine (`claiming_pool`, `pynixd/provisioning/decide.py`; nixidae/nixidae#1736). Placement then keeps a claimed build off every store outside the pool: it runs on a running machine of the pool, or it waits and so launches one. A boot is the last measured one, else the pool's `boot_seconds`. A short build, or one of unknown length, is not claimed and goes where the ranking sends it, a running machine of the pool included. A pool in a launch's back-off, or one whose builds and claims fill every slot of `max_instances`, claims nothing; the back-off runs a pass, so a build that waited for a failed launch goes elsewhere at once. A pool also claims any build, short or not, while one of its registered machines ranks for the build and has a free slot (nixidae/nixidae#1740): a machine the pool pays for takes work before the stores outside it, and no build waits for a boot this way.

### Backlog
The builds a pool's machines would take: queued builds no store took yet, and builds ahead of the queue (`backlogs`, `pynixd/provisioning/demand.py`; nixidae/nixidae#1740). A build is ahead from the moment its goal knows it must build until it reaches the queue: the goal waits for its inputs meanwhile, and `Scheduler.ahead` holds it once however many requests wait for it. A pool with a `claim_weight` launches the machines its backlog pays for (`backlog_machines`): each must get `claim_weight` boots of work, spread over its slots and the slots of the stores outside the pool. A build with no history counts the pool's `unknown_build_seconds`. A machine the backlog pays for is not ended as idle.

### Hand-over, drain, session move
On a reload, `pynixd handover` takes the running process's listeners over the control socket and starts a successor with them (`pynixd/handover.py`). The old process then drains: it accepts nothing, serves its sessions and running builds, and exits when none is left. The successor runs each build that has not started and that it can take, as a builder of the old process (the hand-off, docs/design/handover-queue.md). The old process gives each idle Unix session to the successor (a session move): the client socket and the session's temporary-roots file go over `SCM_RIGHTS`, with the handshake and `SetOptions` state (`SessionState`). The client keeps its connection and does not notice. docs/design/upgrade-handover.md.

### Unreachable store
A store that no new connection reaches: the connect, the SSH login or the daemon handshake fails, so no request arrives there (`StoreUnreachable`). A build does not count this as an attempt on the store. The store's circuit breaker counts it once, whether a build or a transfer dialled, and the build waits for the store up to its `unreachable_wait` (600 s), then fails it for that build. A connection lost during a request is a failed attempt. tests.builder-takeover, nixidae/nixidae#1901.

### Silent store
A store that finishes a handshake and answers no read of its database within `read_timeout` (300 s), or sends no byte for as long in the middle of a download (`SilenceWatch`, part K). The circuit breaker counts it apart from connections (`ScheduledStore.record_silence`), at most once in each `read_timeout`, and only a read that completes clears it. docs/design/liveness.md, part D.

### Beat
A log message that a pynixd sends another pynixd each minute while it works on a build for it (`BUILD_BEAT`, `pynixd/build_beat.py`, the feature `pynixd-build-beat-1`). The decoder of the log stream drops it, so no Nix client and no build log gets one. After a first beat, 180 s with no byte say that the work stopped. docs/design/liveness.md, part A.

### Cut
The end that pynixd gives a pooled connection on which its store fell silent (`Connection.cut`, `pynixd/store/silence.py`). What waits there ends as on a connection that broke. A download is cut after 300 s with no progress. Everything else may wait for a lock of the store, so it is cut only when the store takes no new session. docs/design/liveness.md, part K.

### Output check
The question to a builder whose build fell silent, over a new session: does it hold every output (`outputs_on`, `pynixd/builders.py`)? If so, the build ended there and its answer got lost, and pynixd takes the outputs as `ALREADY_VALID`. If not, and the builder names the beat, the build is lost there (`BuildLost`): one failed attempt. docs/design/liveness.md, part B.

### Lease
The right of one instance to write a store database that several instances share (HA, `pynixd_store/lease.py`). One row in that PostgreSQL database names the holder and its epoch; the server's clock judges expiry. The holder renews it, and stops at its local deadline, which comes before the server's expiry; a standby takes it `grace` after the expiry, or at once after a release. Each write transaction reads the epoch, and a trigger on every table refuses a write outside such a transaction (the fence). A bucket store puts the epoch in each new NAR key. A standby opens no store and answers `/readyz` with 503; a lost lease ends the process with status 75. docs/design/upgrade-handover.md, "The lease".

### Delta transfer
A path sent between two pynixd stores as its manifest and the files the receiver lacks, in place of its NAR (`docs/design/delta-transfer.md`, nixidae/nixidae#1976). The sink is the store that receives (`delta_sink`, `Store.takes_deltas`); the source is the store that serves a pull (`delta_source`, `Store.gives_deltas`). Both need `auto-optimise-store`, and pynixd names the ops in the handshake only then, and only to an administrator; Nix names none, so it keeps the NAR route. A push is `QueryDeltaMissing` then `AddDeltaFiles`; a pull is `QueryDeltaManifest` then `ReadDeltaFiles` (`pynixd/daemon_extensions/delta.py`). Only a path with a NAR of at least 64 MiB goes this way. The manifest and the files are zstd frames with a peer that names `pynixd-delta-zstd`. A delta that fails falls back to the NAR.

### Fixed-input fetch
A builder that builds a large fixed-output input from its derivation, so it downloads the input from upstream and pynixd does not send it (`pynixd/input_fetch.py`, `docs/design/fixed-input-fetch.md`). The setting `fetch_fixed_inputs_from` of a store or a pool turns it on, and gives the smallest size.

### Output times
How long each step between the builder's end and the build's answer took (`OutputTimes`, `nix_daemon_protocol/build_resources.py`). A pynixd builder sends them to a peer that names `pynixd-output-times-1`. They are on the `attempt` span and in the log line `output_times`.

### Open delta
A delta's tree with its hits linked, in a locked temporary directory of the store (`pynixd_store/open_delta.py`). The receiving session holds it between the query and the files, with no path lock; the add moves it into its stage, and the session's end removes what is left.

### Manifest, digest
A manifest (`pynixd_store/manifest.py`) holds everything a path's NAR holds except file contents: each node in NAR order, and for each regular file its digest. A digest is the SHA-256 of the file's own one-file NAR, which is also the file's name in `.links`, so a store that holds the digest holds the file. The source names most files from the `.links` index and hashes the rest.

### Hit, miss, position
A hit is a file of a manifest whose digest the receiver's `.links` holds: the stage hard-links it, and the link pins the content against the collector. A miss is a file the receiver must be sent. A position is an index into a manifest's items; a peer names a missing file by the position of the first file with its digest, and the source maps it with a scan alone.

### Resolution
The step between the inputs of a derivation and its build, Nix's `Derivation::tryResolve`. It puts the real path of each input in place of its placeholder. In `pynixd`:
- `resolve_derivation` (`pynixd/goals/resolution.py`) makes the resolved derivation once the input goals have ended.
- `EnsureDerivedPathGoal` builds a derivation that another build makes. It realises the outer path first, then the derivation in it, as Nix's `DerivationTrampolineGoal`.

## pynixd Architecture

### Python GC Liveness
`RootsTracker` reads stable roots, temporary roots, and process roots, then resolves their reference closure through the store database.
The collector (`pynixd/gc.py`) refreshes this state before it plans.
The plan orders the paths with referrers first.
The engine then deletes them in one collection (`PolicyGcStore.delete_dead`).
That collection reads the roots again under the big lock, so a root made after the plan keeps its path.

### GC Roots Socket
The socket at `<state>/gc-socket/socket` that a collector serves while it holds the big lock.
A process that adds a temporary root during the collection cannot write it where the collector already read.
It sends the path to the socket and waits for one byte.
The engine serves it while it answers CollectGarbage (`pynixd_store.collect.RootsServer`).

### Root Writer (`RootWriter`)
The thread that does every file operation of one store's temporary roots: the roots files, `gc.lock` and the GC roots socket.
A session queues a job and awaits its outcome; the thread writes every file's queued roots with one write and wakes the loop once per pass.
A local store runs one (`LocalHost.root_writer`), and its engine shares it.
So a slow or frozen filesystem stalls only the sessions of that store, never the event loop (`pynixd_store.temp_roots`).

### Pending Path
The path the collector deletes at this moment, by hash part.
The roots socket holds its answer to a client that roots that path until the deletion ends.
So no client re-creates a path while the collector deletes it.

### Three-Tier Execution
The pattern used to separate protocol IO from logic:
1. **Server Dispatch** (`Handler.handle`): decodes an operation from the client wire. An operation with no handler goes to `DaemonProxy.execute`.
2. **Logic Hook** (`Store.execute`): the store's own answer to an operation, or the way to one.
3. **Transport** (`Store.call`): sends the operation to the store's daemon over the wire protocol.

### Daemon Protocol Package
The reusable `nix_daemon_protocol` Python package. It contains the standard
Nix daemon wire codecs and protocol value models, but no daemon scheduling,
authentication, client forwarding, or pynixd-private operation definitions.
Those runtime concerns remain in `pynixd`; its private wire extensions live in
`pynixd.daemon_extensions`.

### Wire Scalar
An immutable domain value whose complete daemon-protocol representation is one
string. `StorePath`, `NARHash`, `ContentAddress`, and `DerivedPath` are wire
scalars: they subclass `str` to retain native string equality and hashing while
adding Nix-specific helpers. The protocol codec recognizes these values
directly; Pydantic support exists only for model/API boundaries rather than
making the scalar itself a Pydantic model.

### Proxy (`DaemonProxy`)
The component that manages the connection from a Nix client, handles the protocol handshake, and routes requests to the internal logic.

### Restricted Proxy (`RestrictedProxy`)
The session a recursive-nix builder opens on `/build/.nix-socket` (`pynixd/recursive.py`). It is a `DaemonProxy` for an untrusted client that applies Nix's `RestrictedStore` to each op: a query sees only the input closure and the paths the builder added or built since. Each new path joins the **Restriction Context** (`pynixd_store/builder/restriction.py`), and the sandbox helper binds it into the running sandbox. For a `builder-rpc-v0` builder the same proxy is Nix's `RecursiveSubmitted` surface: an allowlist of add operations, and `SubmitOutput`, which names a store path as one of the build's outputs.

### Output Locations
The store that built each output pynixd pulled (`PynixdContext.output_locations`). When the local collector deleted the path since, a read goes to that store.

### Ranker / Allocator
*   **Ranker**: Scores the available stores: idle CPU, CPU and I/O pressure, running builds, and the seconds that the inputs take to send.
*   **Allocator**: Matches a pending build task to the most appropriate store based on ranks and requirements.

### Memory Floor
The memory of a machine that its builds leave free (`pressure.memory_floor_mb`, `pynixd_store/builder/memory_floor.py`). pynixd moves `memory.max` of the one cgroup over all builds: what they hold, plus what the machine has free above the floor. At the limit the kernel ends one whole build and nothing else.

### Swap Hold
Two settings of the machine that pynixd holds while builds run: `vm.swappiness` at 1, and the multi-generational LRU off (`pressure.swap_hold`, `pynixd_store/builder/swap_hold.py`). The kernel then swaps only as its last resort. Without it the kernel can swap out other work to get memory in one piece for the files that a build writes, whatever is free.

### Yield
Builds that give way to the other work of a machine (`pressure.yield_cpu`, `pressure.yield_disk_ms`, `pynixd_store/builder/cpu_yield.py`, `pynixd_store/builder/disk_yield.py`). pynixd moves `cpu.max` and `io.max` of the one cgroup over all builds, by what the other work uses and how long it waits. A cgroup's weight counts only against its siblings, so it cannot do this from inside a pod. `pressure.builds_parent` puts the builds below a cgroup of the machine that has a low weight.

### Placeholder Pod
A Kubernetes pod that does nothing and requests the memory that the builds on its node hold (`pressure.pod_request`, `pynixd/store/pod_request.py`). The scheduler counts the request. An ordinary pod that needs the room preempts the placeholder, not the builder.

### Store Priority (Float Multiplier)
A per-store multiplier (`priority`, default `1.0`) applied to the telemetry score during ranking. A value > 1.0 makes a store more likely to be picked, and < 1.0 less likely. pynixd multiplies a positive score by it and divides a negative one. A busy store, one without telemetry, or one with a long transfer can have a negative score. The `min_schedule_score` threshold is checked against the *raw* score, before the priority, so priority only reorders stores that are already capable. Set in store config:
```nix
{
  type = "ssh-subprocess";
  host = "builder1";
  priority = 2.0;  # preferred
}
```

### Placement Trace
The record of each scheduler decision, as a span `placement` under the build's span (`pynixd/placement_trace.py`). It holds the outcome (`assigned`, `waiting`, `failed`, `cancelled`), the reason, the chosen store, and `candidates`: each store with its score terms, the reason it was left out, and the expected bytes and seconds of each phase there (ship, dispatch, build, pull, slot wait). The `attempt` span with the same parent and the same `pynixd.attempt` has what the build cost. Off by default (`placement_trace.enabled`), and it needs `tracing.endpoint`. See [](guides/monitoring.md).

### Goal System
A request-scoped dependency walker for daemon operations that need to traverse derivations and store paths. `BuildPaths` and `BuildPathsWithResults` use mutating goals that may substitute or build; `QueryMissing` uses a read-only planning goal that may inspect local validity and substitution availability but must not import or build paths.

### GoalRun / GoalEngine
The current implementation creates a fresh `GoalEngine` per daemon request, which acts as the request-local goal run. It deduplicates active goals within that request only. Completed goal results are not cached globally; later requests discover current truth from the local store, substitution caches, and scheduler queues.

### Mutating Ensure Goal
`EnsureDerivedPathGoal` is the mutating coordinator for making a `DerivedPath` available locally. It may substitute paths, schedule builds through the global scheduler, resolve deferred outputs, and walk nested dynamic derivation chains.

### Read-Only Planning Goal
`QueryMissingPlanGoal` is the read-only counterpart used by `QueryMissing`. It classifies requested paths into `will_build`, `will_substitute`, and `unknown` without changing the local store. It may refresh substitution availability caches because those are scheduler-side query metadata, not local store realisation.

### Scheduler Work Lane
A typed side-effect lane owned by the singleton scheduler. Build work lives in the build lane (`BuildQueue`, builder assignment, subscribers, and `.drv` deduplication). Substitution work lives in the substitution lane (`SubstitutionQueue`, availability caches, health logs, background probes, and import deduplication).

### SubstitutionQueue
The scheduler-owned substitution lane. It exposes `can_substitute(path)` for fast availability checks, `get_substituters(path)` for the healthy sources by priority, and `substitute(path)` for deduplicated path imports into the local store.

### Build Hold
A goal request's claim on a queued build. `BuildQueue.enqueue` takes the hold under the same lock as the `.drv` deduplication, and records it both on the build (`QueuedBuild.holders`) and per request. When the request answers, `BuildQueue.release_request` drops every hold of that request in one step, and its client's subscriptions to those builds. A `BuildDerivation` request has no hold; it counts in `QueuedBuild.standalone` and gives that back with `BuildQueue.release_standalone`. A build lives while a request claims it: the last claim that goes ends a build that has not finished.

### Build Log Subscription
A client's place in the log of one build. It is counted per client, because a client can want one build as a root and as an input. It is only about the log: a build ends when its last [hold](#build-hold) or `BuildDerivation` request goes, and not when nobody reads its log.
