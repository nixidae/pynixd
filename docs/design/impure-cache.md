# Impure caches

A derivation that requires `impure-cache` gets a writable directory that
outlives the build. Builds that name the same cache run one at a time and see
what the last one left. The use it was made for: a Chromium build whose
`ninja` state survives between builds, so a one-line patch edit rebuilds only
what it touches. `research/impure-cache.md` holds the measurements behind the
storage choices; this page says how it works, how a cloud builder gets it, and
what it costs.

| part | state |
| --- | --- |
| the plugin: one tree per key, the lock, the idmapped mount, the collector | built, an experiment |
| a pool gives the plugin to its builders | built |
| an EC2 builder keeps its trees for the next one, with a [store volume](remembered-store.md) | built |
| a tree [in a bucket](cache-in-a-bucket.md) while no machine runs | built, no pool uses it yet |
| a volume or snapshot for each key, trees on EFS | research only |
| the scheduler knows which machine holds a key's tree | research only |
| keys with a name, a system and a variant; a source manifest; a lease in the database | research only |

"Research only" means that no code follows it. The unit tests cover the plugin's
key, its configuration, and that a cache in use stays. `tests/root/test_impure_cache.py` makes the mount for real builds.

## Use

The store loads the plugin:

```json
{"derivation_plugins": [{"kind": "impure-cache"}]}
```

`cache_root` moves the trees; the default is `plugins/impure-cache` in the
store's state directory. The tree's file system needs idmapped mounts: ext4,
xfs, btrfs or tmpfs. NFS (EFS, FSx) has none.

`bucket = { url = "s3://NAME/PREFIX?region=REGION"; }` restores each tree from S3 before
a build and saves it after one that passed ([Keep a pool's caches in a bucket](cache-in-a-bucket.md)).

The derivation requires the feature and names its cache:

```nix
stdenv.mkDerivation {
  requiredSystemFeatures = [ "impure-cache" ];
  impureCacheKey = "domicile-engine-aarch64-linux-06c90870b8f98498";
  # The tree is at $PYNIXD_IMPURE_CACHE, which is /build/impure-cache.
}
```

A derivation that does not require the feature gets the tree too when [a rule](../guides/build-routes.md#give-a-build-a-plugin)
says `sandbox.plugins = [ "impure-cache" ]`. It names its cache in the same way, its path stays as it is, and pynixd signs its outputs unless `rules.sign_plugin_outputs` is false.

A key is 1 to 64 characters of `[A-Za-z0-9._-]`, starting with a letter or a
digit. Put the system into it when a machine builds for more than one: they share the
tree of a key there. In a bucket each system has its own.

## How it works

| part | where | knows |
| --- | --- | --- |
| derivation plugin interface | `pynixd_store/builder/plugin.py` | nothing of caches |
| `impure-cache` plugin | `pynixd_store/builder/impure_cache.py` | locks, mounts, collection |
| configuration kind | `ImpureCachePluginSpec` in `pynixd/config.py` | the feature, the root |
| pool plumbing | `pynixd/provisioning/`, `nix/installer/install.py` | plugin specs as JSON |

For a build that requires the feature, the plugin:

1. Takes `<cache_root>/<key>.lock` with `flock`, in a thread. A second build
   of the key waits here; builds of other keys run side by side. When its
   client leaves, the thread stays until it gets the lock, and frees it.
2. Clones `<cache_root>/<key>/tree` with `open_tree`, makes the clone an
   idmapped mount that shows disk ids `0..` as the build's ids, sets it
   `nosuid,nodev`, and moves it under `<cache_root>/.mounts/`.
3. Binds that mount at `/build/impure-cache` and sets `PYNIXD_IMPURE_CACHE`.
   The tree sits inside the build directory, not at the root: nixpkgs' cc
   and ld wrappers refuse an absolute path outside the store, `/tmp` and
   `$NIX_BUILD_TOP`, and rustc links by absolute path. At `/impure-cache`
   every Chromium proc-macro link failed with `impure path ... used in
   link`. The bind mounts after the build directory's own, so it lands on
   top of it.
4. After the build, unmounts it and frees the lock. The lock's mtime is the
   last use; the build cannot touch it. With a `bucket`, the lock stays until the
   tree is saved.

Files belong to root on disk. The idmap is why: pynixd gives each build
whichever build user is free, and without the map each build user sees the
last one's files as another user's. git, ninja and cargo all set mtimes,
which only the owner may do. A `chown -R` of a Chromium tree takes minutes;
the map costs nothing.

With a `bucket`, a key can have several trees, each with a name, and with a directory `<key>@<name>` and a lock of its own ([names](named-trees.md)).

The plugin refuses a derivation with no key or a bad key, and a build that
does not run in pynixd's namespace sandbox on the host (a build VM, a pod's
runner).

**The collector** deletes a cache whole, never in part: half a tree is one
`ninja` cannot trust. It uses the rules it deletes store paths by. Without
`gc_target_usage`, a cache idle past `gc_max_age` goes. With it, caches on
the store's file system go oldest first while the disk is over the target.
A cache whose lock a build holds is skipped. Deletion renames the tree to
`.deleting-<key>-<random>` under the lock, then removes it without the lock,
so the next build of the key starts at once with an empty tree.

## Cloud builders

A pool of provisioned builders (EC2, NoMac, GitHub Actions) gets the plugin
from the controller's configuration. No machine image or installer build is
specific to it.

```nix
pools = [{
  name = "aws-arm-big";
  template = "spot-arm-big";
  systems = [ "aarch64-linux" ];
  features = [ "aws-spot-big" ];
  mandatory_features = [ "aws-spot-big" ];
  derivation_plugins = [ { kind = "impure-cache"; } ];
}];
```

The specs travel as data from the pool to the builder's store:

```text
ProvisioningPoolSettings.derivation_plugins      controller config
  -> pool features += each spec's `feature`       placement, before a launch
  -> JoinTicket.derivation_plugins                the machine's user data
  -> install --derivation-plugins FILE            EC2 / NoMac bootstrap; the
                                                  sealed CI ticket alike
  -> stores.local.derivation_plugins              the builder's pynixd.json
  -> registration system_features += plugin       the builder, at each dial
     features
```

- **Built-in kinds only.** A pool may name `containerfile` or
  `impure-cache`, not a `python` factory. The controller places a build on a
  pool before any machine exists, so it must know a plugin's feature without
  loading the plugin. Each built-in spec names its feature as a class
  attribute, from the constants in `builder/plugin.py`; configuration imports
  no plugin code.
- **The ticket holds JSON.** `JoinTicket` keeps the specs as plain
  dictionaries, so `ticket.py` stays free of pynixd's configuration and the
  installer passes them on without parsing them. The builder's pynixd parses
  them at start, and a bad spec stops its start.
- **The registration repeats the plugin features.** A loaded plugin grants
  its feature as nix.conf grants one. The builder now says so to the
  controller, whether or not its settings list the feature.
- **An older installer still works for a pool without plugins.** The EC2
  bootstrap passes `--derivation-plugins` only when the ticket holds specs.
  A pool with plugins needs an installer that knows the flag; the template's
  `installer_url` names it.

## A consumer: Domicile's engine build

Domicile's `nix/native.nix` builds the engine with `--arg cached true`
(`engineBuildCached`). It shows the pattern a large incremental build needs.

- **Sources arrive as usual.** The build unpacks, patches and runs nixpkgs'
  pre-configure steps in `/build`, as an uncached build does. Nothing about
  the cache reaches the source derivation, so a patch edit ships only the
  patch.
- **Then it syncs into the tree.** `nix/sync-build-tree.py` makes
  `$PYNIXD_IMPURE_CACHE/src` a copy of the fresh tree. A file whose content
  is unchanged keeps the mtime it has in the tree; a changed file gets the
  time now; a file that is gone is deleted. `out/` is skipped on both sides.
  `gn gen` and `ninja` then run in the tree, so ninja rebuilds only what the
  edit touched. The whole source tree lives in the cache, not only `out/`:
  Chromium's ninja files name sources as `../../`, relative to `out/Release`.
- **The key names what the sync trusts.** A file unchanged since the unpack
  counts as unchanged when its size matches, without reading it. That holds
  only while every build of a key unpacks the same store sources. The key is
  a hash of the unpack, pre-configure and configure steps and of the build
  inputs, which name the sources and the toolchain. It leaves out the
  patches.

## What the impurity costs

- **The output depends on the last build.** The output path is
  input-addressed and names the derivation, never the tree. Two stores give
  two outputs; `nix build --check` reports the derivation as not
  deterministic, and that is correct. Use it for development builds, not
  for releases.
- **A substituted output is the first builder's.** A binary cache serves
  whichever build first made that path.
- **Any trusted client's derivation can write any key.** The plugin checks the
  feature, not the builder. A derivation can corrupt a tree that another
  user's build of the same key reads next. Only trusted clients may build
  with a plugin's feature (nixidae/nixidae#1945).
- **The tree lives on one machine.** A builder that ends takes its trees with
  it, and the next builder starts cold. An EC2 template with a `store_volume`
  keeps them (`remembered-store.md`), for one builder at a time.

## Where it can improve

- **A tree for more than one builder.** A store volume holds every tree of its
  template, serves one builder at a time and stays in one availability zone.
  The research page measured one gp3 volume per key with a snapshot after each
  build: it restores a Chromium tree in seconds, in any zone, and lazy-loads
  the rest. The plugin would attach the key's volume before step 2, and
  snapshot it after step 4.
- **Placement knows no tree.** A build goes to any machine of the pool, not
  to the one that holds its key's tree. A placement hint by key, or the
  volume per key above, removes that.
- **The idle limit is the pool's.** A development session wants the builder
  kept for its tree; `idle_seconds` serves every build of the pool alike.
- **The front instance's trust check.** As for `containerfile`, a front
  instance without the plugin sends the build to a builder that has it, and
  the builder sees the front's trusted key, not the client
  (nixidae/nixidae#1953).
- **The fixed bind point.** Every key mounts at `/build/impure-cache`. A
  build that needs a tree at its source path cannot have one; Domicile moves
  the whole tree into the cache instead.
- **A pool predicts only the features it lists.** Nix grants `big-parallel`
  and the other default features on every builder, but the controller reads
  a pool's features from its settings alone, and a builder registers only
  those. A pool must list each default feature a build may require, or no
  machine of the pool gets the build. The pool could add Nix's defaults itself.
