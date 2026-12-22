# Remembered store: a pool's builders keep `/nix` between launches

Status: proposed, 2026-12-22.

A provisioned builder starts with an empty store and an empty build tree.
Each launch receives every input again, and the impure cache starts cold. A
pool with a store volume keeps the whole of `/nix` on one EBS volume that
outlives its instances. The next builder attaches it and starts with the
last one's store, `.links` and cache trees.

## Why

Domicile's cold engine build on `aws-arm-big` (`research/impure-cache.md`):

| step | fresh builder | remembered store, expected |
| --- | --- | --- |
| inputs | 17 min: 10.9 GB fetched, about 4 GB pushed | the paths that changed since the last launch |
| impure cache | cold, ninja runs 59,998 steps | warm, ninja runs what the edit touches |
| submit to output | 47 min 34 s | about 8 min 25 s, as on a warm builder |

What still crosses after a change:

- a patch edit: the patch series path, small;
- a Chromium pin bump: the source and the DEPS that changed. A path of
  64 MiB or more goes by delta (`delta-transfer.md`), so only its changed
  files cross;
- the outputs back to dynhetz: by delta too.

## Use

The EC2 template names the volume; the volume is EC2's, not the pool's:

```json
{"templates": {"spot-arm-big": {"arch": "aarch64",
  "store_volume": {"size_gib": 300, "iops": 6000, "throughput": 500}}}}
```

A pool whose template has a `store_volume` must have `max_instances = 1`,
and no second pool may use that template: an attach is exclusive. The
config refuses both.

## Why all of `/nix`, on one volume

A delta hit is a `link(2)` from `.links` into a stage in the store. A hard
link cannot cross file systems. So the store, `.links`, the database, the
stages and the state directory (`/nix/var/nix`, which holds
`plugins/impure-cache`) must share one file system. That is all of `/nix`.

One volume per pool, not per cache key: `.links` is store-wide, and the
plugin already keeps one tree per key under a lock.

The file system is XFS: the impure cache needs idmapped mounts, and XFS has
them.

## Lifecycle

The controller owns the volume. The builder never calls the EC2 API, so it
needs no credentials.

1. **Identity.** EC2 is the record, not the instance database: a wiped
   database must not orphan a paid volume. The volume carries its own tag,
   `pynixd-store-volume = <owner>/<template>`. A launch puts the owner,
   instance and pool tags on every volume it makes, root disks included, so
   those tags cannot find it. `CreateVolume` takes a `ClientToken` made from
   that tag, so a retry makes no second volume.
2. **Launch.** Before `RunInstances`, the provider finds the volume, or
   creates it in the AZ of the template's subnet, and launches into that
   AZ. The volume id goes into the user data. `launch` returns at
   `RunInstances`, as today.
3. **Attach.** `AttachVolume` needs a running instance, and the last
   instance may still hold the volume while it ends (`reconcile` ends every
   machine at each pynixd start). So the attach is a state each provisioner
   step converges to, not a wait: a running machine of the pool whose
   volume is `available` gets `AttachVolume`. The bootstrap deadline and
   `launch_timeout` bound it: a machine that never gets the volume never
   registers, and the provisioner ends it as today.
4. **Bootstrap.** The user data waits for the device whose serial is the
   volume id, makes an XFS file system if `blkid` finds none, mounts it at
   `/nix`, then unpacks the installer and installs as today.
5. **End.** The instance powers off when idle, or the spot market ends it.
   EBS detaches the volume. An attached volume that the launch did not map
   is not deleted on termination.

## Failure

- **Spot interruption mid-build.** The machine stops with writes in flight.
  XFS replays its journal, and the store database is SQLite in WAL mode.
  pynixd's unclean-stop check covers the store: its marker in the state
  directory, which is on the volume, makes the next start hash again every
  path registered since the last heartbeat (`pynixd_store/unclean.py`,
  nixidae/nixidae#1699). A cache tree may hold a half-run ninja state, which
  ninja rebuilds by its log. The notice comes two minutes before the stop,
  and the controller drains the builder at it, so the build is lost either
  way. `pynixd-spot-notice` reads the metadata service each 5 s and powers
  the machine off at the notice. systemd stops pynixd, which removes its
  marker, then unmounts `/nix` (`RequiresMountsFor` on the units).
- **Second launch.** The installer then meets a store whose schema pynixd
  migrated, and runs the bundle's `nix-store --load-db` against it. A guest
  test launches twice on one volume (step 3), because a failure here is a
  paid relaunch loop.
- **No capacity in the volume's AZ.** Version 1 launches without the
  volume, as a fresh builder, and logs `store_volume_skipped`. Version 2
  moves the volume: snapshot, create in another AZ, delete the old one.
- **Volume lost or corrupt.** The store is a cache of what dynhetz holds.
  Delete the volume; the next launch creates a new one.

## Growth

The store persists, so the builder collects garbage. `store_volume` holds
the limits: `gc_max_age` (14 days), `gc_target_usage` (0.8) and
`gc_high_watermark` (0.9). The bootstrap passes them to the installer as
`--gc-*` flags only when it mounts the volume; a fresh store needs no age
rule. The impure cache trees count toward the same target
(`ImpureCachePluginSpec`).

The controller's IAM user needs `CreateVolume` (request tag
`pynixd-cloud-builder=true`), tagging at `CreateVolume`, `AttachVolume`
(resource tag on the volume and the instance), `DescribeVolumes` and
`DescribeAvailabilityZones`.

## Fixed-input fetch and delta

A remembered store already holds most fixed-output inputs, and the delta
sends a changed large path as its changed files. The fixed-input fetch
still runs first, for a path the builder lacks. Which is cheaper for a pin
bump (a fetch of the whole new source from upstream, or a delta of its
changed files from dynhetz) is measured, not assumed.

## Cost

eu-north-1 gp3, about $0.084 per GiB-month, plus IOPS over 3,000 and
throughput over 125 MiB/s. 300 GiB at 6,000 IOPS and 500 MiB/s: about
$25 + $15 + $15 a month at rest (User chose this, 2026-12-22, over a
snapshot-only volume). The root disk keeps the sandbox's build directory
(`build-dir`, unset on builders), so it shrinks only once that moves to
the volume too.

## Steps

1. Done: the installer sets `auto-optimise-store` on a builder. Prove the
   delta on a warm builder: after a cold build, an edit makes a new engine
   output (278 MiB), which dynhetz pulls by delta.
2. Done: `store_volume` on the EC2 template: find or create by tag, launch
   into its AZ, attach as a converging state (`Provider.converge`). Tested
   against the EC2 test double.
3. Done: the bootstrap mounts the volume. vivarium's cloud has no
   attachable disks, so the installer test stands in for a second launch:
   it kills pynixd, removes everything outside `/nix` and installs again.
   The attach itself is proved live.
4. Done: garbage collection on the builder; a clean stop on the spot
   notice. The installer test's second install passes the bootstrap's
   flags; the notice itself is proved live.
5. Measure on `aws-arm-big`: an edit, a pin bump, an interruption. The
   cold build and the edit are measured (`research/impure-cache.md`, "The
   remembered store, live"): the second launch is warm. A pin bump and an
   interruption are still to do.
6. Collect when the builder goes idle: once its last build and connection
   end, it runs a collection pass, so the next instance mounts a store
   that is already pruned (User, 2026-12-22).
7. Decide the idle lifetime from measurement (User, 2026-12-22). Measure
   the time from launch to a running build with everything in place: the
   remembered store, delta transfer and any other speed-up still to come.
   That number sets how long an idle builder stays up after its builds.
