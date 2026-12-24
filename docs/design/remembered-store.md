# Remembered store: a pool's builders keep `/nix` between launches

Status: built, 2026-12-22, for EC2 templates. Garbage collection on the volume
does not delete anything yet: see "Growth". "Steps" says what is measured and
what is left.

Without a store volume, a provisioned builder starts with an empty store and an empty build tree.
Each launch receives every input again, and the impure cache starts cold. A
pool with a store volume keeps the whole of `/nix` on one EBS volume that
outlives its instances. The next builder attaches it and starts with the
last one's store, `.links` and cache trees.

## Why

Domicile's cold engine build on `aws-arm-big` (`research/impure-cache.md`):

| step | fresh builder | remembered store, expected before it was built |
| --- | --- | --- |
| inputs | 17 min: 10.9 GB fetched, about 4 GB pushed | the paths that changed since the last launch |
| impure cache | cold, ninja runs 59,998 steps | warm, ninja runs what the edit touches |
| submit to output | 47 min 34 s | about 8 min 25 s, as on a warm builder |

The first edit on a second launch took 18 min 10 s, and one with deferred outputs
and a prepared source tree took 6 min 52 s. The research page has the steps.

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

One volume per template, not per cache key: `.links` is store-wide, and the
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
   the launch's tags, so a retry of that launch makes no second volume. The
   owner is the host name unless `provisioning.owner` sets it: another owner
   does not find the volume, and makes a new one.
2. **Launch.** Before `RunInstances`, the provider finds the volume, or
   creates it in the AZ of the template's subnet, and launches into that
   AZ. Without a subnet, it takes the region's first AZ. The volume id goes
   into the user data and a tag of the instance. `launch` returns at
   `RunInstances`.
3. **Attach.** `AttachVolume` needs a running instance, and the last
   instance may still hold the volume while it ends (`reconcile` ends every
   machine at each pynixd start). So the attach is a state each provisioner
   step converges to, not a wait: a running machine of the pool whose
   volume is `available` gets `AttachVolume`. The bootstrap deadline and
   `launch_timeout` bound it: a machine that never gets the volume never
   registers, and the provisioner ends it.
4. **Bootstrap.** The user data waits for the device whose serial is the
   volume id, makes an XFS file system if `blkid` finds none, mounts it at
   `/nix`, then unpacks the installer and installs.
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
  marker, then unmounts `/nix` (`RequiresMountsFor` on the units). A builder
  without a store volume has no watcher: its builds run until 10 seconds
  before the stop, and one that does not finish goes back to the queue.
- **Second launch.** The installer then meets a store whose schema pynixd
  migrated, and runs the bundle's `nix-store --load-db` against it. A guest
  test installs twice over one `/nix` (step 3), because a failure here is a
  paid relaunch loop.
- **No capacity in the volume's AZ.** The builder launches without the
  volume, as a fresh builder, and pynixd logs `store_volume_skipped`. To move
  the volume (snapshot, create in another AZ, delete the old one) is not
  built.
- **Volume lost or corrupt.** The store is a cache of what dynhetz holds.
  Delete the volume; the next launch creates a new one.

## Growth

The store persists, so the builder must collect garbage. `store_volume` holds
the limits: `gc_max_age` (14 days), `gc_target_usage` (0.8) and
`gc_high_watermark` (0.9). The bootstrap passes them to the installer as
`--gc-*` flags only when it mounts the volume; a fresh store needs no age
rule. The impure cache trees count toward the same target
(`ImpureCachePluginSpec`).

The limits alone delete nothing: the installer does not write
`gc_allow_execute`, so the builder's pynixd refuses each pass and logs
`gc_execute_not_permitted`. The volume grows until it is full
(nixidae/nixidae#2156).

For the volume, the controller's IAM user needs these permissions beside the
ones of a launch: `CreateVolume` (request tag `pynixd-cloud-builder=true`),
tagging at `CreateVolume`, `AttachVolume` (resource tag on the volume and the
instance), `DescribeVolumes`, and `DescribeSubnets` with a `subnet_id` or
`DescribeAvailabilityZones` without one.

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

1. Done: the installer sets `auto-optimise-store` on a builder, so paths
   of 64 MiB or more can cross by delta both ways.
2. Done: `store_volume` on the EC2 template: find or create by tag, launch
   into its AZ, attach as a converging state (`Provider.converge`). Tested
   against the EC2 test double.
3. Done: the bootstrap mounts the volume. vivarium's cloud has no
   attachable disks, so the installer test stands in for a second launch:
   it kills pynixd, removes everything outside `/nix` and installs again.
   The attach itself is proved live.
4. Done: a clean stop on the spot notice. The installer test's second
   install passes the bootstrap's flags. There is no record of a run
   that met a real notice. Not done: the collector has its limits, but no
   permission to delete ("Growth").
5. Measured on `aws-arm-big` (`research/impure-cache.md`): the cold build,
   edits, and a pin bump on a warm volume. An interruption is still to do.
6. Not built: collect when the builder goes idle. Once its last build and
   connection end, it runs a collection pass, so the next instance mounts a
   store that is already pruned (User, 2026-12-22).
7. Not done: decide the idle lifetime from measurement (User, 2026-12-22).
   Measure the time from launch to a running build with everything in place: the
   remembered store, delta transfer and any other speed-up still to come.
   That number sets how long an idle builder stays up after its builds.
