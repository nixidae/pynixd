# Upgrade without losing builds

A NixOS switch that changes pynixd does not stop your builds. systemd reloads the
unit, and the reload runs `pynixd handover`:

1. The new pynixd starts beside the old one and takes its sockets.
2. New clients reach the new process.
3. A build that waits in the old process starts in the new one, and its client gets the
   result as usual. When the new one cannot take the build, the old one builds it.
4. The old process finishes the builds that run and its open connections. Then it ends.

This also works when pynixd [manages the store](no-daemon.md). The two processes
then share the store, and Nix's lock files keep them apart. For a
[store in a bucket](s3.md#the-whole-store-in-a-bucket), locks beside the database do
the same.

The module sets this up. After a hand-over, the log has one line with the process ids
of both, as `old` and `new`:

```console
$ journalctl --unit pynixd --grep '"old"'
```

If the new pynixd does not start, the reload fails. The old one keeps the sockets and
its old configuration.

A client on this machine that is idle, such as an open `nix repl`, moves to the new
process and does not notice. A client over SSH cannot move, so the old process stays
until that client leaves. `drain_limit` is the longest time, 24 hours by default. After
that the old process ends, and so do its builds.

## When pynixd restarts instead

Some changes do not allow two processes at once. pynixd then restarts, and its
builds stop:

- this machine is a [reverse builder](reverse-builder.md);
- a machine that pynixd started itself is running;
- the switch moves the socket of pynixd, such as a new `mode`;
- the switch moves the local store: another directory, `socket_path` or
  PostgreSQL connection, a change to `overlay`, `lower_store`, `read_only` or `immutable`, or a change between
  `nix-daemon` and `managed`;
- the switch moves the bucket of the store: a change to `type`, `bucket`, `key`, `region`, `endpoint`,
  `endpoint_file`, `path` or `store_dir` under `stores.local.bucket`;
- the store is in a bucket, and the old pynixd is from before 25 December 2026. Its
  locks do not reach another process. This happens once;
- the store database has a [lease](postgres.md#two-pynixd-on-one-store), so that two
  pynixd can share the store;
- the new version changes the tables of pynixd in a way that the old one cannot use.

Every other setting takes effect in the new process.

The log names the reason in the event `handover_refused`:

```console
$ journalctl --unit pynixd --grep handover
```

The restart comes about one second after the switch, so the old pynixd still answers
for that time. When the mode changes from `beside` to `replace`, the journal also shows
`pynixd.socket: Socket service pynixd.service already active, refusing` and `Failed to
listen`. That is normal: the restart starts the socket, and the switch succeeds.

`systemctl restart pynixd` always restarts. A build in nix-daemon stops when the
switch changes nix-daemon.

(when-pynixd-starts-to-manage-the-store)=

## When pynixd starts to manage the store

From 28 December 2026, `mode = "replace"` manages the store by default: pynixd writes
the store and [runs the builds, with no nix-daemon](no-daemon.md). Before, nix-daemon did
both, behind pynixd. A configuration that already sets `stores.local.managed` keeps its
value.

**Choose before you upgrade.** To stay with nix-daemon, add this line first:

```nix
services.pynixd.settings.stores.local.managed = false;
```

Without the line, the upgrade does this:

- It restarts pynixd once. **Builds that run at that time stop.**
- The builds then run in `pynixd.service`. A limit on `nix-daemon.service`, such as
  `MemoryMax`, no longer counts. Put it on `pynixd.service`.
- pynixd does not take everything that NixOS gives nix-daemon. Stay with
  nix-daemon if this machine needs a [proxy](https://github.com/nixidae/nixidae/issues/2327)
  to reach a binary cache, or if you set `nix.envVars` or
  [`nix.daemonCPUSchedPolicy`](https://github.com/nixidae/nixidae/issues/2328).
- No path is deleted that was not deleted before. pynixd collects garbage by itself
  only when you set `gc_allow_execute`.
- pynixd starts with no build history, and learns the time and memory of each build
  again. The old records stay in `/var/lib/pynixd/instance.sqlite`.
- Each cold start takes a little longer. pynixd first runs three small builds that show
  what the machine can build, and it opens its SSH port after them. This took 0.3
  seconds on a machine with 16 cores, and 8 to 10 seconds with one slow core. If the machine
  is too busy to end them in a minute, pynixd opens the port and tries again later. Until
  then it refuses the builds that it could not test.

Set `services.pynixd.fallback = true` before the upgrade. It keeps
[a system with nix-daemon alone](no-daemon.md#go-back) ready, and the way back then needs
no build. nix-daemon reads the store that pynixd wrote.

A machine that already had `managed = true` keeps its builds in this upgrade only if it
ran a version from 27 December 2026, 23:00 CET or later first. From an older version, pynixd
restarts once.

With `mode = "beside"`, and on nix-darwin, there is no default. The build of the system
fails until you set `stores.local.managed`, and the running pynixd stays. `false` keeps
nix-daemon, as before. If your settings had no `stores.local` at all, pynixd now also
reads the load of the machine, and starts fewer builds when it is short of memory or
disk speed. `stores.local.monitor = false` turns that off.

Without a module, pynixd does not start on the store at `/` until the setting has a
value. `pynixd check-settings` says so before you update.

## When the settings name something unknown

From 27 December 2026, pynixd does not start with a setting that it does not know.
From 26 December, that was so inside `stores` only. An older pynixd ignored it. The
NixOS and nix-darwin modules check the settings when they build the system, so the
build fails and the running pynixd stays. The error names each setting: correct it or
remove it.

`allow_unknown_settings` lets pynixd start anyway. It replaces
`allow_unknown_store_settings`, which is now an unknown setting itself.

Elsewhere, run [`pynixd check-settings`](../settings.md) with the new version before
you update.

## When you keep a trace of the placement

After 31 December 2026, `placement_trace.enabled` sends each decision of the scheduler as a span to
`tracing.endpoint`, not to the store database. Without an endpoint there is no trace, and pynixd says so in the log
at its start. [](monitoring.md) shows how to read the spans. The rows that are in the database go after 7 days.

`placement_trace.flush_interval` and `placement_trace.buffer_limit` are gone: remove them before the upgrade.

## When a client may send a rule

From 29 December 2026, the plugin that reads a [rule](build-routes.md) has the setting `rules.plugin`, and its factory is a
class: `rules.plugin.factory = "pynixd_nel:Nel"`. It was `provisioning.route_plugin`, with `pynixd_nel:open_rules`. Change
the setting in the same update as the package: the check of the settings refuses the old one, and the running pynixd stays.
Clients can go on with `--option pynixd-route`. Its new name is `pynixd-rule`.

## When a start checks fewer paths

From 29 December 2026, pynixd remembers in the store database which paths are not on the disk yet. After a
power loss, a start checks only these. The upgrade needs no restart: a hand-over keeps the builds.

- If an older pynixd was killed or lost its power, the first full start of the new one still checks by time, once. That can
  take minutes.
- **Before you go back** to an older pynixd, stop the new one cleanly, or switch, which hands over. If the machine lost
  its power under the new one, start the new one first. If you cannot, run
  `sudo nix-store --verify --check-contents`: the older pynixd does not know which paths to check.

## When a pool has a feature named `unsandboxed`

From 28 December 2026, the feature `unsandboxed` belongs to pynixd: it marks a
[build outside the sandbox](cloud-builders.md#run-tests-that-cannot-run-in-the-sandbox).
pynixd does not start when a pool names it without `allow_no_chroot`. It also signs no
output of a derivation that requires it. If you use the name as a label of your own,
choose another one.

## When builds leave memory free

From 27 December 2026, `pressure.others_cgroup` replaces `pressure.shared_cgroup` and `pressure.reclaim_file`. An old
name is now an unknown setting. Name the cgroup itself: `/sys/fs/cgroup/kubepods.slice`, not its `memory.reclaim`. The
default is all of the machine, as before. nixkube sets it for its node builders, so there you only delete the old lines.

## When a busy machine gets more builds

From 26 December 2026, `ranking.min_schedule_score` has no default. Before, it was 0, and
a build waited while each store that could take it was busy. Now such a build starts, and
the build limit protects the machine. Set it to 0 to
[keep builds off a busy machine](remote-builders.md#when-a-build-does-not-start) again.
If you set a large negative number to avoid the wait, you can delete that line.

## When the store is in a bucket

From 27 December 2026, pynixd does not start on a bucket that
[its database did not write](s3.md#the-whole-store-in-a-bucket), nor on one that does
not answer. The first start of the new version ties the database to the bucket in its
settings. So make sure before the update that the settings name the right one.

## When you set the connections of the database

A pynixd from before 1 January 2027 does not know `stores.local.sqlite`
([what it does](monitoring.md#change-the-connections-and-their-memory)), and does not start with it. Take the block away before you go back.

## Two pynixd on one store

Two pynixd can share one store, such as one on the host and one in a container. The first one
that you update can change pynixd's tables. After most changes the older one can use them. After
a change that raises their version it goes on, but it does not start again until you update it.

Choose the one that must always start, and set `migrate = false` on the store of the other. That
one then never raises the version. When the tables are too old for it, its start waits, and it
logs `waiting_for_schema` once. Its `/readyz` answers 503 and says what it waits for, and its
`/healthz` answers 200, so Kubernetes does not restart it. It goes on when the first pynixd has
changed the tables.

## Before you go back to an older version

A new version can change the tables that pynixd adds to the database. The log then has
the event `pynixd_schema_migrated`, with the version of the tables.

An older pynixd starts if it knows that version. A change that only adds something keeps the
version, so you can go back without a further step. When you update again, pynixd finds the
added tables as they were.

Any other change raises the version. When pynixd manages the store, an older pynixd then does
not start, and its error names both versions. A pynixd from before 25 December 2026 does start, but its collector
deletes nothing, and it logs `pynixd_tables_unavailable`.

Do not restore an old backup of the database to go back. It does not know the paths that
came later. Keep backups for a damaged database.

**To version 20, 19 or 18**, in `db.sqlite`, you can change the number, because versions
19, 20 and 21 only add a table each. The error of the older pynixd names the version that
it knows. Get `sqlite3` first: no Nix command works while pynixd is stopped.

```console
$ sudo systemctl stop pynixd
$ sudo sqlite3 /nix/var/nix/db/db.sqlite 'UPDATE PynixdSchema SET version = 20'
```

Write the number that the older pynixd knows. Then start the older pynixd. A store with
its own `store_path` has the file below that directory. The next upgrade adds the versions
again. Do not do this for a version below 18, nor for a database on PostgreSQL.

## Turn it off

```{literalinclude} upgrades.nix
:language: nix
```

Each change then restarts pynixd.

[The design](../design/upgrade-handover.md) holds the measurements.
