# Collect garbage by last use

`nix store gc` deletes everything that no garbage collector root keeps. On a build
server that is almost the whole store, and the next build downloads it again.
pynixd has a collector of its own. It records when a client last named each path,
and deletes the paths that nobody used for a long time.

The collector needs a store that pynixd manages. Do
[Run without nix-daemon](no-daemon.md) first, and add this page's settings to it.
With a nix-daemon behind pynixd, use the collector of Nix.

## What it deletes

A path goes only if both are true:

- it is dead: no root, no running process and no client holds it, and no live path
  refers to it;
- nobody named it for `gc_max_age` seconds, or the disk is over
  `gc_target_usage`.

A path that a client names stays until that client disconnects, also when the disk is
over the target. So a long copy keeps all its paths, and a remote build keeps its inputs
and outputs. `nix store gc` and `nix store delete` keep such a path too, except from the
client that holds it alone. After a client disconnects, pynixd's own collector keeps the
paths it asked about for 15 more minutes: some clients ask on one connection and copy on
another.

Large paths that waited for a long time go first: the order is the size
multiplied by the idle time. A path cannot go before the paths that refer to it,
so it takes them along, and a pass counts their size too.

### Other collectors of the same store

root's `nix-collect-garbage`, a nix-daemon and a second pynixd can collect the store too.
Only one of them collects at a time. Each keeps every path that a connected client of
pynixd named. They do not know the 15 minutes after a client disconnects, the age, or the
target: they delete what is dead. So let pynixd alone collect on a schedule. Set no
`nix.gc.automatic`, and set `gc_enabled = false` on every other pynixd.

When a client asks about a path while another process collects, pynixd tells that process
first, and then answers. If the process does not listen, the answer waits until it is
done. After one second pynixd logs `temp_root_waits_for_collector`, with the process that
holds the lock.

## Configure it

```{literalinclude} garbage-collection.nix
:language: nix
```

- `gc_max_age` is the age in seconds. Without it, the collector deletes only what
  a store with `gc_defer = true`, or the [cold tier](s3.md#a-cold-tier), also
  holds.
  pynixd records a use at most every 5 minutes, or every 20th of a shorter age. So a
  path can go that much sooner.
- `gc_min_life` keeps what you used a short time ago. Without it, a large path can go
  minutes after its last use, because size counts as much as age. With it, a pass keeps
  every path used within that time, and what these paths need. When the older paths free
  too little, the pass ends above its target. It is not longer than `gc_max_age`.
- `gc_full_usage` is the share of the disk above which `gc_min_life` protects nothing,
  because a full disk stops every build. It is 0.95 by default. The young paths go only
  until the disk is at this share again, the oldest and largest first.
- `gc_target_usage` ends a pass. Below this share of the disk, a pass deletes
  nothing. Leave it out to delete every old path in each pass. A pass can also end
  above the target, when too few paths may go. When pynixd cannot read the usage, a
  pass deletes nothing.
- `gc_high_watermark` starts a pass between the hourly ones, when the disk is
  fuller than this. Keep it above the target: such a pass frees the space between
  the two. The log says at the start when there is none.
- `gc_allow_execute` is the permission to delete. It is off by default.

## Try it first

Set the ages, and leave `gc_allow_execute` out. Then ask what a pass would
delete:

```console
$ sudo pynixd gc --show-paths
/nix/store/76w21n1f03fs5kw8fnffphx7qrqffw6r-hello.drv
/nix/store/mjs27ix6ig2bkbi3s3sm470vrv4lf7ic-hello
dry-run: 2 paths, up to 496 bytes (0.5 KiB)
--execute now: refused, the store does not set gc_allow_execute
```

A dry run lists the whole plan, even when the disk is under the target. The
`--execute now` line says what a pass takes of that plan now. With a target, it
also says how full the disk is before and after the pass.

`--json` prints one object in place of this text:

| Key | Holds |
| --- | --- |
| `action` | `"dry-run"` or `"execute"` |
| `paths`, `bytes` | the whole plan in a dry run, and what the pass deleted with `--execute` |
| `execute` | what `--execute` would do now: `permitted` is `gc_allow_execute`, and `paths` and `bytes` are the part of the plan that it would take |
| `used_bytes`, `capacity_bytes`, `target_bytes` | how full the store is, its size, and the target in bytes |
| `dead_bytes` | the size of every dead path, also of those that the plan leaves |
| `held_back_paths` | how many paths wait for their copy in the cold tier |
| `store_paths` | the paths, with `--show-paths` only |

Only a dry run has `execute` and the rows from `used_bytes` to `held_back_paths`. A number
that pynixd does not know is `null`.

Set `gc_allow_execute`, and delete a few paths by hand:

```console
$ sudo pynixd gc --execute --limit 10
```

`--limit 10` takes the first ten paths of the plan. The paths that refer to them go
too, so the pass can delete more than ten. With `gc_target_usage`, it deletes nothing
while the disk is under the target. Over it, the pass deletes fewer than ten when
those reach the target.

After that the hourly pass deletes too. `gc_enabled = false` stops the passes and
keeps the command.

## Follow a pass

A pass over a large store runs for minutes. `pynixd gc` says on stderr how many
paths it deleted, about every 10 seconds. The result goes to stdout, and `--json`
prints it as one object.

For a pass that pynixd started itself, ask the daemon:

```console
$ sudo pynixd state --section gc
```

It has how full the store is, the limits, the phase of each pass that runs, and the
result of the last pass.

Before it deletes, a pass counts what its paths free on disk. It counts for a minute at
most, deletes those paths, and the next pass goes on from there until the store is at its
target. In the log, `seconds` in `gc_pass_done` says how long each phase took.

## When a pass deletes too little

A pass that pynixd started writes the reason to the [log](monitoring.md#the-log):

| Event | What it means |
| --- | --- |
| `gc_no_disk_usage` | pynixd cannot read how full the store is, so a pass with a target deletes nothing. |
| `gc_target_over_watermark` | `gc_target_usage` is not below `gc_high_watermark`, so the watermark frees nothing. pynixd says so when it starts. |
| `gc_freed_nothing` | The disk usage did not fall while the run deleted twice what it needs, in two passes or more, so it ended over its target. A snapshot holds the deleted files, or other programs write as much as the passes delete. The next run tries again. |
| `gc_target_out_of_reach` | Every dead path that is left was used within `gc_min_life`, so the run ended above its target. `recent_paths` and `recent_bytes` say how many these are, and `pynixd state --section gc --json` shows both. The next pass on pressure waits for a 24th of `gc_min_life`. When this comes often, the target is too low for what this store uses in that time. |
| `gc_full_disk_takes_recent` | The disk was above `gc_full_usage` after that, so paths used within `gc_min_life` go too. |
| `gc_stopped_short` | The store is over its target, but every other path is in use, or not in the cold tier yet. `in_use` counts the paths that a connected client, a build or a process uses and no root keeps. A later pass deletes a path after its use ends and its upload is done. |
| `gc_pass_failed` | The pass stopped, and the error follows. One cause is a root on a mount that does not answer, such as a home on NFS. Repair the mount: until then, no pass deletes anything. |
| `gc_leftover_kept` | An earlier pass could not delete the files of this path, and neither could this one. A later pass tries again. |

After a pass that stopped early, the next pass that deletes something also deletes the
files that were left, ten paths at most. A restart of pynixd forgets them. Then
`nix store gc` deletes them, with everything else that is dead.

A root that pynixd has no permission to read is different. The pass goes on, and the link in
`gcroots/auto` stays, but it does not hold its path. The path can go, as with Nix.
pynixd names such a link in the log event `gc_root_unreadable`.
Give root access to the directory, or put the link in a directory that root can
read.

## Find out what fills the store

```console
$ sudo pynixd roots
```

This lists the roots in groups, such as the generations of one profile or the
running processes. `EXCLUSIVE` is the size that only that group holds. A large
number there is a group of roots to delete, not a job for the collector.

- `--group NAME` lists each root of one group, and `--expand` lists every root.
- `--group processes` names the systemd unit, the command and the age of what runs. A
  forgotten process can hold many gigabytes until you stop it.
- `--group 'temporary roots'` names each client that holds paths until it
  disconnects.
- `--older-than 14d` says what goes dead without the roots older than 14 days.
  `--without GLOB` says the same for the roots that a pattern matches. Neither
  deletes a root.

## Roots that another program names

A program can name more roots: a class that `server_plugins` loads, with a name for its roots in
`gc_roots` ([the design](../design/gc-root-sources.md)). After each start, pynixd deletes nothing until
that class has named them all. When it does not, `nix store gc` says which one is
missing. So does the line `gc_waits` in the log, when `gc_enabled` is on.

## When another process collects the store

A pynixd in a container can share the store of its host. It then does not see where most roots
of the host point, such as `/run/current-system`, and the running system would count as
garbage. Set `gc_elsewhere` on the store, and let the host collect. pynixd then deletes nothing
there: `nix store gc` is an error for each client, and `min-free` starts no collection.

When that other process is a pynixd too, [say which of the two moves the schema](upgrades.md#two-pynixd-on-one-store).

## Bound a store in a bucket

When [the whole store is in a bucket](s3.md), there is no disk to measure, and a
bucket reports no size. `bucket_capacity` says how much the bucket may hold.
`gc_target_usage` and `gc_high_watermark` are then shares of it:

```{literalinclude} bucket-gc.nix
:language: nix
```

- `gc_target_usage` without `bucket_capacity` is an error. `gc_high_watermark`
  alone does nothing, and the log says so.
- Without `bucket_capacity`, only `gc_max_age` bounds the bucket.
- pynixd adds up the sizes of the objects that it knows. It lists the bucket every
  six hours to count the others, such as build logs.
- pynixd deletes a build log once its `.drv`, and every path built from it, is gone from
  the store. With a [cold tier](s3.md#a-cold-tier), it copies the log there first. It does
  so at each listing, so never without `bucket_capacity`, and only with
  `gc_allow_execute`. A log stays for at least one day.
- When the bucket refuses a delete, pynixd tries again: soon after, and at each
  listing. The object counts as used until it goes.

## Keep a copy in a bucket

With a cold tier, a path goes to an S3 bucket before it leaves the disk, and comes
back when a build needs it. [Store paths on S3](s3.md) shows the settings.
