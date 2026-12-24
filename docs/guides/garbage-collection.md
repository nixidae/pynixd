# Collect garbage by last use

`nix store gc` deletes everything that no garbage collector root keeps. On a build
server that is almost the whole store, and the next build downloads it again.
pynixd has a collector of its own. It records when a client last named each path,
and deletes the paths that nobody used for a long time.

The collector needs a store that pynixd manages. Do
[Run without nix-daemon](no-daemon.md) first, and add this page's settings to it.
With nix-daemon behind pynixd, use the collector of Nix.

## What it deletes

A path goes only if both are true:

- it is dead: no root, no running process and no client holds it, and no live path
  refers to it;
- nobody named it for `gc_max_age` seconds, or the disk is over
  `gc_target_usage`.

Large paths that waited for a long time go first: the order is the size
multiplied by the idle time. A path cannot go before the paths that refer to it,
so it takes them along, and a pass counts their size too.

## Configure it

```{literalinclude} garbage-collection.nix
:language: nix
```

- `gc_max_age` is the age in seconds. Without it, the collector deletes only what
  a store with `gc_defer = true`, or the [cold tier](s3.md#a-cold-tier), also
  holds.
- `gc_target_usage` ends a pass. Below this share of the disk, a pass deletes
  nothing. Leave it out to delete every old path in each pass. A pass can also end
  above the target, when too few paths may go. When pynixd cannot read the usage, a
  pass deletes nothing.
- `gc_high_watermark` starts a pass between the hourly ones, when the disk is
  fuller than this. Keep it above the target: otherwise the target ends each of
  these passes before it deletes, and the log says so at the start.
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

## Keep a copy in a bucket

With a cold tier, a path goes to an S3 bucket before it leaves the disk, and comes
back when a build needs it. [Store paths on S3](s3.md) shows the settings.
