# Keep the store database on PostgreSQL

A Nix store has a database that says which paths are valid. pynixd can keep it on a
PostgreSQL server, and not in the file `db.sqlite`. This is an experiment, and the
store must be [managed by pynixd](no-daemon.md).

Do this when you want [two pynixd on one store](#two-pynixd-on-one-store). For one
machine, `db.sqlite` is simpler: with PostgreSQL, no Nix command works while the
server is down.

## Move a store

```{literalinclude} postgres.nix
:language: nix
```

`conninfo` is a connection string of PostgreSQL. Do not write a password in it: every
user of the machine can read the settings. `passfile` names a
[password file](https://www.postgresql.org/docs/current/libpq-pgpass.html). Only its
owner may have access to that file, and pynixd runs as root.

A store that already holds paths needs a move. Make an empty database, and back up
`/nix/var/nix/db`. Then:

1. Switch to the new settings. pynixd restarts, and then it refuses to start: the
   store has paths, and the new database has none. The log names the command of
   step 3.
2. Stop pynixd, because it tries again every five seconds:

   ```console
   $ sudo systemctl stop pynixd
   ```

3. Move the database. The command reads the address from the settings, so it fills the
   database that pynixd opens:

   ```console
   $ sudo env PYNIXD_CONFIG=/etc/pynixd/pynixd.json pynixd store move-to-postgres
   ```

4. Start pynixd:

   ```console
   $ sudo systemctl start pynixd
   ```

Between the first step and the last one, no Nix command works.

The command prints how many rows it copied. It then renames `db.sqlite` to
`db.sqlite.moved-to-postgres`. It refuses when:

- a process has the store open;
- the new database holds rows, or belongs to [two pynixd](#two-pynixd-on-one-store);
- `db.sqlite` holds something that the command does not know, such as the records of
  content-addressed builds from Nix 2.34.

## What changes

- **Nix cannot open this store itself.** The module sets `store = daemon` in
  `nix.conf`, so the commands of root go to pynixd too. `nix --store local` finds no
  database.
- **The specialisation of `fallback` cannot serve the store**, because nix-daemon
  needs `db.sqlite`.
- **pynixd needs the server.** It waits 30 seconds for it at the start
  (`open_seconds`), and then fails. When the server runs on the same machine, start
  pynixd after it.
- **Back up the database on the server.** The store is of no use without it.

## Go back

No command moves the database back. `db.sqlite.moved-to-postgres` is the state before
the move, and does not know a later path.

A system from before the move finds no database, and pynixd refuses to start there.
`nixos-rebuild --rollback` then waits for the daemon. To return to a system with the
PostgreSQL settings, name its number:

```console
$ sudo /nix/var/nix/profiles/system-42-link/bin/switch-to-configuration switch
```

(two-pynixd-on-one-store)=

## Two pynixd on one store

Two pynixd can share one store, so that one takes over when the other fails. Only one
works at a time, the *holder*. The other one is the *standby*: it waits, and serves
nothing. In Kubernetes, nixkube sets this up:
[Run two pynixd](https://nixidae.org/nixkube/guides/high-availability.html).

Both use the same:

- [bucket](s3.md#the-whole-store-in-a-bucket), which holds the files;
- PostgreSQL database, with `postgres.lease` in the settings;
- keys: the SSH host key, the signing key of the bucket, and the key of the
  [reverse acceptor](reverse-builder.md).

The *lease* is a row in the database that names the holder. The holder renews it every
5 seconds. After a clean stop, the standby takes over in a few seconds. After a crash,
it first waits until the lease is over: about 25 seconds in all.

| `lease` | default | what it is |
| --- | --- | --- |
| `ttl` | 15 s | how long a renewal is good for. A holder that cannot renew stops at that time. |
| `renew` | 5 s | the time between renewals; less than `ttl` |
| `grace` | 10 s | how much longer a standby waits after a crash; more than `bucket_seconds` |
| `bucket_seconds` | 5 s | the time limit of a delete in the bucket |

Give both the same values. Longer ones survive a longer interruption of the database,
but a takeover after a crash is slower.

A holder that loses the lease ends with the exit status 75, and must start again as a
standby. The database refuses each write of an old holder, so two pynixd never write
at the same time.

The lease protects only pynixd. When PostgreSQL or the bucket is down, the store is
down.

### What a takeover does

| What | At a takeover |
| --- | --- |
| A `nix` command | It fails. Run it again: Nix does not connect again by itself. |
| Another pynixd that uses this one as a builder or a store | It connects again and repeats the build. It waits up to `unreachable_wait` of its store entry, 600 seconds by default. |
| A build that runs | It starts again when a client asks again. |
| A path that is in the store | It stays. |
| A [reverse builder](reverse-builder.md) | It connects to the new holder. After a crash that can take a minute longer: [make it faster](#a-reverse-builder-of-the-pair). |
| A [machine that pynixd started](cloud-builders.md) | It ends, with its builds. |

### Rules

- **An upgrade is a takeover.** With a lease, pynixd always restarts, and never
  [hands over](upgrades.md).
- **Move the database first, then add the lease.** The move refuses a database with a
  lease.
- **The lease stays.** After the first start with a lease, a pynixd without one cannot
  write to that database.

### Outside Kubernetes

Something must send the clients to the holder. Ask each pynixd on its HTTP port:
`/readyz` answers 200 on the holder, and 503 on the standby. `/healthz` answers 200 on
both. So a TCP proxy that checks `/readyz` can do it.

The systemd unit of the NixOS module is not made for a standby. It counts as started
only when pynixd takes the lease. Until then, a boot or a switch waits for it, and
systemd stops it at the start timeout.

### A reverse builder of the pair

A holder that freezes, or whose machine is lost, does not close the connection of a
builder. The builder leaves only when the holder did not answer for `keepalive_interval`
times `keepalive_count_max`, 60 seconds by default. Then it dials again, and waits longer
after each refused dial. Give the builder these settings, for a `ttl` of 15 seconds:

```nix
services.pynixd.settings.reverse_initiator = {
  keepalive_interval = 5;
  keepalive_count_max = 3;
  reconnect_max_delay = 5;
};
```

The builder then leaves a silent holder after one `ttl`, and dials every few seconds until
the standby has taken over. With another `ttl`, use a third of it for both times. Shorter
times make the builder leave during a short interruption of the network too, and its
builds start again. nixkube sets these three itself.

[The design](../design/upgrade-handover.md) explains the lease and has the
measurements, and [another page](../design/database-move.md) explains the move.
