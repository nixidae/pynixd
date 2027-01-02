# The life of a store path

A store path comes into the store once, is read many times, and is deleted when
nothing needs it. This page follows one path through that life. It also shows how
pynixd keeps bad paths out, and why a path does not disappear while you use it.

## The words

[How pynixd works](index.md) explains the main words: valid, reference, closure,
NAR, signature, GC root, temporary root, relay and managed store. This page needs
two more:

- **Path info**: the facts about a path in the database. They are the hash and the
  size of its NAR, its references, its signatures, and the derivation that made it.
- **Content-addressed**: a path whose name comes from its content. pynixd can check
  the name against the files, so such a path needs no signature. A source file that
  you add is one.

```{graphviz} path-life.dot
```

Blue is a client, green is pynixd, purple is another machine, yellow is data on the
disk, and red is the end. A dashed arrow is data that a step reads.

## A path comes in

There are three ways in:

- **A client adds it.** `nix copy` does this with finished packages. Nix also does
  it before each build, with your sources and the derivations.
- **pynixd downloads it** from a substituter.
- **A build makes it**, on this machine or on a builder. pynixd copies the outputs
  that are needed here back from a builder.
  [One build, from the queue to its outputs](build-derivation.md) shows both.

The steps below are for a client that adds a finished path to a managed store. A
download takes the same steps.

```{graphviz} add-path.dot
```

1. **The client sends the path info**, and then the NAR. pynixd knows what must
   arrive before the first byte of it.
2. **pynixd holds the path**: it makes a temporary root for this client. The
   garbage collector now leaves the path alone, also while it is not complete.
3. **pynixd checks the signature.** One key from `trusted-public-keys` must have
   signed the path. A content-addressed path needs none. A trusted user can switch
   this check off, and an untrusted user cannot. For `nix copy` and for a download,
   steps 2 and 3 change places. The result is the same.
4. **pynixd looks if the path is valid already.** Then it throws the NAR away and
   is done. Otherwise it locks the path, so that two clients cannot write it at the
   same time.
5. **pynixd unpacks the NAR** into a temporary directory in the store. It computes
   the hash at the same time, and compares hash and size with the path info. A
   difference ends the add.
6. **pynixd moves the files to their final name.** It also gives them the owner,
   the permissions and the date that every store path has.
7. **pynixd writes the database**: the path info, and one row for each reference.
   All of it is written, or nothing. Each reference must be valid already, so a
   path never comes in before the paths that it needs.

**The path is valid only after step 7.** A crash before that leaves files that the
database does not list. Nobody uses them, and `nix store gc` deletes them.

*A source file or a derivation* is simpler. The client sends a name and the bytes.
pynixd computes the store path from them, and there is no signature to check.

*On a relay*, pynixd sends the path info and the NAR on to `nix-daemon` while they
arrive. `nix-daemon` does steps 3 to 7. pynixd holds the path for the client.

## A path is read

- **A client asks for the path info.** pynixd reads it from the database each time,
  because another program can change the same store. "This path is not valid" is a
  normal answer and no error.
- **A client asks for the files.** pynixd makes the NAR from the files while it
  sends it. Nothing is stored in between.
- **A client downloads over HTTP.** pynixd is then a binary cache. The client gets
  the path info as a small text file, with the signatures from the database, and
  then the NAR. When the local store does not have the path, pynixd asks its own
  substituters, and passes the NAR through without keeping it.
  [Serve a binary cache](../guides/binary-cache.md) shows the setup.

pynixd adds no signature when it serves a path. The signature is older: it came
with the path, or the daemon that built the path signed it with a key from
`secret-key-files`. A client that finds no key that it trusts refuses the path.

The garbage collector can delete an output that a builder still has. pynixd
remembers which builder made it, and reads the path there.

*On a relay*, `nix-daemon` reads the database and makes the NAR. pynixd passes both
on.

## A path is deleted

The garbage collector deletes a path only when nothing needs it. It does this:

1. **It locks the collector**, so that only one runs.
2. **It reads the roots.** These are the GC roots, the programs that run now, and
   the temporary roots of every client. A GC root is, for example, the link
   `result` that `nix build` makes, or a version of a NixOS system that you can
   still start.
3. **It looks for a path that no root needs**, directly or through other paths.
4. **It deletes the path from the database, and then the files.** A path goes before
   the paths that it refers to. So each path that is left still has its closure.
   A collection that stops between the two leaves files that nobody uses, and a later
   collection deletes them.

A client can ask for a new temporary root while the collector runs. pynixd then
tells the collector directly, and waits for its answer. So a path is either held or
deleted, and never deleted after the client was told that it is held.

A client that substitutes from pynixd asks for no temporary root. It asks whether a path is
valid, and copies it later. When pynixd manages the store, it holds each path that a client
names, and each output that it built for one, with what the path refers to, in two ways:

- *Until the client disconnects*, every collection keeps the path. pynixd names it in a
  second file of temporary roots, so the collector of another process reads it too. A
  client can still delete a path that it alone holds.
- *For 15 minutes after the last answer*, the collections that pynixd starts by its own
  rules keep it. The others do as Nix does, and delete it.

There are three ways to start a collection. `min-free` and `max-free` are settings
in `nix.conf`, and `min-free` is off by default.

| Start | What it deletes | Which store |
| --- | --- | --- |
| `nix store gc` through pynixd | everything that nothing needs | both; on a relay, `nix-daemon` does it |
| The disk has less than `min-free` when a client adds a path, or while a build runs | the same, until `max-free` is free | both; on a relay, `nix-daemon` does it |
| pynixd itself, each hour, or when the disk passes a limit that you set | of that, what nobody used for a long time; more of it when the disk is too full | managed store only |

The last one deletes nothing until you set an age with `gc_max_age` and allow it
with `gc_allow_execute`.
[Collect garbage by last use](../guides/garbage-collection.md) explains it.

## When something fails

| What is wrong | What you see | What is in the store |
| --- | --- | --- |
| No trusted signature | `lacks a signature by a trusted key` | nothing new |
| An untrusted client records the output of a content-addressed derivation, with no trusted signature | `cannot register realisation … because it lacks a signature by a trusted key`. `require-sigs = false` switches the check off. | nothing new |
| The NAR has another hash than the path info says | `error:` with both hashes | nothing new |
| A reference is not in the store | `path '…' is not valid` | nothing new |
| The client disconnects in the middle | | nothing of the path that was on its way; the paths before it stay |
| One path of many fails in `nix copy` | the error of that path | the paths before it stay |
| You delete a path that something needs | `Cannot delete path`, on a managed store with the reason | the path stays |
| pynixd cannot read a file while it sends the NAR | The answer has already begun, so the error text lands in the NAR, and the connection closes. The client reports a damaged NAR or a lost connection, not the reason. nixidae/nixidae#2124 | the path stays; `sudo nix store verify` can find the damage |
| The machine or pynixd stops without a clean stop, on a managed store | `unclean_stop_checked` in the log of the next start, with the lists `removed` and `kept` | see below |

**Before pynixd opens a managed store, it checks what a power loss can have damaged.** It looks for
the files of every valid path, and hashes the paths that had no sync to the disk yet: the
[table `PynixdUnsynced`](store-database.md#pynixdunsynced) names them. After a clean stop there are none. When
another pynixd runs on the store, as in a hand-over, the machine did not stop, and pynixd checks nothing. A path with
missing or damaged files stops being valid, so Nix can build or download it again. If a
good path refers to it, it stays valid, and the log names it in
`unclean_stop_damaged_path_kept`. Repair that one with `sudo nix store repair <path>`.
A path whose files cannot be read stays too, and the log also names it in
`unclean_stop_path_unreadable`: look at the disk first.

The check can take minutes. It then logs its progress every 30 seconds in
`unclean_stop_check_progress`, and pynixd asks systemd for more time: systemd ends the start
when 30 minutes pass with no path done.

Paths that nix-daemon or another Nix program registered have no row in that table. If one of them
wrote the store before a power cut, run `sudo nix-store --verify --check-contents`. It reads
the whole store, and names each damaged path.

**If a sync fails**, the log says `background_sync_failed`. The disk refused data that Linux had promised to
write. pynixd then syncs each new path by itself, and the next full start checks the paths of that time.
Look at the disk, and then restart pynixd.

If the store directory has none of the valid paths, pynixd removes nothing and logs
`unclean_stop_store_directory_empty`. The usual cause is a file system that is not
mounted. Mount it, and restart pynixd: it then does the check.

## Where in the code

`pynixd-store` is a package of its own, in the directory with the same name.

| Step | File | Definition |
| --- | --- | --- |
| In 1: one path, many paths | `pynixd/handlers/add_to_store_nar.py`, `pynixd/handlers/add_multiple_to_store.py` | `AddToStoreNarHandler`, `AddMultipleToStoreHandler` |
| In 1: a source file or a derivation | `pynixd/handlers/add_to_store.py` | `AddToStoreHandler` |
| In 2: temporary roots | `pynixd-store/src/pynixd_store/temp_roots.py` | `TempRoots` |
| Managed store or relay | `pynixd/write_router.py` | `EngineWrites`, `RelayWrites` |
| In 3 | `pynixd-store/src/pynixd_store/signing.py` | `check_signatures` |
| In 4 | `pynixd-store/src/pynixd_store/engine.py` | `StoreEngine.add_to_store` |
| In 5 and 6 | `pynixd-store/src/pynixd_store/add.py` | `stage_into_place` |
| In 7 | `pynixd-store/src/pynixd_store/register.py` | `register_valid_paths` |
| The sync each minute | `pynixd-store/src/pynixd_store/background_sync.py` | `BackgroundSync` |
| The check at the start | `pynixd/store/engine_store.py` | `EngineStore._start_sync` |
| Read the path info | `pynixd/store/engine_store.py` | `EngineStore.own_query_path_info` |
| Read the files | `pynixd/handlers/nar_from_path.py` | `NarFromPathHandler` |
| Read over HTTP | `pynixd/http_server.py` | `PynixdHttpServer.handle_narinfo`, `PynixdHttpServer.handle_nar`. Under `/zstd` [compressed](../design/compressed-cache.md) |
| The outputs that a builder still has | `pynixd/context.py` | `PynixdContext.output_locations` |
| Delete | `pynixd-store/src/pynixd_store/collector.py` | `Collection` |
| Keep what a client was told of | `pynixd-store/src/pynixd_store/asked.py` | `AskedPaths` |
| Delete: a root that arrives late | `pynixd-store/src/pynixd_store/collect.py` | `RootsServer` |
| Delete when the disk is nearly full | `pynixd-store/src/pynixd_store/autogc.py` | `AutoGC` |
| Delete by last use | `pynixd/gc.py` | `Collector` |
