# Delta transfer: send only the files the receiver lacks

Status: built: steps 1 to 5 below, and zstd. The decisions are at the end.
nixidae/nixidae#1976 is still open, for what may come next.
[Send builds to other machines](../guides/remote-builders.md) says how to turn it on.

## The problem

A store path is the unit of transfer. One changed file gives a new store
path, and `stream_paths_store_to_store` sends its whole NAR again. A
Chromium source tree is about 12 GB. One patch to it sends 12 GB to each
builder, and the builder writes most of the 12 GB again.

A store with `auto-optimise-store` already holds each distinct file once,
under `.links/<nix32 of the file's NAR SHA-256>`. The name covers the type,
the executable bit and the content (`nar_fs.nar_sha256`, `nar_fs.symlink_name`).
So the receiver can say which files of a new path it already holds, and the
sender can skip them.

## Measurements

dynhetz, btrfs, `.links` with 2.48M entries. The script and its output are
in a comment on nixidae/nixidae#1976. The first hash round read a cold
cache as far as a user can make one (no `drop_caches`).

| 41k-file source tree, 723 MB | value | per file |
| --- | --- | --- |
| files, unique digests | 38 851, 37 269 | |
| files with no `.links` entry | 2 (1.6 KB) | |
| manifest (name, kind, size, digest), raw / zstd | 2.56 MB / 1.22 MB | 66 B / 31 B |
| sender: walk, `lstat`, inode to digest (1) | 1.03 s | 26 µs |
| receiver: `link(2)` of every file (2) | 0.89 s | 23 µs |
| receiver: NAR hash of the tree (`dump_path`), cold / warm | 4.93 s / 0.94 s | 96 µs cold penalty |

1. From a map made by one listing of `.links` (1.1 s), not from
   `LinkTables.named` and the `stat` check below.
2. A floor: links into a fresh directory, not lookups in a 2.5M-entry
   `.links`. The user-owned stores under `~/dedup-bench` allow the real
   measurement.

A 6.8 GB tree of 9 large files hashes in 6.2-6.4 s in both rounds, about
1.1 GB/s. So the cold penalty follows the file count, not the bytes.

For a tree of B bytes and F files, one file changed:

| step | today (full NAR) | delta |
| --- | --- | --- |
| network | B | 31 B × F of manifest, plus the changed file |
| sender reads | B | nothing (the index names each digest) |
| receiver writes | the files above 64 KiB (67% of the bytes in the 41k tree) | the changed file |
| receiver reads to check `narHash` | nothing extra (hashed as it streams) | B / 1.1 GB/s, plus 96 µs × F when cold |
| per-file metadata | | 49 µs × F (walk and link) |

For Chromium, B = 12 GB gives 11 s of hashing plus the per-file terms. F is
not measured. On a WAN link (dynhetz to sg1 or to shitbox) the delta wins
by minutes. On 10 Gbit/s with a cold receiver cache, the check read can
cost as much as the network saves. A measurement on the real hop sets the
threshold.

## Compatibility with Nix

The delta route is an extra of pynixd, on stores with `auto-optimise-store`.
It changes nothing that Nix sees:

- The ops are pynixd extension ops. A peer uses them only when the other
  end named them in the handshake. A Nix client or nix-daemon names none,
  so it gets the NAR route of today, byte for byte.
- A pynixd names the delta ops only to an administrator, and only when its
  store has `auto-optimise-store`. Without them, a pynixd peer also takes
  the NAR route.
- No existing op, wire field or store format changes. A failed delta falls
  back to the NAR route for that path.

## Which stores can take part

The receiver must own its store directory and keep `.links`: a pynixd
engine store (`managed = true`) with `auto-optimise-store`. A pushing
sender and a pull source must be engine stores with `auto-optimise-store`
too (`gives_deltas`): without the `.links` index, each manifest would hash
the whole path. Delta transfer is an extra of a store that optimises, and
every other store keeps the NAR route. A Nix client
and a nix-daemon receiver speak none of the ops; they keep the NAR route.
A bucket store has no files and is out.

In croshome on 2026-12-21:

- dynhetz and hetztop: `managed = true` and `auto-optimise-store = true`.
  Both can receive.
- shitbox: `managed = true`, and no `auto-optimise-store` in its
  configuration. It neither sends nor receives a delta until it optimises.
- sg1's pynixd and its reverse builders: their configuration is not in
  croshome. A reverse builder runs `nix-daemon --stdio`, which forwards to
  the builder's pynixd, so the ops reach it.
- Provisioned builders (`nix/installer/install.py`): `managed = true`, and
  the installer turns on `auto-optimise-store` for a builder with a join
  ticket.

The Chromium tree goes from dynhetz to provisioned AWS builders, which
start with a store remembered from earlier instances. That store must
keep `.links`, so the builder needs `auto-optimise-store`.

A provisioned machine whose store ends with it (`instance_store`, or a
`store_volume` with `keep = false`) has the setting off. It takes and gives
no deltas, and the pool's `deferred_optimise` does nothing there. Its first build waited 12 s for 538 inputs with the setting and
6.6 s without (nixidae/nixidae#2478).

## The shape

### The ops

Each direction is two extension ops on one connection: a query, and an op
that moves the files. The query holds what the second op needs for the
rest of the session, and the pool closes the connection after, so nothing
held reaches another client. `pynixd/daemon_extensions/delta.py` defines
the four ops.

| Op | No. | Body | Answer |
| --- | --- | --- | --- |
| `QueryDeltaMissing(info)` | 116 | framed manifest | `valid`, then framed positions |
| `AddDeltaFiles(path, dont_check_sigs)` | 117 | framed contents | none |
| `QueryDeltaManifest(path)` | 118 | none | `STDERR_LAST`, then framed manifest |
| `ReadDeltaFiles(path)` | 119 | framed positions | `STDERR_LAST`, then framed contents |

A position is the index of a regular file in the manifest's items. The
receiver names each missing digest by its first file, so positions rise
strictly, and the contents come in that order. A source maps positions with
a scan alone and hashes nothing. Positions travel as little-endian 64-bit
integers in a framed stream, coded on a worker thread: in a wire model's
list, 500 000 of them took 62 ms of the event loop.

### Push: the local store sends to a remote pynixd (builder inputs)

1. `QueryDeltaMissing`: the sender writes the request and the manifest:
   the NAR's tree, with each regular file given by its digest instead of
   its content.
2. The receiver holds the path for the session, as `AddTempRoot` does. If
   the path is valid, it answers `valid` and nothing is open. Else it opens
   a delta (`pynixd_store.open_delta`): a locked `TempDir`, with the
   directories made and each digest it holds `link(2)`ed from `.links` into
   place (`manifest.link_hits`). Each refusal that `nar_fs._HIT_REFUSED`
   names, and each size or mode that does not match, is a miss. It answers
   the positions of the misses. The session holds one open delta; a second
   query replaces it.
3. `AddDeltaFiles`: the sender writes the content of each missing digest
   once, framed, in the order of the positions. It sends the body beside
   the read of the answer, as AddToStoreNar does.
4. The receiver takes the path's lock, checks validity again, moves the
   open tree into the add's stage, and writes the files into it
   (`manifest.write_misses`). Each must hash to its digest, and a byte past
   the last file is refused before the path registers. Then it hashes the
   finished tree, compares `narHash` (and the content address of a CA
   path), and places and registers it with the code that exists today.

The open delta takes no path lock and writes no row, so a peer that never
sends the files blocks no other add of the path. A failure in step 4 while
contents are unread closes the session: the sender reads the error beside
its send and stops, so a failure in the first file does not cost the rest
of a 12 GB send. A failure after the last byte is an error reply, and the
session goes on.

### Pull: the local store takes from a remote pynixd (builder outputs, backend pulls)

1. `QueryDeltaManifest`: the source holds the path for the session and
   answers its manifest.
2. The local store opens a delta as in step 2 above, with no round trip.
3. `ReadDeltaFiles`: the positions of the misses. The source refuses a
   position out of range or out of order, and one that is not a regular
   file, before `STDERR_LAST`, and then streams the contents. The local
   store sends no `ReadDeltaFiles` when it lacks no file. Then step 4
   above, with this connection's stream as the contents.

No error fits in a stream after `STDERR_LAST`, so a failure there ends the
session at once with nothing more written (`ResponseBroken`), and the
puller reads the end of the stream. A failure of the local stage leaves
contents unread, so the pool closes that connection: draining the rest
could mean gigabytes.

### What keeps each thing alive

| Thing | Held by | Until |
| --- | --- | --- |
| The path on the pushing sender | the caller, as for a NAR read | the push ends |
| The path on a pull source | the source session's temp root | the connection closes |
| The path being added | the receiving session's temp root | the session ends |
| A hit on the receiver | its hard link in the open delta | the add, or the session's end |
| The open delta's directory | the session (`DaemonProxy.open_delta`) | the add, or the session's end |

Both directions use one manifest format, one staging function and one
check. Only the wire ops differ.

## Who may call the ops

`Role.ADMIN` only, refused with `ClosingError` before `startWork`, as
`PynixdCollectGarbage` and `SignPathInfo` refuse. The reasons:

- A `.links` name is the NAR hash of a one-file path. A caller who knows a
  digest but not the content could add a content-addressed one-file path
  with that hash, have the receiver link the content, and read it back.
- The miss list tells the caller whether the receiver holds a given file.

An untrusted client keeps the NAR route. The peers that move large paths
(central and its builders) connect as admins.

## Where it plugs in

- **Open delta.** `StoreEngine.open_delta` links the hits into a locked
  `TempDir` (`manifest.link_hits`) and answers an `OpenDelta`, which the
  caller closes. It takes the hits from the store's own `.links`, whatever
  a session asks of `auto-optimise-store`: that option decides how the add
  places the files it writes.
- **Stage.** `add.Stage` is a function from a staging directory to
  `Staged`. A third stage beside `nar_stage` and `tree_stage`,
  `delta_stage`, moves the open tree into the stage and writes the received
  files into it (`manifest.write_misses`). `refuse_nar`, `refuse_ca`,
  `_move_into_place`, `link_named` and `LinkTables.record` stay as they
  are. The received files go into `InlineLinks.missed`, so the placement
  links them by name without reading them again.
- **Payload.** The engine's add takes one `payload.Payload`: a `Nar`, a
  `Tree` or a `Delta` (an open delta and a source of its files). A content
  with no files (a bucket) takes a `Nar` only. So a delta goes through the
  same path lock, checks and registration as a NAR import
  (`EngineWrites.open_delta`, `EngineWrites.add_delta`).
- **Who takes a delta.** `Store.takes_deltas`. An engine store takes one
  when it keeps files, has `auto-optimise-store` and a database that
  writes. A daemon store takes one when its peer named both push ops.
  pynixd names them (`DeltaSinkRequest`) only to an administrator, and only
  when `delta_sink(local_store)` answers; nix-daemon names none. A relay
  takes no delta: its daemon would need the exchange forwarded.
- **Sender.** `StoreEngine.outgoing(path)` scans the path's files and
  names each one from the index (`manifest.Outgoing`), each step that
  visits every file on a worker thread. `DaemonWrites.push_delta` sends it
  and answers the bytes of the files that crossed.
- **Source.** A daemon store gives deltas (`Store.gives_deltas`) when its
  peer named both pull ops. pynixd names them (`DeltaSourceRequest`) only
  to an administrator, and only when `delta_source(local_store)` answers:
  an engine store with files and `auto-optimise-store`.
  `daemon_delta.pull_delta` adds the path to `delta_sink`'s store, rooted
  by the caller's `WriteClient`, and answers the bytes of the files that
  crossed.
- **Transfer.** `delta_route.delta_route(src, dst)` gives a copy its delta
  route: a push when `src` gives deltas and `dst` is a daemon store that
  takes them, a pull when `src` is a daemon store that gives them and `dst`
  takes them, else none. `_stream_checked` keeps the references-first
  order and splits it (`transfer.runs`): a path whose NAR is at least
  `DELTA_MIN_NAR_SIZE` goes alone by delta, and each run of other paths
  stays one `AddMultipleToStore`. `Flights`, the self-heal rounds and
  `remember_copied` apply as before.
- **Metrics.** `pynixd_store_transfer_nar_bytes_total` counts every path's
  `nar_size`, a delta's too. Per peer and direction,
  `pynixd_store_delta_nar_bytes_total` counts the NAR bytes of the paths
  that went by delta, `pynixd_store_delta_crossed_bytes_total` the file
  bytes that crossed for them, `pynixd_store_delta_wire_bytes_total` the
  manifest and file bytes on the link after the codec, and
  `pynixd_store_delta_fallbacks_total` the deltas that failed.
- **Fallback.** `push_delta` and `pull_delta` raise every failure of the
  exchange as `DeltaError` (`delta.failing_as_delta`): a peer or a
  connection that breaks, a refusal, a digest or `narHash` mismatch. The
  copy logs `delta_fell_back_to_nar` and sends that path's NAR.
  Cancellation, and an error outside those classes (a bug), pass through.

## Pinning: why the receiver's hits cannot vanish

A hit is a hard link from `.links` into the flocked `TempDir`. The link
itself is the pin: the inode now has a name the collector does not delete.

- The collector skips a locked `tmp-` directory (`collector.py`,
  `lock_tmp_dir`).
- `collect.unlink_named` unlinks an entry when `stat` shows one link.
  If the stage links after that `stat` and before the unlink, the staged
  file keeps the inode and the content. Only the `.links` name goes, and
  the next `OptimiseStore` makes it again. If the stage links after the
  unlink, `link(2)` fails with `ENOENT` and the file is sent. Both outcomes
  are correct. `InlineLinks` hits have the same race today.

Temp roots on the store paths that own each digest are the other option.
They need a digest-to-store-path index. None exists: `PynixdLink` maps
inode to digest. Such an index must change on every import and every
collection, and a root holds the whole path when the transfer needs one
file.

On the sender, temp roots are the right tool: a pull roots the source path
on the remote for the session's life.

## Verification

SHA-256 does not compose, so file digests do not give `narHash`. The
receiver must read every byte of the finished tree to check it, as
`tree_stage` does. The alternative is to register a `narHash` that pynixd
never computed, which trusts that every `.links` entry still holds the
content its name says. The check also catches a stale sender index (an
inode that a collection freed and a new file reused). Proposed: always
check, and make the cold read faster with read-ahead on several threads.

## Sender digests

- `LinkTables.named(inodes)` gives the digest of each inode in one query.
  The table is best effort. Each answer is checked with one `stat` of
  `.links/<name>`: the same inode means the file is that entry.
- A file with no row or no entry (never optimised, `EMLINK`, an empty
  file): the sender hashes it.
- A sender with no index works too. It reads every file once to make the
  manifest, which costs what `read_nar` costs today.

## Compression

Measured on dynhetz, 2026-12-21: one zstd stream over a corpus's files,
read into memory first, so the numbers are the codec's alone. Single
thread unless marked. The script and its output are on
nixidae/nixidae#1976.

| corpus | codec | ratio | compress MiB/s | decompress MiB/s |
| --- | --- | --- | --- | --- |
| source tree, 33k files, 400 MiB | zstd 1 | 3.97 | 497 | 646 |
| | zstd -3 | 3.45 | 569 | 642 |
| | zstd 3 | 4.22 | 359 | 590 |
| | zstd 1, 8 threads | 3.96 | 1537 | 686 |
| | zlib 6 (SSH `compress`) | 4.02 | 54 | 357 |
| Chromium binaries, 540 MiB | zstd 1 | 2.93 | 318 | 558 |
| | zstd 1, 8 threads | 2.92 | 1384 | 595 |
| | zlib 6 (SSH `compress`) | 3.12 | 31 | 274 |
| gzip blobs, 6.2 GiB | zstd 1 | 1.00 | 423 | 640 |

A stream moves at the slowest of three rates: compression, decompression,
and the link times the ratio. So compression pays while the link is slower
than the codec:

- At 1 Gbit/s, zstd 1 moves source 4.0 times and binaries 2.7 times faster
  than raw bytes.
- At 10 Gbit/s, single-thread zstd 1 is slower than raw bytes (0.4 times
  on source). With 8 threads, decompression (about 650 MiB/s, one thread)
  sets the limit, near 5 Gbit/s.
- Compressed content (gzip, xz, images) gains nothing and costs CPU.
- SSH's zlib compresses at 31-54 MiB/s, which limits a link to 250-450
  Mbit/s. It is the wrong place to compress on a fast link.

For the Chromium case, the delta already removes almost every byte, so
compression acts on the manifest (2.1 times, see above) and the few
missing files. It matters when many files are missing: the first push to
a new store, and output pulls.

Each delta op carries a codec in its request (`DeltaCodec`): `NONE` or
`ZSTD`. pynixd asks for `ZSTD` when the peer names `pynixd-delta-zstd` in the
handshake, and for `NONE` otherwise. `ZSTD` is level 1 on one thread, for the
manifest and the file stream. The positions go uncompressed. Each frame
holds at most 1 MiB, and the receiver refuses a larger one before it
decompresses it (`pynixd/delta_codec.py`).

Not built: more threads from the sender's free cores, and a store setting
that turns zstd off for a fast local link.

## Out of scope

- `repair`: it must check every entry, as `Placement.inline_links_dir` says.
- A relay receiver. It could rebuild the full NAR from its `.links` and
  feed it to its nix-daemon: that saves the network and not the write.
  Later, if a relay hop carries large paths.

## Decisions

The maintainer, 2026-12-21:

1. Pins: hard links into the stage, not temp roots on the owning paths.
2. `narHash`: the receiver always reads and checks the finished tree.
3. The hop: dynhetz to provisioned AWS builders with a remembered store.
4. One delta per large path, not one op for a closure. The transfer sends
   references first, so a file that two paths share is a hit for the
   second. A batch op (many manifests, one miss list, one stream) saves one
   round trip per path. It waits until step 6 shows that latency matters
   on the real hop.
5. A query op and a files op in each direction, with the session holding
   the open delta and the path between them: the RPC stays one request and
   one answer per op. Names: `QueryDeltaMissing` and `AddDeltaFiles` for a
   push, `QueryDeltaManifest` and `ReadDeltaFiles` for a pull.
6. Compression: zstd level 1, with each peer that names it.

Open:

7. The threshold: measured on that hop. It is 64 MiB of NAR, a constant
   (`DELTA_MIN_NAR_SIZE`).
8. The Chromium tree's file count, which sets the per-file terms above.

## Steps

1. Done: manifest format and the sender (index, check, hash fallback),
   with a round-trip test: manifest plus contents gives the same NAR.
2. Done: the manifest stage, with tests for a hit, a miss, a duplicate
   digest, both orders of the race with the collector, a corrupt entry and
   a wrong digest.
3. Done: push, `QueryDeltaMissing` and `AddDeltaFiles` (ops 116, 117),
   and pull, `QueryDeltaManifest` and `ReadDeltaFiles` (ops 118, 119).
   Administrators only, named in the handshake only to an administrator
   and only with `auto-optimise-store`. Tests show a store without it, a
   client that is not an administrator, and a nix-daemon peer see no delta
   op, and that a collection between the two push ops frees no hit.
4. Done: the transfer split, the fallback and the metrics, with tests for
   a push and a pull through a copy, a path under the threshold, a refused
   push and a refused pull that fall back to the NAR, and a nix-daemon peer
   with no route.
5. Done: `internal.tests.delta-transfer`, QEMU guests. A sender and two
   builders that dial in, one with `auto-optimise-store` and one without.
   The builds push an 80 MiB tree and pull an output of the same size. With
   one file changed, 1 MiB crosses each way; over a 100 Mbit link the delta
   took 1.5 s and the NAR route 19.2 s. A collection deletes the only owner
   of the hits while the delta is open; the delta still lands with only the
   misses sent.
6. Measure on the real hop and set the threshold.
