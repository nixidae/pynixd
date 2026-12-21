# Delta transfer: send only the files the receiver lacks

Status: designed, 2026-12-21 (nixidae/nixidae#1976). Not built. The
decisions are at the end.

## The problem

A store path is the unit of transfer. One changed file gives a new store
path, and `stream_paths_store_to_store` sends its whole NAR again. A
Chromium source tree is about 12 GB. One patch to it sends 12 GB to each
builder, and the builder writes most of the 12 GB again.

A store with `auto-optimise-store` already holds each distinct file once,
under `.links/<nix32 of the file's NAR SHA-256>`. The name covers the type,
the executable bit and the content (`nar_fs.nar_sha256`, `_symlink_name`).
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
- A pynixd names the receiving op and the source ops only when its store
  has `auto-optimise-store`. Without it, a pynixd peer also takes the NAR
  route.
- No existing op, wire field or store format changes. A failed delta falls
  back to the NAR route for that path.

## Which stores can take part

The receiver must own its store directory and keep `.links`: a pynixd
engine store (`managed = true`) with `auto-optimise-store`. A pushing
sender only reads files, so any pynixd store with files can push. A pull
source must be an engine store with `auto-optimise-store` too: without the
`.links` index, each `QueryManifest` would hash the whole path. A Nix client
and a nix-daemon receiver speak none of the ops; they keep the NAR route.
A bucket store has no files and is out.

In croshome on 2026-12-21:

- dynhetz and hetztop: `managed = true` and `auto-optimise-store = true`.
  Both can receive.
- shitbox: `managed = true`, and no `auto-optimise-store` in its
  configuration. It can send. It cannot receive until it optimises.
- sg1's pynixd and its reverse builders: their configuration is not in
  croshome. A reverse builder runs `nix-daemon --stdio`, which forwards to
  the builder's pynixd, so the ops reach it.
- Provisioned builders (`nix/installer/install.py`): `managed = true`, and
  `auto-optimise-store` only through `--extra-conf`.

The Chromium tree goes from dynhetz to provisioned AWS builders, which
start with a store remembered from earlier instances. That store must
keep `.links`, so the builder needs `auto-optimise-store`.

## The shape

### Push: the local store sends to a remote pynixd (builder inputs)

One extension op, `AddDelta(info, manifest)`, with an answer in the middle.
Both ends are pynixd, so the op may do what Nix's ops do not:

1. The sender writes the request and the manifest: the NAR's tree, with
   each regular file and symlink given by its digest instead of its content.
   Small files may stay inline (threshold to measure).
2. The receiver creates a `TempDir` (as `stage_into_place` does), makes the
   directories, and `link(2)`s each digest it holds from `.links` into its
   place. Each refusal that `nar_fs._HIT_REFUSED` names (`ENOENT`,
   `EMLINK`, `ENOSPC`) and each size or type that does not match (as
   `_place_held` checks) is a miss. The receiver writes the indexes of the
   missing digests back on the same connection.
3. The sender writes the content of each missing digest once, framed, in
   manifest order. A digest that occurs twice in the path is sent once and
   linked for the rest.
4. The receiver checks each received file against its digest, hashes the
   finished tree, compares `narHash` (and the content address of a CA
   path), then places and registers it with the code that exists today.
   Then the usual stderr stream and response.

The stage lives in the handler, so the handler's `finally` removes it, as
in `stage_into_place`. A handler that streams overrides `handle` and reads
`ctx.proxy.r` (`AddToStoreNar` does). The sender holds one pooled
connection for the op. The other shape is two ops with the stage held in
the session; it needs a stage id and a lifetime rule, and gains nothing.

### Pull: the local store takes from a remote pynixd (builder outputs, backend pulls)

One connection carries the pull:

1. Extension op `QueryManifest(path)` (117): the source holds the path for
   the session, as `AddTempRoot` does, and answers the manifest of step 1
   above. The pool closes the connection after the pull, so the root is
   the pull's alone.
2. The local store stages it as in step 2 above, with no round trip.
3. Extension op `ReadFiles(path, positions)` (118): the framed contents of
   the missing files. A position is the index in the manifest's items of
   the first regular file with a missing digest. The source maps it with a
   scan alone and hashes nothing, so `ReadFiles` keeps no state between
   the two ops. It refuses a position out of range, one given twice, and
   one that is not a regular file, before `STDERR_LAST`. The local store
   sends no `ReadFiles` when it lacks no file. Then step 4 above.

A failure after `STDERR_LAST` ends the session, as in `NarFromPath`. A
failure of the local stage leaves contents unread, so the pool closes that
connection: draining the rest could mean gigabytes.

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

- **Stage.** `add.Stage` is a function from a staging directory to
  `Staged`. A third stage beside `nar_stage` and `tree_stage` builds the
  tree from a manifest, hits and received files. `refuse_nar`,
  `refuse_ca`, `_move_into_place`, `link_named` and `LinkTables.record`
  stay as they are. The received files go into `InlineLinks.missed`, so the
  placement links them by name without reading them again. The stage is
  one call on a worker thread. It calls `fetch` once with the digests it
  lacks, and `fetch` sends the miss list to the peer and gives the stage
  a reader of the contents (`manifest.Fetch`).
- **Payload.** The engine's add takes one `payload.Payload`: a `Nar`, a
  `Tree` or a `Delta`. A content with no files (a bucket) takes a `Nar`
  only. So a delta goes through the same path lock, checks and
  registration as a NAR import (`EngineWrites.add_delta`).
- **Who takes a delta.** `Store.takes_deltas`. An engine store takes one
  when it keeps files, has `auto-optimise-store` and a database that
  writes. A daemon store takes one when its peer named `AddDelta` in the
  handshake. pynixd names the receiving ops (`DeltaSinkRequest`) only when
  `delta_sink(local_store)` answers, and nix-daemon names none. A relay
  takes no delta: its daemon would need the exchange forwarded.
- **Sender.** `StoreEngine.outgoing(path)` scans the path's files and
  names each one from the index (`manifest.Outgoing`).
  `DaemonWrites.add_delta` sends it and answers the bytes of the files
  that crossed.
- **Source.** A daemon store gives deltas (`Store.gives_deltas`) when its
  peer named `QueryManifest`. pynixd names the source ops
  (`DeltaSourceRequest`) only when `delta_source(local_store)` answers: an
  engine store with files and `auto-optimise-store`.
  `daemon_delta.pull_delta` stages the path into `delta_sink`'s store and
  answers the bytes of the files that crossed.
- **Transfer.** `_stream_checked` keeps the references-first order. It
  splits the ordered list into runs: a path at or above the threshold, with
  a source and a sink that can, goes by delta; each run of other paths
  stays one `AddMultipleToStore`. `Flights`, the self-heal rounds and
  `remember_copied` apply per path as now. The metrics count the bytes that
  crossed, not `nar_size`.
- **Fallback.** Any error in the delta route sends that path's NAR. A
  failed `narHash` check after a delta also falls back once, and is logged.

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

Proposed: the delta ops carry the codec in the request (`none` or
`zstd`), so each transfer chooses. Default zstd level 1, threads from the
sender's free cores, for the manifest and the file stream; a store setting
turns it off for a fast local link.

## Out of scope

- `repair`: it must check every entry, as `Placement.inline_links_dir` says.
- A relay receiver. It could rebuild the full NAR from its `.links` and
  feed it to its nix-daemon: that saves the network and not the write.
  Later, if a relay hop carries large paths.

## Decisions

User, 2026-12-21:

1. Pins: hard links into the stage, not temp roots on the owning paths.
2. `narHash`: the receiver always reads and checks the finished tree.
3. The hop: dynhetz to provisioned AWS builders with a remembered store.
4. One `AddDelta` per large path, not one op for a closure. A query op
   and a send op would need the stage held between them, or the pins
   would lapse. The transfer sends references first, so a file that two
   paths share is a hit for the second. A batch op (many manifests, one
   miss list, one stream) saves one round trip per path. It waits until
   step 6 shows that latency matters on the real hop.

Open:

5. The threshold: measured on that hop. Start at 64 MiB of NAR.
6. The Chromium tree's file count, which sets the per-file terms above.
7. Compression: zstd level 1 on by default, off per store (proposed).

## Steps

1. Done: manifest format and the sender (index, check, hash fallback),
   with a round-trip test: manifest plus contents gives the same NAR.
2. Done: the manifest stage, with tests for a hit, a miss, a duplicate
   digest, both orders of the race with the collector, a corrupt entry and
   a wrong digest.
3. Done: push, `AddDelta` (op 116), and pull, `QueryManifest` (op 117)
   and `ReadFiles` (op 118). Administrators only, named in the handshake
   only with `auto-optimise-store`. Tests show a store without it, and a
   nix-daemon peer, name no delta op.
4. The transfer split, fallback and metrics.
5. A vivarium test with two pynixd guests and engine stores. One changed
   file in a large path: it asserts the bytes that crossed, compares the
   time with the NAR route, and runs a collection on the receiver while a
   delta is staged.
6. Measure on the real hop and set the threshold.
