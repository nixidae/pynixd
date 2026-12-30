# Fast uploads to an S3 cache

Status: built 2026-12-30, after two reviews of this page. Not measured on a rented machine yet. nixidae/nixidae#2457, nixidae/nixidae#2465.

pynixd puts the NAR of a store path into an [S3 cache](cache-in-a-bucket.md)
as one stream. The steps take turns:

1. `dump_path` gives the NAR in pieces of 64 KiB at most, and starts a new
   piece at each file: 1,000 files of 3 kB make 2,001 pieces. Each piece costs
   one hop to a worker thread (`on_a_thread`), about 45 µs.
2. `_NarCheck` hashes the piece on the event loop. All uploads of the process
   share that one core with everything else on the loop.
3. One worker thread compresses the piece, hashes the result and cuts parts.

Only the parts travel beside each other. This page makes the pieces larger,
takes the hash off the loop, makes the steps overlap, and gives the
compression of a pool's machines more than one core.

## Decided

By the maintainer, 2026-12-30:

- Read, compress and send at the same time.
- Upload side by side where possible.
- No compression for files that are compressed already, or the fastest.
- Compress on many cores.

Stock Nix must still read the bucket: one object for each NAR, with its
narinfo.

## Numbers

Measured on dynhetz (16 cores, load 20 to 29), 2026-12-30, up to 1.2 GB of a
NAR in memory. A rented machine has other rates.

| step, MB/s of NAR | Chromium's source, `.tar.xz` | clang, few files | rust-src, many files |
| --- | --- | --- | --- |
| read (`nix-store --dump`, cache state not controlled) | 1,089 | 494 | 33 |
| one SHA-256 | 2,465 | 2,191 | 2,316 |
| zstd -3, one core (today) | 971 | 469 | 311 |
| zstd -3, 4 threads | 2,875 | 1,374 | 671 |
| zstd -3, 8 threads | 2,934 | 1,932 | 1,393 |
| zstd -3, 16 threads | 2,275 | 2,127 | 1,017 |
| zstd -1, one core | 4,660 | 575 | 562 |
| size after -3, after -1 | 1.00, 1.00 | 0.15, 0.18 | 0.20, 0.22 |

- 8 threads give 3 to 4.5 times one core. 16 give no more here.
- Level 1 passes compressed data through at 4.7 GB/s on one core.
- Level 1 on one core is no replacement for level 3 on 8: slower and larger.
- For many small files the read can be the slowest step by far.
- The size of a piece counts too: a model of today's loop with zstd -1 and
  the data in memory gave 346 MB/s with pieces of 64 KiB, and 802 MB/s with
  1 MiB.

## The change

The first three are right for every S3 cache, and cost next to no memory.

1. **Pieces of 1 MiB.** The thread that reads the NAR gathers them before it
   goes back to the loop. The place is `dump_tree` (`content.py`), between
   `on_a_thread` and `dump_path`: a larger `_CHUNK` does not join small files, and
   `on_a_thread` carries other streams too. All who read a NAR from the store
   get it. A NAR from a daemon comes in pieces of 1 MiB already. Cost: 1 MiB for
   each open NAR.
2. **The NAR hash on a thread**, for a piece of 128 KiB or more. Below that the
   hop costs more than the hash (45 µs against 26 µs for 64 KiB). `read` waits
   for the hash before it returns, so the refusal still comes before the last
   byte. `CheckedSource` (`nar_check.py`) works that way.
3. **Overlap.** `S3Bucket.upload` has a task group already. A reader task in it
   puts pieces into a stream that holds 2, and the loop that compresses takes
   them from there. An error of the reader goes to `failed`, as the error of a
   part does. The end of the group waits for a thread that still reads, so the
   caller closes the generator after that. Not `read_ahead`: it stands in for a group
   where a generator cannot have one, and gives up its task after 30 s.
4. **Threads for zstd, in a pool only.** A new field of the cache's spec,
   `compression_threads`: 0 by default, and 8 for `PoolResultsSpec`, but never
   more than the cores that the process may use. It counts for a NAR of 32 MiB
   or more. The result is one frame, which each zstd decoder reads. The cold
   tier stays at 0: it has 16 workers, so threads would take gigabytes and 128
   threads, and R2 takes one part a second for each object anyway.
5. **The level follows the data.** `S3Bucket.upload` reads the first 8 MiB from
   its source, which checks them, and compresses them at level 3. When they do
   not shrink by 5 %, the NAR goes at level 1, without threads. The sample goes
   first (`Prefixed`), so nothing is read twice. A NAR of 8 MiB or less has no
   sample and goes at level 3. Only for `zstd`, not for `xz` or `none`. The object is still zstd, so its name, its narinfo and
   the collector do not change.
6. **More parts at once for a pool.** `parts_in_flight` of `PoolResultsSpec` is
   32, as for downloads. Other caches keep 8, and R2 its limit for one key.
7. **A part is joined once.** Found while this was built: `Parts` grew one
   buffer to a part and cut it, at 436 MB/s for parts of 16 MiB. It keeps the
   pieces and joins them.
8. **A request that failed goes again**, three times at most, with 0.5 s and then
   1 s between: a part, the one PUT of a small NAR, the narinfo, and the start
   of an upload in parts. Only for `CacheFault.transient`, which has 429 too,
   the answer of R2. Today one such answer ends the publication, and the
   pool's cache then pauses for 10 minutes. Each try enters `writing` again,
   for R2's limit for one key, and signs again, for a new date. A part with the
   same number replaces the first one. The request that completes an upload in
   parts does not go again: when only its answer was lost, S3 says that the upload does not exist.
   A part that gets no answer at all is ended by the time limit of its caller.

### Memory

Measured, zstd at level 3 with 8 threads: 178 to 223 MiB for one stream. Data
that does not shrink comes out in one block of up to 138 MiB at the end, which
is one more reason for step 5. A NAR that shrinks at its start and not after
still does that: its last block waits outside `parts_in_flight`, once for each upload.

A pool's machine uploads 4 paths at once: 0.9 GiB for zstd and 0.5 GiB for
32 parts of 16 MiB. It has hundreds of GiB. With `compression_threads = 0`
a cache holds a few MiB more than today, for the larger pieces.

A process that asks for too much is no error that pynixd sees: Linux gives the
memory, and the kernel then ends a process, maybe pynixd with its builds. So
the bound is in the numbers above, and not in a failure.

### Left out

- **More cores for the hashes.** One path's NAR hash is one core, at more than
  2 GB/s.
- **Many small files read side by side.** The walk of a NAR is in order. It
  gets a measurement on a rented machine first: a path that was just written
  is in the page cache.

## exists

- `read_ahead` in `pynixd/store/binary_cache.py`, for downloads. Step 3 says why not.
- `CheckedSource` in `pynixd_store/nar_check.py`: a hash on a thread before the last byte.
- `S3Bucket.upload` in `pynixd/store/s3_bucket.py`: the parts and their limit.
- `read_up_to` and `Prefixed` in `pynixd_store/source.py`: the sample.
- `compressor` in `pynixd/store/s3_upload.py`: the one place that picks zstd.
- `builder/tree_worker.py` packs a tree on all cores. It writes packs, and no
  NAR, so stock Nix could not read them.

## Failures

| what | result |
| --- | --- |
| the reader fails while a piece waits | the error reaches the upload as itself, and the multipart upload is aborted, as today |
| the upload is cancelled | the group ends the reader, then the caller closes the NAR. A thread that reads or compresses still ends its piece |
| S3 answers 503 for a part | the part goes again, then the upload fails as today |
| the first 8 MiB mislead | the object is larger or slower than it could be, and right |

## Tests

- A NAR of 32 MiB and more, and a small one: stock `zstd -d` gives the same
  bytes, and `nix copy --from` takes the path.
- Data that does not shrink goes at level 1 from 8 MiB on. Other data, and each
  smaller NAR, goes at level 3.
- A read that blocks while a piece compresses: both run at the same time.
- A failed read, a failed part and a cancel each leave no task, no open
  file and no multipart upload. A cancel while a read blocks too, and the
  error that comes out is the first one.
- A NAR with a wrong hash commits no object.
- A part that gets one 503 arrives. One that gets only 503 fails the upload.
- The cold tier's cache makes no zstd threads.
- The held memory stays under the bound with a slow bucket.

## Measured

From the store to finished parts on dynhetz, without a network, best of three at
a load of 20 to 40, in MB/s of NAR:

| | before | now, one core | now, 8 threads |
| --- | --- | --- | --- |
| Chromium's source | 560 | 777 | 813 |
| clang | 354 | 443 | 964 |
| rust-src | 174 | 262 | 289 |

`rust-src` now waits for the read of its files, which `dump_path` gives at
500 MB/s. The first column is from another minute than the others.

## Measure

On a rented machine: the 16 paths and 7.4 GB that took 27 s, and the rate of
each step in the log of the upload.
