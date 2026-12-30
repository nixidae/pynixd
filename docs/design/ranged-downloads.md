# Large NARs in ranges

A store path comes from S3 as one request, and S3 gives one request about 85 MB/s. This page says how pynixd reads a large
NAR with many requests at once. nixidae/nixidae#2457.

## Why

A rented machine started empty and took a source of 4.3 GB from the bucket in its own region. That took 61 s of an edit
that took 514 s (2026-12-30). The network of that machine carries 50 Gbit/s. The source will have about 1 GB later, and the
compilers of the same build have 3.3 GB in 15 paths.

[AWS plans](https://d1.awsstatic.com/whitepapers/AmazonS3BestPractices.pdf) with 85 to 90 MB/s for each request, and says to
use many. pynixd already does this for the packs of a build tree, with `curl`. A NAR has one request.

Measured on dynhetz, busy with other work: nginx on the same host, TLS, 85 MB/s for each connection, an object of 2.1 GB,
one run each. The requests alone gave 92 MB/s with one and 1,370 MB/s with 16 ranges of 8 MiB. Threads in place of the event
loop gave the same. Followed by zstd on one thread, and SHA-256 with one plain write on another, 16 to 32 ranges gave 585 to
736 MB/s. That test has no delay before the first byte, which S3 has. A model with a delay of 100 to 200 ms takes 6.2 to 9.3 s
for 4.3 GB with 16 ranges, and 5.0 to 5.1 s with 32. So the default is 32, until a rented machine gives its own numbers.

The code that unpacks a NAR takes 880 to 970 MB/s when the NAR is one large file (measured from memory). So ranges are the first
limit for the source. A NAR of many small files unpacks at about 190 MB/s, and gains little past three ranges.

## What changes

`S3BinaryCacheStore` reads a NAR in ranges when all of these hold:

- the narinfo says that the file is larger than one range (`FileSize`). A narinfo without it means one request;
- `ranges_in_flight` of the store is more than 1;
- the store's owner still runs its background tasks.

Everything else comes as one request, as today, also a read that has no narinfo (`stream_object`). The object in the bucket does
not change, so stock Nix reads it as before. An upload does not change.

| setting of an S3 cache | default | |
| --- | --- | --- |
| `ranges_in_flight` | 32 | ranges at once, shared by the NARs that the store reads. `1` turns ranges off |

A range has 8 MiB, a constant.

## How a NAR is read

1. **The first range** goes out alone, with `Range: bytes=0-8388607`. Its headers give the size of the object
   (`Content-Range`) and its `ETag`. The next step does not wait for its body.
   - `206`: go on with step 2.
   - `200`: the server knows no ranges. This answer is the whole object, and pynixd reads it as today, with the limits of today.
   - `403` or `404`: the NAR is gone (`NarGone`), as today.
2. **A window.** pynixd keeps some ranges, in the order of the object, that are on their way or wait for the reader. Their number
   is the NAR's share: `ranges_in_flight` divided by the NARs that the store reads in ranges now, and never less than two.
   The share is counted again each time the reader takes a range.
3. **In order.** A range counts only when it is whole. The reader takes the first one, and pynixd asks for the next.
4. **The rest is as today**: one thread decompresses, one hashes and writes, and the hash of the NAR decides whether the path
   is good.

**No NAR waits for another one.** The share is a number, not a slot that somebody holds. So a client that reads slowly cannot stop
the others, and nothing can leak. With two ranges, a NAR is not slower than with one request: one is on its way while the
reader has the other.

**Memory.** With a constant number of NARs it is at most (`ranges_in_flight` + 3 × NARs) × 8 MiB, 640 MiB with 16 of them. A NAR that began
alone keeps its larger window until its reader took the surplus, so for a moment it can be more.

**The signature has threads of its own.** The signature of a request is made on a thread. Each NAR on its way into the store holds two threads
of the common pool of 40 while it waits for bytes. If the signature came from that pool, 20 NARs would wait for
ranges, and the ranges for a thread, without an end. So `S3Bucket.signed` has its own limiter. This helps an upload too.

### Failures

- **A range fails, or stops half way**: pynixd asks for that range again, with the attempts and the waits of today
  (`download-attempts`), counted for each range. This is new: today a NAR that stops after its first byte fails, as the reader has part of it.
- **A range is too slow**: under 1,000 bytes a second for 15 s ends the request, and it counts as a failure. The packs of a tree have
  the same limit. A range that is only slow, at 1 MB/s for example, holds up the ones behind it. AWS advises a
  second request for the slowest 1 %. That is not in this step. pynixd logs the slowest range of each NAR, so a real run shows whether it matters.
- **The credentials cannot be refreshed** at that moment: a failure that is tried again, as the old ones may still hold.
- **`403` on a later range** is an error of the cache, not a NAR that is gone: S3 answers so for a clock or credentials that are wrong. Its
  body says whether to try again. `404` is `NarGone`.
- **The attempts run out**: the reader gets the error of the first range that it lacks, bare and not in a group. The tasks of the ranges raise nothing: an error in a task
  of `Background` would end the store with all its downloads.
- **The object changed** between two ranges: another `ETag` or another size is a `CacheFault`. The hash of the NAR would find it too, but only at
  the end and with a wrong cause.
- **A wrong answer**: `200` for a later range, another range than asked for, no size in `Content-Range`, a `Content-Encoding`, or more bytes
  than asked for is a `CacheFault`. The request says `Accept-Encoding: identity`.
- **The reader stops** (a cancel, a full disk, a bad hash): the requests end, after the codec did.
- **The store closes** in the middle: the reader gets an error that says so. It never sees an early end, which would look like a damaged object.

### Structure

The ranges of one NAR run in one task group, inside one task of the store's `Background`, as a group cannot stay open
across a `yield`. `read_ahead` has the same shape. The new module `store/ranges.py` holds it: `RangedObject`, with `read(size)`. The codec's thread reads
from it as it reads from a socket today (`_SocketReader`), and an uncompressed NAR is read with the same method. It knows no HTTP: it gets a function that fetches one range.

exists: `builder/tree_worker.py` `Tools`, which fetches packs with `curl` inside a build's namespace, and unpacks each at once with no
order between them; `http_binary_cache.py` `_retrying` and `binary_cache.py` `read_ahead`, which this uses. None found that reads
one object in ranges: `Range`, `206`, `Content-Range`, `resume` in `pynixd`, `pynixd-store`, `pynixd-fuse`, issues of `source: pynixd`.

## Not in this step

- **Other HTTP caches.** `cache.nixos.org` and R2 take ranges too. First comes a measurement from dynhetz that shows a gain.
- **Independent zstd frames**, decoded on many cores, and a restore on more than one thread. That is the next limit, first of all for NARs of
  many small files.
- **Faster uploads.** They belong with the measurements of transfers between instances (nixidae/nixidae#2460).

## Proof

Unit tests against a local server that can fail on demand:

1. An object of several ranges comes out byte for byte, also when later ranges arrive first, and when the last one is short.
2. An object of one range or less gets one request with no `Range` header.
3. A range that breaks in the middle is asked again, and the NAR is whole.
4. The attempts run out: the bare error reaches the reader, and another NAR of the same store still works.
5. Another `ETag`, a later `200`, a later `403`, a wrong range: `CacheFault`. A later `404`: `NarGone`.
6. The server answers `200`: the NAR is whole, from one request.
7. A reader that stops half way leaves no request behind.
8. Two NARs, one with a reader that never reads: the other one has at least two ranges at once, and ends.
9. The number of ranges at once is the share.
10. The store closes in the middle: the reader gets an error, with zstd and without.
11. More NARs at once than half the threads of the pool, with a signature for each range: all end.

Then on a rented machine: the source against 61 s, the compilers, the delay of the first byte, and 16 against 32 ranges.
