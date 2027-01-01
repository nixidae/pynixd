# One write a second to an object, only on R2

Status: built 2027-01-01, after two reviews of this page. nixidae/nixidae#1828, nixidae/nixidae#2498.

## The problem

Cloudflare R2 takes one write a second to an object, and answers more with 429. Its
limits page does not say if a part of an upload counts. Here it did: one NAR was
refused 106 times on 2026-12-02. `S3Bucket.writing` keeps to one a second: writes to one object never
overlap, and start `key_write_interval` apart. The default is 1.0 s for every
bucket that a configuration names, also for one that is not on R2.

sg1's central store is a bucket on the cluster's own Ceph, and sets no interval.
So a NAR goes there at one part of 5 MiB a second, and the client waits for it.

## Measured

Into sg1 from dynhetz, 2026-12-31 and 2027-01-01, from the spans of
`AddMultipleToStore` on sg1:

| what | time there | the gate's arithmetic |
| --- | --- | --- |
| 60 MB of random bytes, one path | 14.2 s; the last byte left dynhetz after 2 s | 13 s for 14 writes (12 parts, the start, the end), and 1 s before the signed narinfo |
| 60 MB of zeros, one path | 4.0 s with the client's start and end | 1 small PUT |
| one path set of 294 MB, seven times | 59.0 to 59.4 s | 58 s for 59 writes, and 1 s |
| Domicile, 1.6 GB, several builds of it | 138 to 145 s | about 136 parts, if it compresses to 0.7 GB |
| 342 sends under 100 kB | median 1.03 s | the narinfo twice: as sent, then with sg1's signature |

In these 42 hours 1,256 sends took 5,749 s. Eleven small builds of a phone's system
waited 140 s for Domicile, each time.

## The change

`key_write_interval` gets no number by default. Without one, the store takes it
from the host of its URL:

- a host that ends in `.r2.cloudflarestorage.com`: 1.0 s. R2 serves its S3 API
  there, with the account and maybe a jurisdiction in front (`ACCOUNT.eu.`), and
  the bucket in front of these with the virtual style;
- any other host: 0. The parts of one NAR go at once, up to `parts_in_flight`.

A number in the configuration wins, in both directions. `S3BinaryCacheStore` decides
it, not the spec: the store has read `endpoint_file` by then, and its URL is the
one that the requests use. `PoolResultsSpec` keeps its 0: a pool's bucket is on AWS. Its
URL can name another endpoint, and a pool on R2 would need the rule too; nobody has one.

Only the parts of an upload overlap. **Every other write to one object still waits for
the one before it**, with any interval: a PUT, a DELETE, and the start and the end of
an upload. And when a write got no answer, the next one to that object starts 1 s
after it (`LATE_WRITE_S`), as the interval does for every write today.

## What relied on the gate

The first version of this page let all writes overlap. Two reviews (2027-01-01) found
what then changes:

- **The parts of one upload:** nothing. S3 takes them in any order.
- **A narinfo and its NAR object in a bucket store:** nothing while the bucket answers.
  The path's and the object's lock hold around each write (`BucketContent.put`, `signed`,
  `remove_locked`).
- **The same, after a lost answer.** A client hangs up while its signature goes up. The
  lock is free at once, and another signature follows. When the server applies the first
  one last, the second signature is lost, and nobody sends it again. The pause makes this
  rare, as today. It does not exclude it.
- **A PUT or DELETE that aiohttp sent twice** is such a write too, as it does when a connection
  ends with no answer. The first DELETE can arrive later, and remove a narinfo that is new.
- **Build logs and realisations** have no lock but this one (`put_log`, `register_drv_output`).
- **A cold tier or plain cache** can upload one path twice at once. Today's gate covers
  requests, not uploads, so that is as before.

## Failures

| what | result |
| --- | --- |
| R2 behind a name of the operator's own (a proxy) | the store takes 0, and R2 answers 429. Each part goes again twice, then the upload fails with R2's text. The configuration sets 1.0 |
| Ceph or another server is overloaded by parts at once | the peak does not rise: `parts_in_flight`, 8, counts over the whole store, and eight NARs reach it today. One NAR now reaches it alone. A 503 goes again after 0.5 s and 1 s, then the upload fails. The configuration can set fewer parts, or an interval |
| an upload ends while parts are on their way | the server can finish a part after the abort, and keep it: up to 8 parts of 5 MiB for each ended upload, against one with the gate. A lifecycle rule for incomplete uploads removes them, as for a pool's bucket |
| a configuration that sets 1.0 already | no change |
| a hand-over between a release with the gate and one without | the interval is not in the store's key (`local_store_key`), so it goes on. The bucket store's locks hold across both processes |

Memory does not change: a part that waits at the gate holds its slot of
`parts_in_flight` today.

## Not in this change

- R2 itself stays at 5 MiB a second for each NAR: larger parts are nixidae/nixidae#1828.
- The narinfo of a new path goes up twice on a store that signs what an admin adds.
  Signed once before the first put, it would go once.

## Tests

`tests/unit/test_object_write_gate.py`, against a bucket in the test's own process:

- The interval by host, and a number in the configuration wins, 0 included.
- Three parts of one NAR are at the server together without an interval, and never two with one.
- A DELETE waits for a slow PUT of the same object, and not for another object.
- Two answered writes to one object have no pause between them.
- After a lost answer, a cancelled PUT, and a PUT or a DELETE that was sent twice, the next write waits.

`test_s3_upload.py` keeps the test of R2's rule.

exists: `S3Bucket.writing` (`pynixd/store/s3_bucket.py`), `PoolResultsSpec.key_write_interval`. None found for a default by server:
searched cloudflare, r2, is_r2, endpoint, provider in `pynixd/`, `pynixd-store/`.
