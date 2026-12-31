# A pool keeps its inputs in the bucket

Status: built 2026-12-30, after two reviews of this page. One edit wrote 5 inputs, 0.78 GB, in 18 s. nixidae/nixidae#2465, nixidae/nixidae#2457.

A new machine of a pool gets the inputs of its first build. What no cache
has comes from the controller, over the internet. This page says how a
machine puts such inputs into the [bucket of the pool](cache-in-a-bucket.md),
so that the next machine reads them inside the region.

## Why

A one-line edit of Domicile's engine on a new machine, 2026-12-30. The inputs
took 122 of 312 s. Another build used the machine at the same time, so the
numbers are too high by an unknown amount.

| step, one after the other | seconds |
| --- | --- |
| substitute: cache.nixos.org and the bucket | 43 |
| fetch one fixed-output input of 0.3 GB, which this build does not read | 29 |
| push from the controller: `rust-src` (0.4 GB), `lld` and small paths | 50 |

The bucket has 21 paths of `results/`, compilers among them. They came as
references of a large result (`LargeResults`), or as a fetched source that is
larger than `publish_from` itself. The rest is too small for `publish_from`,
and no large result refers to it.

exists: `pynixd/large_results.py` `LargeResults`, which writes the outputs of
a build and what they refer to. This page extends it. `GhaCacheStore` has an
upload queue in the background, and `ColdUploader` copies a whole store:
neither knows the inputs of one build.

## The change

After a build that passed, `LargeResults` also looks at the inputs of the
build. It does so in [the housekeeping](shared-pool-store.md#housekeeping),
after the answer. Under an older controller, or with
`housekeeping_seconds = 0`, it does so before the answer:

1. **Which paths.** Of the input closure, the paths with at least
   `inputs_from` NAR bytes, each with its own closure. A small path that such
   a path refers to counts too: without it, no machine can take the large
   one. `inputs_from` is a new option beside `publish_from`. Default: none,
   off. The trial pool gets 16 MB.
2. **Only what somebody vouches for.** A path is written when it has a
   content address or a signature. The controller signs what it built when it may vouch for it, and a
   push keeps the signatures. A path with neither is left out, and so is each
   path that refers to it, unless a cache has the unsigned one already. A
   controller without `secret-key-files` signs nothing: then only paths with
   a content address go.
3. **Ask, and tell "no" from "no answer".** The question for the rest is one
   that fails when a cache does not answer, as `ask_every_cache` of the
   substitution queue does. The usual question takes a cache that failed for
   one that lacks the path. When one cache gives no answer, the machine
   writes no inputs for this build. A large path that is there does not end
   the search: a rule of the bucket can delete a small reference before it.
4. **One path at a time counts.** Each path goes after all that it refers to
   (`referenced_first`), and is visible at once. A limit of time that ends
   the work keeps what is done, and the next build goes on from there.
5. **Asked once.** The process remembers each path that a cache has, that it
   wrote, or that it left out. A second build on the machine costs one query
   of its own database, and no question to a cache.

It runs under the conditions of the large results: a normal build that
passed, for a request that may answer for its derivation, with known output
paths. A build that only fetches an input of another build does not wait for
its own inputs.

A controller that does not wait for the housekeeping sees no work after the
answer, and ends the machine when it was idle for long enough, or at once in
a `single_use` pool. So the write is before the answer there, and the first
build with a new Chromium pin waits for about 0.8 GB. An edit writes nothing.

Inputs have their own pause after a failure, so that they never turn off the
large results. A wait counts as time of the build, so the first build of a
pin looks longer to the placement than it was, where the write is before the
answer.

### Trust

- **Who can write.** The machines of a pool take a path of the bucket without
  a check of its signature, as they do for large results. A machine that
  somebody took over can write any path there today, and the controller does
  not read this cache.
- **What a signature proves here.** The machine does not have the
  controller's public key, so it sees that a signature is there and not that
  it is right. The controller sent the path itself, over the connection that
  gives the machine its builds.
- **Who can read.** New: an input of one client's build stays in the bucket
  for as long as its rule says, and each later machine of the pool can take
  it for any client. So the option is for a pool whose clients may see each
  other's inputs. `docs/trust.md` says so in the same commit.

### Left out

- **The three steps beside each other.** With the inputs in the bucket, the
  fetch and the push are nearly empty.
- **An input that is fetched when the build reads it:** nixidae/nixidae#1846.

## Failures

| what | result |
| --- | --- |
| the bucket does not answer, or is slow | in the housekeeping: 60 s without a byte end it, and no build waits. Before the answer: at most 60 s for the inputs, and up to 30 s to end an upload in parts. A large result of the same build has its own 300 s before that. Then the answer, and a pause of 10 min for inputs alone |
| the machine is taken away in the middle | in the housekeeping, what is not done is lost, and the client has its result. Before the answer, the build is lost. Paths that were done stay |
| a second client waits for the same build, with a shorter limit | its limit can end its wait, for a build that passed. A line in the log at the start helps against a limit on silence |
| two machines write one path | the last one counts. Both have the path from the controller, so the bytes are equal |
| a rule of the bucket deletes an old path, or a reference of one | the next machine gets it from the controller, and writes it again |

## Tests

- A path that the controller pushed to machine one is substituted by machine
  two, and the controller pushes nothing for it.
- Not written: a path below the limit that no large one refers to, one that a
  cache has, one with neither signature nor content address, and one that
  refers to such a path.
- A large path is in the bucket and its small reference is gone: the
  reference is written.
- A path that was registered again, so that its row comes after the one that
  refers to it: the order is still right.
- The time ends after the first of two inputs: the first one is there, and
  the next build writes the second only.
- A public cache answers 503: nothing is written. A closed bucket: the same.
- The second build on the machine asks no cache.
- A failed write of inputs does not stop the write of a large result.

## Numbers to check

The same edit on a new machine that is alone, before and after: the seconds
of each step, and a list of the input paths over 16 MB that an edit changes.
The gain can be at most the 79 s of fetch and push, less the time to read
0.8 GB from the bucket.
