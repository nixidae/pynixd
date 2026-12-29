# A client asks for a build

You run `nix build`, and pynixd is the daemon. At the end, the result is in the
Nix store, or you read why it is not. Between the two, pynixd finds out which
parts are there, downloads what it can, and builds only the rest. This page
follows that work.
[One build, from the queue to its outputs](build-derivation.md) continues where a
single derivation is ready to run.

## The words

- **Store path**: one entry of the store, such as `/nix/store/…-hello-2.12`. It is
  **valid** when the database of the store lists it. Its files are then complete.
- **Reference**: a store path that another one names, and so needs. A path with
  everything that it needs, directly or not, is its **closure**.
- **Derivation**: a build recipe, in a store path that ends with `.drv`. It names
  the program to run, its inputs, and its **outputs**: the store paths that it
  makes.
- **Build graph**: the derivations of one build, and which one needs the output of
  another. It has no cycles, so there is always one that can start.
- **Substituter**: another store that can have a path already. A download from it
  replaces the build. Most of them are **binary caches**, so this page says
  *cache*.
- **Wanted item**: what the client asks for. It is one or more outputs of a
  derivation, or a plain store path.
- **Goal**: pynixd's task "make this valid", for one wanted item or for one output
  of an input. Many goals run at a time.
- **Relay** and **managed store**: a store that `nix-daemon` keeps, with pynixd in
  front, and a store that pynixd manages itself.

## An example

`app` needs `lib` to run. A compiler builds both of them, and somebody built the
compiler: it has a derivation too, with more of the graph below it.

```{graphviz} build-paths-example.dot
```

You ask for `app`. What pynixd does depends on what is already made:

| What exists | Downloads | Builds |
| --- | --- | --- |
| `app` is in the store | nothing | nothing |
| a cache has `app` and `lib` | `lib`, `app` | nothing |
| a cache has `lib` and the compiler | both | `app` |
| a cache has the compiler only | the compiler | `lib`, then `app` |

In the second row, pynixd does not look at the compiler. It starts at the item
that you want, and goes down the graph only below an output that it must build. So
the work gets smaller with each answer from a cache.

## From the request to the result

```{graphviz} build-paths-request.dot
```

Blue boxes ask, green boxes are pynixd, yellow is data on the disk, and purple is
another machine. A dashed arrow is data that moves. Any step can fail.

1. **`nix` writes the derivations.** It evaluates your Nix files, and sends the
   derivations that the store does not have: of `app`, `lib` and the compiler. No
   build starts yet. [The life of a store path](store-paths.md) shows how a path
   comes in.
2. **`nix` asks what is missing.** This request is `QueryMissing`. pynixd walks
   the build graph and asks the caches, but it changes nothing in the store. It
   answers with the derivations to build, the paths to download, their total size,
   and the paths that nobody has. `nix` prints this as "will be built" and "will
   be fetched".
3. **`nix` asks for the build.** This request is `BuildPathsWithResults`, and it
   names the wanted items: "`out` of the derivation of `app`". pynixd does not use
   the plan of step 2, because the store can change between the two. It looks at
   everything again. Only the answers of the caches stay in memory for a while, so
   the second look is fast.
4. **pynixd starts a goal for each wanted item**, all at once. A goal decides what
   to do, and starts more goals for the inputs. The next section shows how. Two
   goals that need the same input wait for one goal: `app` and `lib` both need the
   compiler, and pynixd gets it once.
5. **A goal downloads a path that a cache has.** It asks the caches of the client
   at once. From those that have the path with a signature that the client trusts,
   it takes the one with the best priority. The paths that it needs come first:
   `lib` before `app`. So a path in the store is never without its closure.
6. **A goal puts a derivation on the build queue** when all the inputs are ready.
   The whole server has one queue. The page about
   [one build](build-derivation.md) shows how pynixd chooses a machine and brings
   the outputs back.
7. **The goal that waits goes on.** When `lib` is built, the goal of `app` has its
   inputs and puts `app` on the queue. Two derivations can build at the same time
   when neither needs the other.
8. **pynixd answers.** The outputs are in the store at this moment. The answer has
   a result for each wanted item that finished, in the order of the request. pynixd
   also keeps the paths from the garbage collector until the client disconnects.

## What one goal decides

```{graphviz} build-paths-decision.dot
```

Red is a failure; the other colours are as above.

1. **Read the derivation.** If the store does not have it, pynixd tries to
   download it.
2. **Is the output valid?** Then the goal is done. When the client wants more than
   one output, each one must be valid.

   A *content-addressed* derivation (step 5) does not name its output path. The store
   remembers the path for the derivation as it was built, with the real input paths
   in it. So pynixd works those out first, down to the bottom. It only reads for this,
   and starts no goal. [Its design](../design/answers-of-a-built-closure.md)
   has the rules.
3. **Does a cache have it?** Then pynixd downloads it, and never looks at the
   inputs. One known fault: a derivation can say that it must be built and not
   downloaded (`allowSubstitutes = false`). The plan that `nix` prints obeys that,
   and this step does not (nixidae/nixidae#2109).
4. **Make the inputs valid.** The goal starts a goal like itself for each output of
   an input that is not valid, and waits for all of them. This is the step down the
   build graph.

   One exception saves copies. When pynixd's machine can never do the build, for
   example because it has another system, an input does not have to come here. It is
   enough that a cache has it, or that the builder that made it keeps it. pynixd
   gets it when the build starts, if the builder lacks it. With `--fallback`, every
   input comes here first.
5. **Write the real paths into the derivation.** Most store paths are known before
   the build. The path of a *content-addressed* output is not: it comes from the
   files that the build makes. A derivation that needs such an output holds a mark
   in its place. The input exists now, so pynixd replaces the mark with the path.
   Nix calls this *resolution*.
6. **Is the output valid, or in a cache, now?** Step 5 can make the output path of
   this derivation known, or show that an equal derivation was built before. So
   pynixd looks again.
7. **Build it.** The goal puts the derivation on the queue and waits.

A *dynamic* derivation is itself the output of a build. pynixd first makes that
derivation, and then starts a goal for it.

A plain store path has no derivation. Only the store, a builder that still has it,
or a cache can give it. pynixd cannot build it.

## Two clients want the same item

Each request has its own goals, but the whole server shares some work:

- **One build for one derivation.** If the derivation is on the queue or already
  runs, the second request joins it, and both get the same result. The options of
  the first client apply to the build. A shorter time limit of the second client
  ends only the wait of that client.
- **One download for one path**, when both clients use the same caches.

The second client reads `waiting for lock on …`. These are Nix's words for "another
client's build runs already". Then it reads the whole build log from its first line.

**Build logs** go to each client that waits for the build, at the speed of that
client. A client that is slow, or that you stopped with Ctrl-Z, does not stop the build
or the others. pynixd sends the result only after the client has the log.

## When a build fails

An option such as `--fallback` is one that you give to `nix build`.

| What happens | What you see |
| --- | --- |
| `lib` fails to build | The error of `lib` with the end of its log. Then `Cannot build …app.drv`, `Reason: 1 dependency failed`. pynixd does not try `app`. |
| Nobody has a plain store path | `path … is required, but there is no substituter that can build it`. |
| A download starts and fails | `some substitutes for the outputs of derivation … failed`. pynixd does not try the next cache (nixidae/nixidae#2137). With `--fallback`, it builds the output. |
| A cache answers a question with an error | Nothing. pynixd continues as if the cache does not have the path. |
| A build machine fails | A line about it. pynixd tries again, on another machine first. The build fails only if none is left. |
| A build is too slow | `timed out after … seconds`, if you set `--timeout` or `--max-silent-time`. The time in the queue does not count. |

**The other builds of the request.** After the first failed build, pynixd starts no
more builds for the request. It still waits for the inputs of `app` that already
build. The answer then ends the builds that no other client wants, and it has no
result for an item that pynixd gave up. With `--keep-going`, pynixd builds
everything that does not need the failed output.

**What is finished stays.** Each path that became valid is in the store. The next
request finds it there, and continues from that point.

**The client goes away**, for example with Ctrl-C. pynixd sees the closed
connection, and ends the builds that no other client wants. One known fault: a build
can continue for nobody when a client that sent `BuildDerivation` waited for it too
(nixidae/nixidae#2110).

## The three build requests

| Request | Who sends it | What it names | A failed build is |
| --- | --- | --- | --- |
| `BuildPathsWithResults` | `nix build`, `nix run` | wanted items | a result in the answer |
| `BuildPaths` | `nix-build`, `nix develop`, `nix-store --realise` | wanted items | an error for the whole request |
| `BuildDerivation` | a Nix or a pynixd that uses this one as a builder | one derivation, and its text is in the request | a result in the answer |

The first two do the same work, and only the answer differs. `BuildDerivation` does
not use goals: pynixd does not walk down the graph, and does not ask a cache for the
output. The sender has decided that the derivation must be built, and has copied the
inputs. pynixd puts it on the queue, where it can join a build of another request.

## On a relay

The steps of this page are the same, but `nix-daemon` does not see the request of
the client. It gets single pieces of work, and two of them differ from a managed
store:

- **A downloaded path.** pynixd takes the cache with the best priority and does not
  check the signature. `nix-daemon` checks it, with the keys of its own settings. If
  it refuses the path, pynixd does not try the next cache, and builds the output
  (nixidae/nixidae#2137).
- **A build on this machine.** pynixd sends it to `nix-daemon` as a
  `BuildDerivation`.

`nix build --repair` makes a damaged path again. On a relay, pynixd sends that whole
request to `nix-daemon`. On a managed store, the goals do it.

## Where in the code

| Step | File | Definition |
| --- | --- | --- |
| The request arrives | `pynixd/proxy.py` | `DaemonProxy.execute` |
| One request, and the goals that it shares | `pynixd/goals/engine.py` | `GoalEngine` |
| 2: the plan | `pynixd/goals/query_missing.py` | `QueryMissingPlanGoal` |
| 3 and 4: the wanted items | `pynixd/goals/requests.py` | `BuildPathsWithResultsGoal` |
| What one goal decides | `pynixd/goals/ensure.py` | `EnsureDerivedPathGoal._ensure_flat_derivation` |
| A plain store path, a dynamic derivation | `pynixd/goals/ensure.py` | `EnsureDerivedPathGoal._ensure_opaque`, `EnsureDerivedPathGoal._ensure_nested` |
| Resolution | `pynixd/goals/resolution.py` | `resolve_derivation` |
| 5: a download, the caches | `pynixd/goals/substitute.py`, `pynixd/substitution_queue.py` | `SubstitutePathGoal`, `SubstitutionQueue` |
| 6: from the goal to the queue | `pynixd/goals/build_derivation.py` | `BuildDerivationGoal` |
| The queue, the shared builds and their logs | `pynixd/build_queue.py` | `BuildQueue`, `QueuedBuild` |
| A failure of an input | `pynixd/goals/ensure.py` | `EnsureDerivedPathGoal._refuse_a_failed_input` |
| An input that does not come here first | `pynixd/goals/ensure.py` | `EnsureDerivedPathGoal._lets_inputs_wait` |
| `BuildPaths` and its error | `pynixd/goals/engine.py` | `GoalEngine.build_paths` |
| `BuildDerivation` | `pynixd/handlers/build_derivation.py` | `BuildDerivationHandler` |
| The client goes away | `pynixd/hangup.py`, `pynixd/build_queue.py` | `wait_for_socket_hangup`, `BuildQueue.release_request` |
| What pynixd writes, and what `nix-daemon` does | `pynixd/write_router.py` | `EngineWrites`, `RelayWrites` |
