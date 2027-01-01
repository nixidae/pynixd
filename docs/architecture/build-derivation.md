# One build, from the queue to its outputs

pynixd has a derivation to build, that is, a build recipe, and more than one
machine that can do it. At the end, the files that the build made are in pynixd's
store, and every client that asked has its answer. This page follows one build
between the two. It also shows what is different when a client sends the
derivation itself, as `nix` does to a remote builder.

**The inputs are ready before this page starts.** A build that needs the result
of another build is not in the queue yet. [A client asks for a build](build-paths.md)
shows how pynixd gets the inputs in the right order. Ready does not always mean
"in pynixd's store": step 4 has the exception.

## The words

- **Store path**: one entry of the Nix store, such as
  `/nix/store/…-hello-2.12`. A path is **valid** when the store's database says
  that it is complete.
- **Derivation**: a build recipe. It names the program to run, its arguments and
  environment, its inputs, and its **outputs**, the store paths that it makes.
- **Closure**: a store path and everything that it needs, directly or not.
- **Machine**: any computer that can do a build, the one of pynixd included. A
  **builder** is another machine that builds for pynixd.
- **System** and **feature**: what a derivation needs from a machine, such as
  `aarch64-linux`, or `kvm` for virtual machines.
- **Relay** and **managed store**: the two kinds of store that pynixd can have. On
  a relay, a `nix-daemon` does the work on the store. A
  managed store belongs to pynixd alone. [How pynixd works](index.md) compares them.
- **BuildDerivation**: the request "run this one derivation" of the protocol that
  a Nix client and a Nix daemon speak. The text of the derivation is in it.

## From the queue to the answer

```{graphviz} build-derivation.dot
```

Blue asks, green is pynixd, purple is another program, yellow is data on the
disk, and red is a failure. A dashed arrow is data that moves.

1. **The build goes in the queue.** The queue holds each derivation once. When a
   second client needs the same build, it joins the first: it reads the log from
   the start and gets the same answer. Only a check of an old build, or a repair,
   is an entry of its own.
2. **pynixd chooses a machine.** It looks at every build that waits, each time
   something changes: a build arrives or ends, a machine joins, or a busy machine
   gets room. The next section explains the choice. When every machine is
   busy, the build stays in the queue.
3. **This machine builds, or a builder does.** On a managed store, pynixd runs a
   local build in [its own sandbox](sandbox.md). On a relay, it gives the build to
   the `nix-daemon`. In both cases the outputs are already in the right store, and
   the program that built them signs them, if it has a key. For a builder, there are four more steps.
4. **pynixd protects the inputs there, then sends what is missing.** First it asks a
   machine of a [pool](../guides/cloud-builders.md) whether it has the outputs already,
   from an earlier build, or can download them from
   [the bucket of its pool](../guides/cloud-builders.md#keep-large-results-there-too). If so, pynixd sends nothing, and the machine answers step 5 at
   once. Else, and for every other builder, it tells the
   builder to keep the closure of the inputs, so that no garbage collection there
   deletes a part of it. It asks which inputs the builder has, and lets it
   download others from the caches in its own settings. Only the rest comes from
   pynixd.

   When pynixd's machine can never do this build, for example because it has
   another system, an input can still be in a cache or on the builder that made
   it. pynixd then gets the input now, and only if this builder lacks it. So an
   input that nobody needs here is not copied here. An output that another
   builder holds goes straight from there to this one. A setting also lets a builder
   download large sources itself ([design](../design/fixed-input-fetch.md)).

   A large path can cross as only the files that the other side lacks, here and in
   step 6. Both sides must be pynixd stores with
   [the right settings](#send-only-the-files-that-changed).
5. **The builder builds.** pynixd sends it `BuildDerivation`. The log comes back
   while the build runs, and goes to every client that waits. pynixd also keeps a
   copy, so `nix log` works here.
6. **pynixd copies the outputs back.** The builder keeps them until the copy is
   done. When a copy breaks, pynixd tries it again, three times in all.

   One exception: outputs can stay on the builder when only other builds need
   them, and pynixd's machine can never do those builds. The builder keeps them
   until the request ends. When something needs them here after all, pynixd
   copies them then. The [design of deferred outputs](../design/deferred-outputs.md)
   has the conditions.
7. **pynixd signs the outputs** with its own keys, if it has any. The signature
   says that the files come from this pynixd, so a client that trusts its key
   trusts what its builders made. When the store records which derivation made
   which output, pynixd signs that record too. pynixd does not sign the work of a
   machine that a client brought.
8. **Every client gets the answer.** This is last on purpose: a client that reads
   "built" can ask pynixd for the files at once.

pynixd also writes down how long the build took, and how much memory it used if
the machine reports it. pynixd's own sandbox does, and a `nix-daemon` does not. The
next choice for the same package reads that.

A build does not belong to one client. When a client leaves, the build continues
as long as another one waits for it. When nobody waits, pynixd stops it.

## How pynixd chooses a machine

It asks three questions, in this order.

1. **Which machines can build it?** A machine is out when it has another system,
   lacks a feature, is nearly out of disk, does not answer, or failed this build
   too often. Build pods are out while no node of the cluster takes one, and
   a builder in Kubernetes is out while its own node is cordoned or not Ready.
   On a reserved node, both are out for a build that does not ask for that node.
2. **Which one is best?** An idle processor is good. Pressure on processor and
   disk, builds that run there, and time to send the inputs are bad. For a small
   build with large inputs, the time to send them often decides.
3. **Does it have room now?** Each machine has a limit of builds at once. pynixd
   raises the limit while the machine is quiet, stops when the processor is busy,
   and cuts it when memory or disk is under pressure. When pynixd knows how much
   memory the build needs, it also prefers a machine with that much free. A machine
   at its limit can still take a few
   [builds of some seconds](../guides/remote-builders.md#when-a-build-does-not-start).

The limit of builds is a guess about the next build, and a guess can be wrong. So a
machine can also hold back an amount of memory from all of its builds
(`pressure.memory_floor_mb`). pynixd then moves one memory limit over the group of
builds, several times a second. The kernel enforces the limit, so a build that grows faster
than pynixd looks still meets it. When that limit is under 256 MiB, no build starts
there. When this is so for 10 minutes on each machine that can take a build, the
build may go to a build pod that is a last resort. The same holds for machines with too
little disk, and for machines that send no figures. A machine that is only full ends
this wait. In Kubernetes, pynixd can also tell the scheduler
how much its builds hold: it changes the memory request of a placeholder pod
(`pressure.pod_request`). [Where Nix builds run in
Kubernetes](../design/kubernetes-builds.md) has the reasons. Two more limits of the same kind make
builds give way to the other programs of a machine: one for the processor
(`pressure.yield_cpu`) and one for the disk (`pressure.yield_disk_ms`). And while builds run, pynixd can
keep the kernel from swapping out other programs (`pressure.swap_hold`).

Some builds have a rule of their own. A tiny build can say that it prefers the
local machine. A client can forbid builds on pynixd's machine with
`--max-jobs 0`. A check of an old build (`nix build --rebuild`) runs only here,
because only this store has the outputs to compare with. A trusted client can also
keep its builds off pynixd's machine and on a [cloud
pool](../guides/cloud-builders.md#which-builds-get-a-machine) (`pynixd-pool-only`), as long as no other client wants the
same build. Or it sends [a rule](../guides/build-routes.md), and pynixd asks the rule about each derivation
that it must build, before it builds the inputs. The rule can name pools or builders, and set the build's cores and time limits.
[Send builds to other machines](../guides/remote-builders.md) has the settings.

## The kinds of machine

After the choice, the steps are the same for each builder. They differ in how the
builder gets there.

| Machine | How it joins |
| --- | --- |
| pynixd's own | It is there from the start. |
| SSH builder | It is in the settings. pynixd connects to it. |
| [Reverse builder](../guides/reverse-builder.md) | It connects to pynixd, for example from a home network that pynixd cannot reach. It must finish one test build before it gets work. |
| A client's own machine | A trusted client names it in Nix's `builders` setting. It gets the builds of such clients only. |
| Kubernetes pod | pynixd starts one pod for one build. The pod connects to pynixd as a reverse builder, and pynixd deletes it afterwards. The [design of build pods](../design/build-pod-isolation.md) has the details. |
| Provisioned machine | A build waits and no machine takes it, so pynixd starts one, for example in a cloud. It connects as a reverse builder. |

## When a build fails

pynixd asks whose fault it is. A broken machine must not fail your build, and a
broken derivation must not go from machine to machine.

| What is wrong | What pynixd does |
| --- | --- |
| The connection breaks during the build | The build goes back to the queue. Other machines come first. After three failures of this build on one machine, pynixd does not try it there again. |
| pynixd cannot connect to the machine | This counts as no failure. Another machine takes the build. If there is none, the build waits up to `unreachable_wait`, 600 seconds by default, and then fails. |
| The machine says nothing for ten minutes, and does not answer a new connection | The build goes to another machine. |
| A machine that runs pynixd stops its sign of life. It sends one each minute while it works on the build | After 3 minutes, pynixd asks it for the outputs over a new connection. When they are all there, pynixd takes them and the build ends. Otherwise this counts as one failure, and the build goes back to the queue. |
| The machine stops in the middle of a copy | When it sends no byte of an output for 5 minutes, pynixd closes that connection and copies again, three times in all. When it takes no byte of an input for 5 minutes, it may wait for a lock, and that is right. pynixd opens a new connection to ask. If the machine answers, the copy goes on. If not, this counts as one failure, and the build goes back to the queue. |
| The machine has a fault, such as a full disk | The build goes to another machine that can do it. If there is none, the client gets the error. A builder on a node that is cordoned or not Ready does not count. |
| The build was killed, probably because memory ran out | pynixd tries again with half the processor cores, until one is left. |
| The build was killed at the limit over all builds, while other builds ran beside it | This counts no failure. The build waits for a machine with twice the memory it held. After 10 minutes, any machine may take it. After 10 such kills, the build goes elsewhere or fails. |
| The build was killed alone at the limit over all builds, and held less than half of what the machine had for builds at its best | Other work on the machine took the memory. The build waits in the same way. It does not go to a build pod that is a last resort, because the pod would take the same memory. |
| A build pod reaches its own memory limit (`limit_memory`) | The build starts again in a pod of twice the size. At the largest size (`pod_memory_bytes`), or when no node has room for a larger pod, it fails. |
| The build was killed with one core, or alone at that limit with more than half | The build goes to another machine that is there now. pynixd does not wait for one that may come. |
| A reverse builder says that it leaves | It gets no new build. Its builds end, pynixd copies their outputs, and then closes the connection. Nothing runs twice. |
| A reverse builder leaves, and its Kubernetes node is cordoned or not Ready | Its builds have 10 minutes (`reverse_acceptor.node_drain_seconds`). Then they go back to the queue and start again elsewhere. This counts as no failure. |
| Kubernetes takes the pod away | The build goes back to the queue. This counts as no failure. |
| Each node that fits the build pod is cordoned, not Ready, short of a resource, or about to go | Another machine takes the build. If there is none, the build waits, and the client reads why. It starts when a node takes pods again. The wait has no limit, and counts as no failure. |
| No node of the cluster fits the build pod, by its `nodeSelector` and the taints | This counts as a failure of the build pods. A wait would never end. |
| The build itself fails | The client gets the error and the end of the log. pynixd does not try again, unless the error looks like a fault of the machine. A download can also run again, because another machine may reach the server. |
| The outputs cannot be copied back | The build fails, with "pynixd could not collect the outputs". |
| The outputs stayed on the builder for other builds, and a client that asked later needs them, but the builder is gone | The client's build fails with a transient failure that names the outputs. |
| An input that stayed in a cache or on a builder is gone | The build fails, with "some substitutes for the inputs of derivation … failed". A new request looks for the input again. |
| No machine can ever build it | The client gets an error that names the system or the feature that is missing. When a machine can still come, such as a pod that starts, the build waits. |

A client reads a line for each attempt that failed, also when a later one works.

When pynixd cannot reach a machine three times in a row, the machine gets no
builds for a while: 30 seconds first, then longer, up to five minutes. pynixd
connects again in the background, and a success ends the pause. A build that fails
does not count here.

A machine can also take connections and then answer no question about its store.
Three such questions in a row, each with no answer for 300 seconds, start the same
pause. An output that stops for as long in the middle of its copy counts as one. Only an answer ends this one early, because a new connection proves nothing.

## When a client sends BuildDerivation

`nix build` normally names what it wants, and the daemon finds out how to make it.
That request is `BuildPathsWithResults`, or `BuildPaths` from an older command.
`BuildDerivation` is the narrow request: "here is the derivation, run it". `nix`
sends it when pynixd is a remote builder in its `builders` setting. pynixd sends
the same request to its own builders in step 5 above.

```{graphviz} build-derivation-client.dot
```

The colours are the same as above.

1. **The client copies the inputs to pynixd.** It has to: pynixd does not search
   for the inputs of such a request. On a relay, the `nix-daemon` can still
   download one that is missing.
2. **The client sends the derivation.**
3. **pynixd checks that the client may ask.** For most derivations, the name of
   an output says nothing about its content. So a false derivation could put bad
   files under a good name. Only a trusted client may send such a derivation. An
   untrusted client may send only a *content-addressed* one, where the names of the
   outputs come from their content. For any other derivation, `nix` copies the
   `.drv` file to pynixd and sends `BuildPathsWithResults`.
4. **The build goes in the queue**, and the steps at the top of this page follow.
   pynixd can give it to a builder. If the build comes back to a pynixd that
   already sent it away, that pynixd refuses it, so no build goes in a circle.
5. **The client copies the outputs home.** They also stay in pynixd's store.

If the client leaves before the end, pynixd stops the build, unless somebody else
waits for it.

A client's `max-jobs` limits the builds of its own connection here, as Nix
counts the builds of one worker (`worker.cc:261`). A `BuildDerivation` is the
only build of its connection. So no client's `max-jobs` holds it, also when a
`BuildPaths` of another client wants the same build. It still waits for the build
limit, for memory, and for the other rules of a local start (`--max-jobs 0`, a
memory kill, disk). A delegating client sends
`max-jobs = 1` with each one (`build-remote.cc:97`). Counted against every
local build, that held seven builds of GitHub runners behind one build of
another client (nixidae/nixidae#2376). The wait ends at the next scheduling
pass with room: a build that ends, a store that joins, or the client leaving,
which cancels the build when nobody else waits for it.

| | `BuildPaths`, `BuildPathsWithResults` | `BuildDerivation` |
| --- | --- | --- |
| The client sends | the names of what it wants | one derivation |
| The inputs | pynixd downloads or builds them | the client sent them before |
| Does pynixd look for a download of the outputs? | yes | no. A `nix-daemon` that gets the build from pynixd still can. |
| From the queue on | the same | the same |

A reverse builder skips the queue for `BuildDerivation` and builds on its own
store at once, because the pynixd that sent the build has chosen already. The
setting `schedule_mode` with the value `proxy` does this.

## Where in the code

The [map for contributors](../architecture.md) lists the other parts.

| Step | File | Definition |
| --- | --- | --- |
| 1: the queue | `pynixd/build_queue.py` | `BuildQueue.enqueue` |
| 2: one round over the builds that wait | `pynixd/scheduler.py` | `Scheduler.schedule` |
| 2: the place of one build | `pynixd/placement.py` | `Placer.assign` |
| Choice, 1: which machines can | `pynixd/allocator.py` | `incapable_reason`, `BuildAllocator.rank_stores` |
| Choice, 2: the points | `pynixd/allocator.py`, `pynixd/placement.py` | `score_store`, `TransferEstimator` |
| Choice, 3: the limit of a machine | `pynixd/pressure.py` | `BuildLimit` |
| Choice, 3: the memory that builds leave free | `pynixd-store/src/pynixd_store/builder/memory_floor.py` | `keep` |
| Choice, 3: swap as the last resort while builds run | `pynixd-store/src/pynixd_store/builder/swap_hold.py` | `SwapHold`, `keep` |
| Choice, 3: the processor and the disk that builds leave | `pynixd-store/src/pynixd_store/builder/cpu_yield.py`, `pynixd-store/src/pynixd_store/builder/disk_yield.py` | `quota`, `next_limit`, `Normal` |
| Choice, 3: the request of the placeholder pod | `pynixd/store/pod_request.py` | `follow` |
| 3: this machine, a pod or another builder | `pynixd/execution.py` | `Executor.run` |
| 4 to 6, in order | `pynixd/builders.py` | `RemoteBuild.build` |
| 4 and 6: the copy | `pynixd/store/transfer.py` | `stream_paths_store_to_store` |
| 4: an input that is not here yet | `pynixd/staging.py` | `Staged.into_local` |
| 6: outputs that stay on the builder | `pynixd/output_holds.py` | `OutputHolds` |
| 7: the signatures | `pynixd/signer.py` | `Signer.sign_pulled` |
| 8: the answer | `pynixd/build_queue.py` | `BuildQueue.complete` |
| SSH and reverse builders | `pynixd/store/ssh.py`, `pynixd/store/reverse.py` | `SSHStore`, `ReverseStore` |
| A client's own machines | `pynixd/session_builders.py` | `SessionBuilders` |
| Pods | `pynixd/store/build_pods.py` | `BuildPodStore.attempt` |
| Provisioned machines | `pynixd/provisioning/provisioner.py` | `Provisioner` |
| Whose fault a failure is | `pynixd/execution.py` | `machine_fault`, `Executor.retryable_elsewhere` |
| A builder that leaves | `pynixd/instance.py` | `Server.leave` |
| The pause of a machine | `pynixd/store/scheduled.py` | `ScheduledStore.record_failure`, `ScheduledStore.record_silence` |
| A machine that falls silent | `pynixd/builders.py` | `RemoteBuild`, `outputs_on` |
| A copy that stops | `pynixd/store/silence.py` | `SilenceWatch` |
| The sign of life | `pynixd/build_beat.py` | `beating` |
| A client's `BuildDerivation` | `pynixd/handlers/build_derivation.py` | `BuildDerivationHandler.handle` |
