# How pynixd works

pynixd is a server for Nix. A `nix` command sends it requests, such as "is this
package here?" and "build this". pynixd answers them, and it can share the builds
between many machines. These pages follow such a request from its start to its
end. They are for a reader who knows neither Nix's protocol nor the code of
pynixd.

## The words

Each word uses only the words before it. The other pages use them with the same
meaning.

- **Store**: the directory `/nix/store`, together with a database that lists its
  complete entries. An entry never changes after it is made.
- **Hash**: a short code that is computed from data. Other data gives another
  code.
- **Store path**: one entry of the store, such as `/nix/store/…-hello-2.12`. The
  `…` is a hash of what the path was made from, or of its content. A path is
  **valid** when the database lists it.
- **Reference**: a store path that another store path names, and so needs.
- **Closure**: a store path together with every store path that it needs,
  directly or not. A program works on another machine when its closure is there.
- **Derivation**: a build recipe, in a store path that ends with `.drv`. It names
  the **build program**, its inputs, and its **outputs**: the store paths that the
  program makes.
- **Build graph**: the derivations of one build, and which one needs the output
  of another. It has no cycles, so there is always one that can start. People
  also call it the DAG.
- **Sandbox**: the closed room in which a build program runs. The program sees its
  inputs and not the rest of the machine. Most builds have no network.
- **Substituter**: another store that can have a path already. A download from it
  replaces the build. A **binary cache** is a substituter that serves files, most
  often over HTTP.
- **NAR**: the files of one store path as one stream of bytes. The same files
  always give the same bytes, so the hash of the NAR proves the content.
- **Signature**: a statement that a store path has this NAR hash and these
  references. Its writer signs it with a secret key. A store has a list of public
  keys that it trusts, and they show which signatures are real.
- **Nix daemon**: the program that changes the store for users who cannot write
  to it. Nix has one, `nix-daemon`. pynixd is another.
- **Client**: the program that connects to a daemon. It is a `nix` command, or
  another daemon. A **session** is one connection of a client, from its start to
  its end.
- **Daemon protocol**: the language between a client and a daemon. One request in
  it is an **operation**.
- **Local store**: the store that pynixd serves to its clients.
- **Garbage collector (GC)**: the program that deletes store paths that nothing
  needs. A **GC root** is a link that says "keep this path and its closure". A
  **temporary root** says the same until its client disconnects.
- **Builder**: a machine that builds for pynixd, other than the machine that
  pynixd runs on.

## Relay or managed store

One fact decides who does the work on the local store. It is one of two kinds:

- **A relay.** `nix-daemon` owns the store, and pynixd passes the work on to it.
  This is the default for the store of the machine.
- **A managed store.** pynixd does the work itself, and no `nix-daemon` runs. You
  get this for a store in another place than the machine's own, or with
  `managed = true`. On NixOS, it is the recommended kind for the machine's own store.
  [Run without nix-daemon](../guides/no-daemon.md) shows how.

| Who does this? | Relay | Managed store |
| --- | --- | --- |
| Speak with the clients | pynixd | pynixd |
| Plan a build: what to download, what to build | pynixd | pynixd |
| Choose the machine for each build | pynixd | pynixd |
| Download a path | pynixd for a build, otherwise `nix-daemon` | pynixd |
| Read the database, add a store path | `nix-daemon` | pynixd |
| Check the signature of a new path | `nix-daemon` | pynixd |
| Build on this machine | `nix-daemon`, in Nix's sandbox | pynixd, in its own sandbox |
| Collect garbage | `nix-daemon` | pynixd |

So a relay adds the plan, the queue and the builders to a Nix that you already
have. The other pages say it when a step is different on a relay.

## The map

```{graphviz} map.dot
```

Blue boxes ask, green boxes are pynixd, yellow is data on the disk, and purple is
another program or machine. A solid arrow is a request. A dashed arrow is store
paths that move.

1. **A client connects**, over a Unix socket on the same machine or over SSH, and
   gets a session. [One connection, one operation](operation.md) follows it.
2. **The client reads or adds a store path.** The session goes directly to the
   local store. [The life of a store path](store-paths.md) follows a path in, out
   and to its end.
3. **The client asks for a build.** pynixd makes a plan: it looks for each path in
   the local store, then at the substituters, and builds only the rest.
   [A client asks for a build](build-paths.md) follows it.
4. **The queue takes what must be built.** Two clients that ask for the same
   derivation wait for one build. pynixd chooses this machine or a builder. It
   sends the inputs to a builder, and brings back the outputs that are needed here.
   [One build, from the queue to its outputs](build-derivation.md) follows it.
5. **A build on this machine runs in a sandbox.**
   [The sandbox: one build on this machine](sandbox.md) explains it for a managed
   store.
6. **The binary cache server** gives paths to any Nix over HTTP. They come from the
   local store, or from a substituter. It can also take uploads. It runs only when
   you set a port.

## Does my command use pynixd?

A `nix` command does not have to use pynixd. On NixOS, the option
`services.pynixd.mode` decides:

- `beside` is the default. pynixd has its own socket. A command uses it only when
  you name it, for example with `--store unix:///run/pynixd/pynixd.sock`.
- `replace` gives pynixd the socket of `nix-daemon`. Each user's command then
  reaches pynixd.

The commands of root open the store directly, in both modes, and use no daemon.
With `replace`, `--store daemon` sends them to pynixd. When the database of the store is
[on PostgreSQL](../guides/postgres.md), they go to the daemon without it.

## The pages

```{toctree}
:maxdepth: 1

operation
store-paths
build-paths
build-derivation
sandbox
```

[pynixd architecture](../architecture.md) is the map of the code for a person who
changes pynixd. The [glossary](../glossary.md) has the words that only the code
uses.

## Where in the code

| Part | File | Definition |
| --- | --- | --- |
| Start of the server and its listeners | `pynixd/instance.py` | `Server` |
| A program that runs a server until a signal, and then closes it | `pynixd/serving.py` | `serving` |
| A session | `pynixd/proxy.py` | `DaemonProxy` |
| Relay or managed store | `pynixd/config.py` | `LocalSocketStoreSpec.owned` |
| The relay | `pynixd/store/local_daemon.py` | `LocalStore` |
| The managed store | `pynixd/store/local_engine_store.py` | `LocalEngineStore` |
| Who writes to the store | `pynixd/store/engine_store.py` | `write_router` |
| The plan, which is made of *goals* | `pynixd/goals/engine.py` | `GoalEngine` |
| The queue and the choice of a machine | `pynixd/build_queue.py`, `pynixd/scheduler.py` | `BuildQueue`, `Scheduler` |
| The binary cache server | `pynixd/http_server.py` | `PynixdHttpServer` |
| The modes `beside` and `replace` | `nix/common.nix` | `mode` |
