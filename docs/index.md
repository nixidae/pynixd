# pynixd

A Nix daemon in Python. pynixd speaks the daemon protocol to every Nix client.
It schedules builds across machines. On a store that it manages, it is the whole
daemon: store database, sandbox, builds and garbage collection, with no
nix-daemon. It can also relay store operations to a nix-daemon.

The guides configure the NixOS module. On macOS, import the
nix-darwin module `nix/darwin` from the source of pynixd: it has the same options,
and no `replace` mode. In a Kubernetes
cluster, [nixkube](https://nixidae.org/nixkube/) runs pynixd for its nodes and
builders.

```{toctree}
:maxdepth: 1
:caption: Start

getting-started
```

```{toctree}
:maxdepth: 1
:caption: Guides

guides/remote-builders
guides/reverse-builder
guides/cloud-builders
guides/build-routes
guides/binary-cache
guides/ssh-clients
guides/no-daemon
guides/garbage-collection
guides/s3
guides/postgres
guides/monitoring
guides/upgrades
```

```{toctree}
:maxdepth: 1
:caption: Reference

options
settings
rules
developer-options
command
api
glossary
daemon-protocol/index
```

How pynixd works. The first entry is for a reader who does not know the Nix
protocol. The architecture is the contributor's map of the files, and each page
after it is the design of one part that is built, with the measurements behind its choices.

```{toctree}
:maxdepth: 1
:caption: Explanation

trust
architecture/index
architecture
design/store-architecture
design/store-engine
design/store-interface
design/store-model
design/store-seed
design/daemonless
design/builder
design/containerfile
design/build-pod-isolation
design/kubernetes-builds
design/delta-transfer
design/upgrade-handover
design/handover-queue
design/background-sync
design/database-move
design/bucket-path-locks
design/kubernetes-ha-routing
design/node-drain
design/reserved-nodes
design/small-builds-at-a-full-store
design/unseen-builds
design/builds-that-get-nowhere
design/reserved-memory
design/exploration-by-age
design/link-speed
design/prices-in-groups
design/answers-of-a-built-closure
design/builder-platforms
design/deferred-inputs
design/deferred-outputs
design/fixed-input-fetch
design/ranged-downloads
design/compressed-cache
design/impure-cache
design/remembered-store
design/ssh-key-sources
design/gc-root-sources
design/kubernetes-gc-roots
```

Designs that no code follows yet.

```{toctree}
:maxdepth: 1
:caption: Proposals, not built

design/database-access
design/build-routes
design/builder-version
design/derivation-hash-table
design/liveness
design/placement-spans
design/writer-cache
design/plugins
design/rules
design/build-terms
design/cache-in-a-bucket
design/inputs-in-the-bucket
design/fast-uploads
design/object-write-gate
design/page-cache-ahead
design/native-unpack
design/named-trees
design/store-by-machine
design/launch-by-price
design/shared-pool-store
design/end-notice
design/builder-traces
design/rent-early
design/slow-operations
design/unsynced-paths
design/waits
design/builder-jobs-to-node-builders
```

What was tried and measured, kept for contributors. Newer pages replace parts
of these.

```{toctree}
:maxdepth: 1
:caption: Records

design/build-pods
research/impure-cache
research/kubernetes-builds-prior-art
research/builder-storage
Working notes <notes/index>
```
