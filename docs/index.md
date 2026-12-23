# pynixd

A Nix daemon in Python. pynixd speaks the daemon protocol to every Nix client.
Beside the machine's nix-daemon, it relays store writes and builds to it and
schedules builds across machines. On a store of its own, it is the whole
daemon: store database, sandbox, builds and garbage collection, with no
nix-daemon. [Architecture](architecture.md) lists the experiments.

```{toctree}
:maxdepth: 2
:caption: Contents

getting-started
architecture
umbrella
options
daemon-protocol/index
api
```

Designs: options weighed against measurements, and the one recommended.

```{toctree}
:maxdepth: 1
:caption: Design

design/builder
design/build-pods
design/build-pod-isolation
design/containerfile
design/daemonless
design/deferred-inputs
design/deferred-outputs
design/delta-transfer
design/fixed-input-fetch
design/impure-cache
design/liveness
design/remembered-store
design/store-architecture
design/store-engine
design/store-interface
design/store-model
design/store-seed
design/upgrade-handover
```

Research: measurements and options behind a design, kept as they were taken.

```{toctree}
:maxdepth: 1
:caption: Research

research/impure-cache
```

Working notes: rough records from the work, kept for contributors.

```{toctree}
:maxdepth: 1
:caption: Working notes

Overview <notes/index>
```
