# pynixd

A Nix daemon in Python. pynixd speaks the daemon protocol between Nix clients
and remote builders. It deduplicates builds, caches path queries and schedules
work across backends.

```{toctree}
:maxdepth: 2
:caption: Contents

getting-started
architecture
umbrella
options
daemon-protocol/index
```

Working notes. Each one records what was tried and what the daemon actually
does, which is why they are here rather than in a commit message.

```{toctree}
:maxdepth: 1
:caption: Notes

notes/deferred-resolution
notes/nixos-instructions
notes/querymissing
notes/reentrancy
notes/stores
notes/trusted-users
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
design/liveness
design/store-architecture
design/store-engine
design/store-interface
design/store-model
design/store-seed
design/upgrade-handover
```
