# pynixd

[![Documentation](https://img.shields.io/badge/docs-nixidae.org-blue)](https://nixidae.org/pynixd/)

> Built by us with a bunch of AI models

A Nix daemon in Python. pynixd speaks the daemon protocol to every Nix client:
`nix build` on the machine, `ssh-ng://` remote builds, and other pynixd
instances.

Beside the machine's nix-daemon, pynixd relays store writes and builds to it
and schedules builds across machines. On a store of its own, pynixd is the
whole daemon: store database, sandbox, builds and garbage collection, all in
Python, with no nix-daemon.

## nixidae

`pynixd` is the daemon-service project of the nixidae monorepo, beside huggorm
and pynix. It stays a standalone package and Nix project, and nixidae exports
it to its own repository. [pynixd in nixidae](docs/umbrella.md) gives the
ownership boundary and the compatibility contract.

## Features

- **Scheduling across machines.** Clients that ask for one derivation get one
  build. pynixd ranks each store by the inputs it already holds, its idle CPU,
  its pressure and its build history. A failing store cools down.
- **A build limit that follows pressure.** The number of builds on a machine
  follows cgroup v2 PSI, the way TCP follows a link: slow start, then back off.
- **Garbage collection by last use.** pynixd records when a client last named
  each path. Under disk pressure, large paths that nobody used for a long time
  go first. A closure can go to an S3 bucket before it leaves the disk.
- **Derivation plugins.** A derivation that asks for a plugin's system feature
  builds in pynixd's sandbox, shaped by Python: network, bind mounts, state.
  The built-in `containerfile` plugin builds a Dockerfile with buildah.
- **Upgrades that keep builds alive.** On a NixOS switch, `pynixd handover`
  gives the listening sockets to the new process, and the old one finishes its
  builds.
- **Experiments, each a switch.** A store on an S3 bucket, builds in libkrun
  microVMs or Kubernetes pods, a store database on PostgreSQL, builders started
  on demand, a Remote Execution API server. `pynixd state` lists the ones that
  are on.
- **And the rest of a daemon.** An HTTP binary cache, signing, an SSH server,
  builders behind NAT that dial in, Prometheus metrics and OpenTelemetry spans.

## Documentation

- [Getting started](https://nixidae.org/pynixd/getting-started.html): the
  NixOS module, `beside` and `replace` modes.
- [Architecture](https://nixidae.org/pynixd/architecture.html): stores,
  builds, maintenance and the list of experiments.
- [NixOS module options](https://nixidae.org/pynixd/options.html).
- [Design](https://nixidae.org/pynixd/): options weighed against measurements.

---

*This project is made possible by*

[![Dynamist](.assets/dynamist-logo.png)](https://dynamist.se/)

## License

Apache-2.0, in [LICENSE](LICENSE).
