# pynixd-containerfile

The builder of a Containerfile derivation (nixidae/nixidae#1944). Nix runs it in the
build sandbox with the derivation's structured attributes; it runs a container
engine and writes the image to `$out` as an OCI image layout.

`pynixd/nix/containerfile` makes the derivations (`lib.containerfile.build`).
`pynixd/docs/design/containerfile.md` explains the design and what the impurity
costs.

## Layout

- `request.py`: the attributes, read into a `Request`.
- `sandbox.py`: what the engine needs of Nix's sandbox: a writable `/run`, a
  `/dev` of the build's namespace, a cgroup mount.
- `engine.py`: the `Engine` protocol, the `Workspace` and how a program runs.
- `buildah.py`, `buildkit.py`: one engine each.
- `layout.py`: the output contract, the same for every engine.

## A new engine

1. A class with `name` and `async build(request, workspace)`, which writes an
   OCI layout to `request.out`. Pure functions for its argument lists, so a
   unit test reads them.
2. Its entry in `ENGINES` in `__main__.py`.
3. Its programs in `engines` in `pynixd/nix/containerfile/default.nix`.
4. A case in `pynixd/tests/root/test_containerfile.py`.

pynixd needs no change: its `containerfile` plugin knows no engine.
