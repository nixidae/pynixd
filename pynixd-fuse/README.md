# pynixd-fuse

A FUSE view of a Nix store: `/nix/store` served from a store that has no
local files, such as a binary cache (nixidae/nixidae#1846).

pyfuse3 runs its main loop on trio, or on a small asyncio fake that does not
use structured concurrency. `pynixd_fuse.trio_shim` gives pyfuse3 the trio
names it calls, answered by anyio. The mount then runs in an anyio task
group on the same event loop as pynixd.

pyfuse3 holds one FUSE session for each process, so a process has one mount.
