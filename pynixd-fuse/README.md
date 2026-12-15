# pynixd-fuse

A FUSE view of a Nix store: `/nix/store` served from a store that has no
local files, such as a binary cache (nixidae/nixidae#1846).

pyfuse3 runs its main loop on trio, or on a small asyncio fake that does not
use structured concurrency. `pynixd_fuse.trio_shim` gives pyfuse3 the trio
names it calls, answered by anyio. The mount then runs in an anyio task
group on the same event loop as pynixd.

pyfuse3 holds one FUSE session for each process, so a process has one mount.

The view reads a binary cache through pynixd's own stores (`open_cache`), so
it reads every substituter URL pynixd reads: `http(s)://`, `s3://` (botocore's
credential chain, SigV4) and `file://`.

Names, sizes and modes come from the cache's unsigned `.ls` listing, so a
lookup answers before any NAR arrives. The first lookup of a path starts its
whole NAR download in the background, at most four at once; an `open` or
`readlink` waits for it, or starts it. The NAR must match the signed `NarHash` and `NarSize`, and
the listing must describe it, before the view serves any byte of it.

The NARs stay on disk, named by NAR hash, for the next view. A view checks a
file's hash again before it uses the file, so a damaged copy costs a download.
A file put in a checked file's place is not served. A write into a checked
file is, so the view refuses a cache directory that another user owns or can
write to. The cache keeps to a byte budget (8 GiB by default) and evicts the
least recently used NAR that no read holds. A prefetch evicts nothing.

The view keeps a path's tree in memory, about 280 bytes a file, while the
kernel holds an inode of it. When the kernel forgets the last one, the view
forgets the path, and the next lookup asks the cache for it again.

A path the cache does not have stays absent for an hour, Nix's
`narinfo-cache-negative-ttl`. A fault of the cache is EIO and is asked again.

The process that serves the mount deadlocks when it enters the mount on the
loop thread, or from a thread that holds the GIL. `subprocess` starts a
program with `os.posix_spawn`, which holds the GIL until the child's `execve`
returns, so it cannot start a program from the mount. uvloop's spawn blocks
the loop the same way. A forked child, or another process, can.
