# Unpack a NAR in Rust

Status: built 2026-12-31, after one review of this page. nixidae/nixidae#2478, nixidae/nixidae#1942.

pynixd unpacks each NAR that it substitutes or receives in Python. Up to
16 NARs unpack at once (`max-substitution-jobs`), each on its own thread, and
all of them share one GIL. On a machine with 192 cores they use two.

## Numbers

A rented c8gd.48xlarge with its own disk, 2026-12-31. The same 538 paths from
cache.nixos.org into an empty store, one run each:

| who fetches | seconds |
| --- | --- |
| plain Nix, no daemon | 2.6 |
| pynixd | 20.7 |
| pynixd, 4 at once | 28.9 |
| pynixd, no `auto-optimise-store` | 18.2 |
| pynixd, a switch interval of 0.1 ms, not 5 ms | 23.2 |

pynixd used 39 s of CPU. Who held the GIL:

| work | share |
| --- | --- |
| parse the NAR, write its files, hash them, look them up in `.links` | 51% |
| move the path into place, make its `.links` entries | 7% |
| other worker threads | 5% |
| the event loop | 36% |

The event loop also waits for the GIL behind the unpacks. How much of its time
that is, only a run after this change can say.

After the change, on one machine, old and new in turn:

| pynixd | seconds |
| --- | --- |
| before | 23.7, 26.2 |
| this change | 14.4, 14.6, 12.2, 12.2 |
| this change, no `auto-optimise-store` | 6.6 |

What was left with `auto-optimise-store` is the database: the rows of `.links` held its one
write slot for 8.5 of 12.2 s (nixidae/nixidae#2364). So a rented machine whose store ends with
it has that setting off.

## The change

A class in `pynixd_native`, beside `NarDump`: `NarUnpack(dest, links_dir, inline_limit, max_depth)`.

- `feed(data)` unpacks a piece, and answers whether the NAR is complete. `b""` is the end of
  the stream.
- `finish()` answers the SHA-256 and size of the NAR, the files made with their link names,
  and the hits with their bytes. It refuses before the NAR is complete: `add_dump` has no
  hash to compare with, and would register half a tree.
- `close()` closes the file that is open. A traceback can keep the object alive.

`feed` releases the GIL for all of its work: the grammar, the files, the hash
of the NAR, the hash of each file, the look-up in `.links`. It takes a whole
piece, 1 MiB, so a NAR of small files costs one call for each MiB and not
several for each file.

`add.unpack_nar(dest, read, links)` is the one place that chooses. It answers the
hash and the size. `stage_nar` calls it. Its `read` may give bytes past the
NAR's end, and those are lost.

The Python path stays: `restore_path` behind `HashingReader`, as today. It
serves a build without the extension, `PYNIXD_NATIVE=0`, and
`use-case-hack`, as for `NarDump`.

`restore_path` itself does not change. Its other callers (a rewritten output,
`builtin:fetchurl`, a copy) give it a `read` that shares its stream, or run
once in a build.

## What nothing catches at run time

Both hashes cover the stream, not the files. An unpacker that puts a wrong byte into a file
registers a valid path with wrong contents, and a wrong link name goes into `.links` and from
there into other paths. Only the tests stand against that: they read each tree back as a NAR,
and hash each file again for its link name.

Nix reads one kind of path back: one with a content address, to check that address. pynixd does too, and for a
source with a recursive SHA-256 it reads the files with `NarDump`'s code, which has no need of the GIL. In Python, 719 MB in 52,300
files took 1.5 s alone and 10.0 s four times at once. In Rust it is 0.7 s in both cases (dynhetz, from the page cache,
nixidae/nixidae#2513). An address of another kind, and a path that can hold its own hash part, still go through Python.

## What must stay the same

1. **The tree.** Files with `O_CREAT | O_EXCL | O_NOFOLLOW` and mode 0666,
   directories with 0777, the three execute bits after the open, symlinks as
   the NAR spells them. The umask applies as today.
2. **The grammar and the words of each error**, `NarParser`'s: `ArchiveError`,
   `BadArchive`, `ArchiveEnded`. The error is raised where Python raises it, so
   a NAR with two faults reports the same one. A word from the stream keeps its
   bytes. Depth is refused before the `(` of the node is read. A file of 64 KiB
   or less is made after its `)`, a larger one at its size. One case may differ:
   without `.links`, Python writes the last bytes of a file at its end, and Rust at once.
3. **An `OSError` keeps its number.** It names the path of the file. Python names two
   paths for a failed symlink, and none for a failed write. A close that fails is an
   error, as in Python: some file systems report a failed write only there.
4. **`.links`.** `InlineLinks`' rules: a file of 64 KiB or less and a symlink are
   looked up before they are made; a wrong size or type is no hit; `ENOENT`,
   `EMLINK` and `ENOSPC` write the bytes instead; the first copy in the NAR
   serves the later ones, and a later copy takes its place when a link to it fails;
   each larger file is hashed as it is written. A link to an earlier copy is no hit, and
   its file gets no name of its own. An unpack only reads `.links`.
5. **Bytes after the NAR.** The hash and the size cover the NAR alone. Today
   `BlockingReader` reads ahead up to 1 MiB past the end, and what it read is
   lost: a shared stream comes in `Bounded` first. `feed` gets the same pieces,
   so the same rule holds. It never asks for a piece after the NAR is complete.
6. **Memory.** One piece, one held file of 64 KiB at most, and the names of the
   files made. A size in the NAR reserves nothing: a NAR may claim 2^64 - 1 bytes. The
   limit of a word is checked before anything is computed from its length.
7. **Cancel.** The wait for the next piece stays in Python (`BlockingReader`), so
   a cancel reaches it. `feed` runs to its end: the work of one piece.

## The parser in Rust

`NarParser` tells its caller how many bytes it may take without passing the
end. `feed` needs no such count: it stops at the end of the NAR and leaves the
rest of the piece. So the Rust parser is a plain state machine: the next word,
or the next bytes of a file, from a buffer that holds the start of a word that
a piece cut. A word is 4095 bytes at most, so the buffer is small. The bytes of
a file go from the piece to the file, with no copy between.

One order matters: a word that is too long is refused when its length is read,
before its bytes come.

## Not in this change

- `link_named` and the move into place stay in Python. Without `auto-optimise-store`
  they are 2% of the GIL.
- `add_dump`, which adds a source for an evaluation: it reads with a hash of any kind.
- The event loop's part, which is nearly all of the 4 s that are left between pynixd and
  Nix.
- More than one thread for one NAR. One SHA-256 over the stream is the limit, about 2 GB/s,
  and half of that with `auto-optimise-store`, which hashes each file once more.
- The deadlock with 40 unpacks at once (nixidae/nixidae#2479): its own change.
  This one makes each unpack shorter, and does not remove it.

## Tests

- Each test of `restore_path`'s tree and of `InlineLinks` that goes through
  `stage_nar` runs with both backends (`tests/_conftest/rust.py`).
- A property test: random trees, cut into random pieces, unpacked by both: the
  same tree, modes, link names, hits, hash and size.
- A property test on broken NARs: one byte changed, removed or added, and the end
  cut off: the same error class and words, or the same tree.
- By hand: the longest names and targets, the deepest tree and one deeper, each
  kind of refused name, padding that is not zero, a file that claims 1 TiB, bytes
  after the end, a full disk, a destination that exists.
- Another Python thread goes on during a `feed`. No test of wall time: it depends on the
  host. By hand on dynhetz, eight unpacks at once of 4000 small files: 2.7 s in Python, 0.5 s in
  Rust.
- A write that fails partway, with `RLIMIT_FSIZE`: a patched `os` function does not reach Rust.
  The most links a file system allows, on a real one. Memory by the size of the process,
  because `tracemalloc` does not see Rust.
- Each rule of the list above, removed from the Rust once by hand, fails a test.

## Measured by

The same fetch on a rented machine, and an edit of Domicile's engine on a new
machine, where the inputs take 43 to 56 s today.

exists: `pynixd_store.nar_parse.NarParser` and `nar_fs.restore_path` (Python, the
counterpart), `pynixd-native/src/dump.rs` (the other direction). None in Rust
that unpacks.
