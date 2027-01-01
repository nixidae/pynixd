//! pynixd's per-file work in Rust, run with the GIL released.
//!
//! In Python each file costs tens of microseconds of interpreter time, and the GIL keeps threads from sharing it:
//! on a 1.08M-file output, 41 s of auto-optimise-store's hashing and 150 s of the reference scan
//! (nixidae/nixidae#2153).

mod canonicalise;
mod dump;
mod nar;
mod sync;
mod unpack;

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use pyo3::exceptions::{PyException, PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use sha2::{Digest, Sha256};

use crate::nar::{Edges, Hash, Piece, Scanner, HASH_LEN};

pyo3::create_exception!(
    _native,
    UnsupportedType,
    PyValueError,
    "A file that is not a regular file, a directory or a symlink; its path is the first argument."
);
pyo3::create_exception!(
    _native,
    InvalidOwnership,
    PyException,
    "A file of a build's output that its build user does not own; its path is the first argument."
);

pyo3::create_exception!(
    _native,
    NarError,
    PyException,
    "Why an unpack stopped: the name of the exception class, its words or its path as bytes, and an errno."
);

/// Nix's base-32 alphabet: no `e`, `o`, `t` or `u`.
const NIX32: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";
const CHUNK: usize = 1024 * 1024;
/// Each thread takes at least this many files, so a small batch starts few threads.
const PER_THREAD: usize = 64;

pub enum Failure {
    Io(PathBuf, io::Error),
    Shrank(PathBuf),
    Changed(PathBuf),
    Unsupported(PathBuf),
    Depth(PathBuf, usize),
    /// What canonicalise refuses: the caller words it as its own error.
    UnsupportedInStore(PathBuf),
    Ownership(PathBuf),
}

impl From<Failure> for PyErr {
    fn from(failure: Failure) -> PyErr {
        match failure {
            Failure::Io(path, error) => match error.raw_os_error() {
                Some(errno) => PyOSError::new_err((errno, error.to_string(), path)),
                None => PyOSError::new_err(format!("{}: {error}", path.display())),
            },
            Failure::Shrank(path) => PyValueError::new_err(format!(
                "file '{}' shrank while it was read",
                path.display()
            )),
            Failure::Changed(path) => PyValueError::new_err(format!(
                "file '{}' changed size while it was read",
                path.display()
            )),
            Failure::Unsupported(path) => {
                PyValueError::new_err(format!("file '{}' has an unsupported type", path.display()))
            }
            Failure::UnsupportedInStore(path) => UnsupportedType::new_err((path,)),
            Failure::Ownership(path) => InvalidOwnership::new_err((path,)),
            Failure::Depth(path, max) => PyValueError::new_err(format!(
                "path '{}' exceeds maximum NAR directory depth of {max}",
                path.display()
            )),
        }
    }
}

/// `work(index, buffer)` for each index below *count*, on up to *threads* threads started for this call, results in
/// index order. Each thread has its own buffer of [`CHUNK`] bytes.
fn in_parallel<T: Send>(
    count: usize,
    threads: usize,
    work: impl Fn(usize, &mut [u8]) -> T + Sync,
) -> Vec<T> {
    let threads = threads.clamp(1, count.div_ceil(PER_THREAD).max(1));
    let slots: Vec<Mutex<Option<T>>> = (0..count).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let run = || {
        let mut buffer = vec![0u8; CHUNK];
        loop {
            let index = next.fetch_add(1, Ordering::Relaxed);
            if index >= count {
                break;
            }
            let result = work(index, &mut buffer);
            *slots[index].lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
        }
    };
    if threads == 1 {
        run();
    } else {
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(run);
            }
        });
    }
    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .unwrap_or_else(|e| e.into_inner())
                .expect("every index ran")
        })
        .collect()
}

/// The NAR SHA-256 of one regular file or symlink, as `pynixd_store.nar_fs.dump_path` serialises it.
fn nar_sha256(path: &Path, buffer: &mut [u8]) -> Result<Hash, Failure> {
    let io = |error| Failure::Io(path.to_path_buf(), error);
    let meta = std::fs::symlink_metadata(path).map_err(io)?;
    let mut out = Vec::with_capacity(128);
    nar::push_string(&mut out, b"nix-archive-1");
    nar::push_string(&mut out, b"(");
    nar::push_string(&mut out, b"type");
    let mut digest = Sha256::new();
    if meta.file_type().is_symlink() {
        let target = std::fs::read_link(path).map_err(io)?;
        nar::push_string(&mut out, b"symlink");
        nar::push_string(&mut out, b"target");
        nar::push_string(&mut out, target.as_os_str().as_bytes());
    } else if meta.file_type().is_file() {
        nar::push_string(&mut out, b"regular");
        if meta.permissions().mode() & 0o100 != 0 {
            nar::push_string(&mut out, b"executable");
            nar::push_string(&mut out, b"");
        }
        let mut file = File::open(path).map_err(io)?;
        let size = file.metadata().map_err(io)?.len();
        nar::push_string(&mut out, b"contents");
        out.extend_from_slice(&size.to_le_bytes());
        digest.update(&out);
        out.clear();
        let mut left = size;
        while left > 0 {
            let want = buffer
                .len()
                .min(usize::try_from(left).unwrap_or(usize::MAX));
            let got = match file.read(&mut buffer[..want]) {
                Ok(0) => return Err(Failure::Shrank(path.to_path_buf())),
                Ok(got) => got,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(io(error)),
            };
            digest.update(&buffer[..got]);
            left -= got as u64;
        }
        out.extend_from_slice(&[0u8; 8][..((8 - size % 8) % 8) as usize]);
    } else {
        return Err(Failure::Unsupported(path.to_path_buf()));
    }
    nar::push_string(&mut out, b")");
    digest.update(&out);
    Ok(digest.finalize().into())
}

/// Nix's `printHash32`: the digest in Nix32, last bit group first.
fn nix32(hash: &Hash) -> String {
    let len = (hash.len() * 8 - 1) / 5 + 1;
    (0..len)
        .rev()
        .map(|n| {
            let bit = n * 5;
            let (i, j) = (bit / 8, bit % 8);
            let low = u16::from(hash[i]) >> j;
            let high = hash.get(i + 1).map_or(0, |&b| u16::from(b) << (8 - j));
            char::from(NIX32[usize::from((low | high) & 0x1f)])
        })
        .collect()
}

/// The wanted hashes in *pieces*' stream: each file scanned on its own thread, then the framing between files with the
/// ends of the files beside it. A window that covers framing reaches at most 31 bytes into a file, and the stitch puts
/// a byte that is not Nix32 between a long file's ends, so it scans every window of the stream and no other.
fn scan_pieces(
    pieces: &[Piece],
    wanted: &HashSet<Hash>,
    threads: usize,
) -> Result<HashSet<Hash>, Failure> {
    let files: Vec<(&Path, u64)> = pieces
        .iter()
        .filter_map(|piece| match piece {
            Piece::File(path, size) => Some((path.as_path(), *size)),
            Piece::Bytes(_) => None,
        })
        .collect();
    let scanned = in_parallel(files.len(), threads, |index, buffer| {
        let (path, size) = files[index];
        nar::scan_file(path, size, wanted, buffer)
    });
    let mut found = HashSet::new();
    let mut edges = Vec::with_capacity(scanned.len());
    for result in scanned {
        let (hits, ends) = result?;
        found.extend(hits);
        edges.push(ends);
    }
    let mut stitch = Scanner::new(wanted);
    let mut edges = edges.into_iter();
    for piece in pieces {
        match piece {
            Piece::Bytes(bytes) => stitch.feed(bytes),
            Piece::File(..) => match edges.next().expect("one edge per file") {
                Edges::Whole(whole) => stitch.feed(&whole),
                Edges::Ends(head, tail) => {
                    stitch.feed(&head);
                    stitch.feed(b"\0");
                    stitch.feed(&tail);
                }
            },
        }
    }
    found.extend(stitch.found);
    Ok(found)
}

#[pymodule]
mod _native {
    use super::*;

    #[pymodule_export]
    use super::{InvalidOwnership, NarError, UnsupportedType};

    /// The ``.links`` name of each path: its NAR SHA-256 in Nix32, as ``pynixd_store.optimise.link_name``.
    ///
    /// Hashes on up to *threads* threads, started for this call and joined before it returns, with the GIL
    /// released. The first failure in *paths*' order raises, as the serial loop would.
    #[pyfunction]
    fn link_names(py: Python<'_>, paths: Vec<PathBuf>, threads: usize) -> PyResult<Vec<String>> {
        let named = py.detach(|| {
            in_parallel(paths.len(), threads, |index, buffer| {
                nar_sha256(&paths[index], buffer).map(|h| nix32(&h))
            })
        });
        named
            .into_iter()
            .map(|result| result.map_err(PyErr::from))
            .collect()
    }

    /// Which of *hashes* occur in the NAR of *path*, as ``pynixd_store.builder.refscan.scan_for_references`` scans
    /// it, on up to *threads* threads with the GIL released. Linux's NAR only: no case hack.
    #[pyfunction]
    fn scan_references(
        py: Python<'_>,
        path: PathBuf,
        hashes: Vec<Vec<u8>>,
        threads: usize,
        max_depth: usize,
    ) -> PyResult<Vec<Vec<u8>>> {
        let wanted: HashSet<Hash> = hashes
            .iter()
            .filter_map(|h| Hash::try_from(h.as_slice()).ok())
            .collect();
        if hashes.iter().any(|h| h.len() != HASH_LEN) {
            return Err(PyValueError::new_err("each hash part is 32 bytes"));
        }
        let found = py.detach(|| {
            let pieces = nar::plan(&path, max_depth)?;
            scan_pieces(&pieces, &wanted, threads)
        })?;
        Ok(found.into_iter().map(|hash| hash.to_vec()).collect())
    }

    /// The SHA-256 of the NAR of *path* and its size, as ``pynixd_store.add._nar_hash`` computes them, with the GIL
    /// released. Linux's NAR only: no case hack.
    #[pyfunction]
    fn nar_hash(py: Python<'_>, path: PathBuf, max_depth: usize) -> PyResult<(Vec<u8>, u64)> {
        let (digest, size) = py.detach(|| {
            let pieces = nar::plan(&path, max_depth)?;
            nar::hash(&pieces, &mut vec![0u8; CHUNK])
        })?;
        Ok((digest.to_vec(), size))
    }

    /// The NAR of *path* in pieces, as ``pynixd_store.nar_fs.dump_path`` writes it. Linux's NAR only: no case hack.
    ///
    /// In Python each file costs five system calls that each give up the GIL. Beside one busy thread, each waits up to
    /// 5 ms to get it back: 43,000 small files took 0.8 s alone and more than 5 min so.
    #[pyclass(frozen)]
    struct NarDump(Mutex<dump::Dump>);

    #[pymethods]
    impl NarDump {
        #[new]
        fn new(path: PathBuf, max_depth: usize) -> Self {
            NarDump(Mutex::new(dump::Dump::new(path, max_depth)))
        }

        /// The next bytes, at least *size* of them unless the NAR ends, with the GIL released. Empty at the end. After
        /// it raised, the dump is of no use.
        fn read<'py>(&self, py: Python<'py>, size: usize) -> PyResult<Bound<'py, PyBytes>> {
            let piece = py.detach(|| self.0.lock().unwrap_or_else(|e| e.into_inner()).next(size))?;
            Ok(PyBytes::new(py, &piece))
        }
    }

    /// A NAR unpacked at *dest*, as ``pynixd_store.nar_fs.restore_path`` behind ``HashingReader`` does it. Linux's NAR
    /// only: no case hack. With *links_dir* it shares content with ``.links`` as ``InlineLinks`` says.
    ///
    /// In Python the unpacks of a process share the GIL: 16 at once took 20 s for 538 paths that Nix takes in 2.6 s, on
    /// 192 cores.
    #[pyclass(frozen)]
    struct NarUnpack(Mutex<unpack::Unpack>);

    #[pymethods]
    impl NarUnpack {
        #[new]
        fn new(
            dest: PathBuf,
            links_dir: Option<PathBuf>,
            inline_limit: u64,
            max_depth: usize,
        ) -> Self {
            NarUnpack(Mutex::new(unpack::Unpack::new(
                dest,
                links_dir,
                inline_limit,
                max_depth,
            )))
        }

        /// Unpack *data* with the GIL released; whether the NAR is complete. It takes nothing past the NAR's end. ``b""``
        /// is the end of the stream. After it raised, the unpack is of no use.
        fn feed(&self, py: Python<'_>, data: &[u8]) -> PyResult<bool> {
            let fed = py.detach(|| self.0.lock().unwrap_or_else(|e| e.into_inner()).feed(data));
            fed.map_err(|stop| match stop {
                unpack::Stop::Io(path, error) => NarError::new_err((
                    "OSError",
                    PyBytes::new(py, path.as_os_str().as_bytes()).unbind(),
                    // A write that takes no byte has no errno.
                    Some(error.raw_os_error().unwrap_or(libc::EIO)),
                )),
                unpack::Stop::Misused => PyValueError::new_err("the unpack stopped already"),
                unpack::Stop::Archive(words) => nar_error(py, "ArchiveError", &words),
                unpack::Stop::Bad(words) => nar_error(py, "BadArchive", &words),
                unpack::Stop::Ended => nar_error(py, "ArchiveEnded", b"unexpected end of the archive"),
            })
        }

        /// Close the file that is open. A complete unpack stays complete.
        fn close(&self) {
            self.0.lock().unwrap_or_else(|e| e.into_inner()).close();
        }

        /// The SHA-256 and size of the NAR, each file made by its path below *dest* with its link name, and the hits in
        /// ``.links`` with their bytes.
        fn finish<'py>(&self, py: Python<'py>) -> PyResult<Finished<'py>> {
            let done = self.0.lock().unwrap_or_else(|e| e.into_inner()).finish();
            let done = done.ok_or_else(|| PyValueError::new_err("the NAR is not complete"))?;
            let missed = done
                .missed
                .into_iter()
                .map(|(below, name)| (PyBytes::new(py, &below), name))
                .collect();
            Ok((PyBytes::new(py, &done.hash), done.size, missed, done.hits, done.hit_bytes))
        }
    }

    type Finished<'py> = (
        Bound<'py, PyBytes>,
        u64,
        Vec<(Bound<'py, PyBytes>, String)>,
        u64,
        u64,
    );

    fn nar_error(py: Python<'_>, kind: &'static str, words: &[u8]) -> PyErr {
        NarError::new_err((kind, PyBytes::new(py, words).unbind(), None::<i32>))
    }

    /// ``recursiveSync`` (``file-system.cc:336``) as ``pynixd_store.add.recursive_sync`` does it: each regular file
    /// under *path*, then each directory, on up to *threads* threads with the GIL released. A symlink is not
    /// opened. Returns how many files and directories it synced.
    #[pyfunction]
    fn sync_tree(py: Python<'_>, path: PathBuf, threads: usize) -> PyResult<(usize, usize)> {
        let counts = py.detach(|| {
            let (files, directories) = sync::walk(&path)?;
            if files.len() > 1 {
                for result in in_parallel(files.len(), threads, |index, _| {
                    sync::start_write(&files[index])
                }) {
                    result?;
                }
            }
            for result in in_parallel(files.len(), threads, |index, _| {
                sync::fsync(&files[index], false)
            }) {
                result?;
            }
            for result in in_parallel(directories.len(), threads, |index, _| {
                sync::fsync(&directories[index], true)
            }) {
                result?;
            }
            Ok::<_, Failure>((files.len(), directories.len()))
        })?;
        Ok(counts)
    }

    /// ``canonicalisePathMetaData`` (``posix-fs-canonicalise.cc:42``) as ``pynixd_store.add.canonicalise`` does it, the
    /// fixes on up to *threads* threads with the GIL released. Checks every entry before it changes one. Returns the
    /// (device, inode) of each entry it checked, for *seen*.
    #[pyfunction]
    #[allow(clippy::too_many_arguments)]
    fn canonicalise_tree(
        py: Python<'_>,
        path: PathBuf,
        ignored_acls: Vec<Vec<u8>>,
        uid_range: Option<(u32, u32)>,
        seen: Vec<(u64, u64)>,
        euid: u32,
        egid: u32,
        mtime: i64,
        threads: usize,
    ) -> PyResult<Vec<(u64, u64)>> {
        let ignored: HashSet<Vec<u8>> = ignored_acls.into_iter().collect();
        let settings = canonicalise::Settings {
            ignored_acls: &ignored,
            uid_range,
            euid,
            egid,
            mtime,
        };
        let mut seen: HashSet<(u64, u64)> = seen.into_iter().collect();
        let seen = py.detach(|| {
            let entries = canonicalise::walk(&path, &settings, &mut seen)?;
            for result in in_parallel(entries.len(), threads, |index, _| {
                canonicalise::fix(&entries[index], &settings)
            }) {
                result?;
            }
            Ok::<_, Failure>(seen)
        })?;
        Ok(seen.into_iter().collect())
    }
}
