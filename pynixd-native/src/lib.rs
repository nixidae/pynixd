//! pynixd's per-file work in Rust, run with the GIL released.
//!
//! `pynixd_store.optimise.link_name` in Python spends about 40 us of interpreter time on each file, and the GIL
//! keeps threads from sharing it: 41 s of auto-optimise-store on a 1.08M-file output (nixidae/nixidae#2153).

use std::fs::File;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use sha2::{Digest, Sha256};

/// Nix's base-32 alphabet: no `e`, `o`, `t` or `u`.
const NIX32: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";
const CHUNK: usize = 64 * 1024;
/// Each thread hashes at least this many files, so a small batch starts few threads.
const PER_THREAD: usize = 64;

enum Failure {
    Io(PathBuf, io::Error),
    Shrank(PathBuf),
    Unsupported(PathBuf),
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
            Failure::Unsupported(path) => {
                PyValueError::new_err(format!("file '{}' has an unsupported type", path.display()))
            }
        }
    }
}

/// A NAR string: its length as a little-endian u64, the bytes, and zeros to a multiple of 8.
fn nar_string(digest: &mut Sha256, bytes: &[u8]) {
    digest.update((bytes.len() as u64).to_le_bytes());
    digest.update(bytes);
    digest.update(&[0u8; 8][..(8 - bytes.len() % 8) % 8]);
}

/// The NAR SHA-256 of one regular file or symlink, as `pynixd_store.nar_fs.dump_path` serialises it.
fn nar_sha256(path: &Path, buffer: &mut [u8]) -> Result<[u8; 32], Failure> {
    let io = |error| Failure::Io(path.to_path_buf(), error);
    let meta = std::fs::symlink_metadata(path).map_err(io)?;
    let mut digest = Sha256::new();
    for piece in [&b"nix-archive-1"[..], b"(", b"type"] {
        nar_string(&mut digest, piece);
    }
    if meta.file_type().is_symlink() {
        let target = std::fs::read_link(path).map_err(io)?;
        for piece in [&b"symlink"[..], b"target", target.as_os_str().as_bytes()] {
            nar_string(&mut digest, piece);
        }
    } else if meta.file_type().is_file() {
        nar_string(&mut digest, b"regular");
        if meta.permissions().mode() & 0o100 != 0 {
            nar_string(&mut digest, b"executable");
            nar_string(&mut digest, b"");
        }
        let mut file = File::open(path).map_err(io)?;
        let size = file.metadata().map_err(io)?.len();
        nar_string(&mut digest, b"contents");
        digest.update(size.to_le_bytes());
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
        digest.update(&[0u8; 8][..((8 - size % 8) % 8) as usize]);
    } else {
        return Err(Failure::Unsupported(path.to_path_buf()));
    }
    nar_string(&mut digest, b")");
    Ok(digest.finalize().into())
}

/// Nix's `printHash32`: the digest in Nix32, last bit group first.
fn nix32(hash: &[u8; 32]) -> String {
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

#[pymodule]
mod _native {
    use super::*;

    /// The ``.links`` name of each path: its NAR SHA-256 in Nix32, as ``pynixd_store.optimise.link_name``.
    ///
    /// Hashes on up to *threads* threads, started for this call and joined before it returns, with the GIL
    /// released. The first failure in *paths*' order raises, as the serial loop would.
    #[pyfunction]
    fn link_names(py: Python<'_>, paths: Vec<PathBuf>, threads: usize) -> PyResult<Vec<String>> {
        let count = paths.len();
        let threads = threads.clamp(1, count.div_ceil(PER_THREAD).max(1));
        let results: Vec<Mutex<Option<Result<String, Failure>>>> =
            (0..count).map(|_| Mutex::new(None)).collect();
        let next = AtomicUsize::new(0);
        py.detach(|| {
            let work = || {
                let mut buffer = vec![0u8; CHUNK];
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some(path) = paths.get(index) else { break };
                    let named = nar_sha256(path, &mut buffer).map(|hash| nix32(&hash));
                    *results[index].lock().unwrap_or_else(|e| e.into_inner()) = Some(named);
                }
            };
            if threads == 1 {
                work();
            } else {
                std::thread::scope(|scope| {
                    for _ in 0..threads {
                        scope.spawn(work);
                    }
                });
            }
        });
        results
            .into_iter()
            .map(|slot| {
                let named = slot.into_inner().unwrap_or_else(|e| e.into_inner());
                named.expect("every index is hashed").map_err(PyErr::from)
            })
            .collect()
    }
}
