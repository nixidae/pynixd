//! A path's NAR as `pynixd_store.nar_fs.dump_path` writes it, without the case hack: the framing in memory, each
//! file's contents read where they lie.

use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::Failure;

pub const HASH_LEN: usize = 32;
pub type Hash = [u8; HASH_LEN];

pub enum Piece {
    Bytes(Vec<u8>),
    File(PathBuf, u64),
}

/// A NAR string: its length as a little-endian u64, the bytes, and zeros to a multiple of 8.
pub fn push_string(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(bytes);
    out.extend_from_slice(&[0u8; 8][..(8 - bytes.len() % 8) % 8]);
}

/// The NAR of *root* as framing bytes and the files whose contents go between them, in stream order.
pub fn plan(root: &Path, max_depth: usize) -> Result<Vec<Piece>, Failure> {
    let mut pieces = Vec::new();
    let mut out = Vec::new();
    push_string(&mut out, b"nix-archive-1");
    node(root, 0, max_depth, &mut out, &mut pieces)?;
    pieces.push(Piece::Bytes(out));
    Ok(pieces)
}

fn node(
    at: &Path,
    depth: usize,
    max_depth: usize,
    out: &mut Vec<u8>,
    pieces: &mut Vec<Piece>,
) -> Result<(), Failure> {
    if depth >= max_depth {
        return Err(Failure::Depth(at.to_path_buf(), max_depth));
    }
    let io = |error| Failure::Io(at.to_path_buf(), error);
    let meta = std::fs::symlink_metadata(at).map_err(io)?;
    push_string(out, b"(");
    push_string(out, b"type");
    let kind = meta.file_type();
    if kind.is_file() {
        push_string(out, b"regular");
        if meta.permissions().mode() & 0o100 != 0 {
            push_string(out, b"executable");
            push_string(out, b"");
        }
        push_string(out, b"contents");
        out.extend_from_slice(&meta.len().to_le_bytes());
        pieces.push(Piece::Bytes(std::mem::take(out)));
        pieces.push(Piece::File(at.to_path_buf(), meta.len()));
        out.extend_from_slice(&[0u8; 8][..((8 - meta.len() % 8) % 8) as usize]);
    } else if kind.is_dir() {
        push_string(out, b"directory");
        let mut names = std::fs::read_dir(at)
            .and_then(|entries| {
                entries
                    .map(|entry| entry.map(|e| e.file_name()))
                    .collect::<io::Result<Vec<OsString>>>()
            })
            .map_err(io)?;
        names.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        for name in names {
            push_string(out, b"entry");
            push_string(out, b"(");
            push_string(out, b"name");
            push_string(out, name.as_bytes());
            push_string(out, b"node");
            node(&at.join(&name), depth + 1, max_depth, out, pieces)?;
            push_string(out, b")");
        }
    } else if kind.is_symlink() {
        let target = std::fs::read_link(at).map_err(io)?;
        push_string(out, b"symlink");
        push_string(out, b"target");
        push_string(out, target.as_os_str().as_bytes());
    } else {
        return Err(Failure::Unsupported(at.to_path_buf()));
    }
    push_string(out, b")");
    Ok(())
}

/// Each piece of the *size* bytes of the file at *path*, in order, to *sink*.
pub fn read_contents(
    path: &Path,
    size: u64,
    buffer: &mut [u8],
    mut sink: impl FnMut(&[u8]),
) -> Result<(), Failure> {
    let io = |error| Failure::Io(path.to_path_buf(), error);
    let mut file = File::open(path).map_err(io)?;
    if file.metadata().map_err(io)?.len() != size {
        return Err(Failure::Changed(path.to_path_buf()));
    }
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
        sink(&buffer[..got]);
        left -= got as u64;
    }
    Ok(())
}

/// The SHA-256 of a plan's stream, and its length.
pub fn hash(pieces: &[Piece], buffer: &mut [u8]) -> Result<(Hash, u64), Failure> {
    let mut digest = Sha256::new();
    let mut size = 0u64;
    for piece in pieces {
        match piece {
            Piece::Bytes(bytes) => {
                digest.update(bytes);
                size += bytes.len() as u64;
            }
            Piece::File(path, length) => {
                read_contents(path, *length, buffer, |data| digest.update(data))?;
                size += length;
            }
        }
    }
    Ok((digest.finalize().into(), size))
}

fn is_nix32(byte: u8) -> bool {
    matches!(byte, b'0'..=b'9' | b'a'..=b'd' | b'f'..=b'n' | b'p'..=b's' | b'v'..=b'z')
}

/// `RefScanSink` (`references.cc:41`): each window of 32 Nix32 bytes in the stream fed to it that is a wanted hash.
pub struct Scanner<'a> {
    wanted: &'a HashSet<Hash>,
    pub found: HashSet<Hash>,
    /// The last bytes of a Nix32 run that reached the end of the last feed, at most 31.
    carry: Vec<u8>,
}

impl<'a> Scanner<'a> {
    pub fn new(wanted: &'a HashSet<Hash>) -> Self {
        Scanner {
            wanted,
            found: HashSet::new(),
            carry: Vec::with_capacity(2 * HASH_LEN),
        }
    }

    pub fn feed(&mut self, data: &[u8]) {
        let mut i = 0;
        while i < data.len() {
            if !is_nix32(data[i]) {
                self.carry.clear();
                i += 1;
                continue;
            }
            let start = i;
            while i < data.len() && is_nix32(data[i]) {
                i += 1;
            }
            let run = &data[start..i];
            if start == 0 && !self.carry.is_empty() {
                // The windows that start in the carry end within the run's first 31 bytes.
                let carried = self.carry.len();
                self.carry
                    .extend_from_slice(&run[..run.len().min(HASH_LEN - 1)]);
                let joined = std::mem::take(&mut self.carry);
                for (offset, window) in joined.windows(HASH_LEN).enumerate() {
                    if offset < carried {
                        self.check(window);
                    }
                }
                self.carry = joined;
                self.carry.truncate(carried);
            }
            for window in run.windows(HASH_LEN) {
                self.check(window);
            }
            if i == data.len() {
                let mut tail = std::mem::take(&mut self.carry);
                if start != 0 {
                    tail.clear();
                }
                tail.extend_from_slice(run);
                let keep = tail.len().saturating_sub(HASH_LEN - 1);
                tail.drain(..keep);
                self.carry = tail;
            } else {
                self.carry.clear();
            }
        }
    }

    fn check(&mut self, window: &[u8]) {
        if let Ok(hash) = <Hash>::try_from(window) {
            if self.wanted.contains(&hash) {
                self.found.insert(hash);
            }
        }
    }
}

/// What a worker keeps of one file for the stitch: the whole of a short one, the ends of a long one.
pub enum Edges {
    Whole(Vec<u8>),
    Ends(Vec<u8>, Vec<u8>),
}

/// Scans one file's contents, and keeps the bytes a window that also covers framing can reach.
pub fn scan_file(
    path: &Path,
    size: u64,
    wanted: &HashSet<Hash>,
    buffer: &mut [u8],
) -> Result<(HashSet<Hash>, Edges), Failure> {
    let reach = HASH_LEN - 1;
    let mut scanner = Scanner::new(wanted);
    let mut head = Vec::with_capacity(reach);
    let mut tail: Vec<u8> = Vec::with_capacity(2 * reach);
    read_contents(path, size, buffer, |data| {
        scanner.feed(data);
        if head.len() < reach {
            head.extend_from_slice(&data[..data.len().min(reach - head.len())]);
        }
        tail.extend_from_slice(&data[data.len().saturating_sub(reach)..]);
        let keep = tail.len().saturating_sub(reach);
        tail.drain(..keep);
    })?;
    let edges = if size <= 2 * reach as u64 {
        let mut whole = head;
        whole.extend_from_slice(&tail[tail.len().saturating_sub(size as usize - whole.len())..]);
        Edges::Whole(whole)
    } else {
        Edges::Ends(head, tail)
    };
    Ok((scanner.found, edges))
}
