//! A path's NAR as `pynixd_store.nar_fs.dump_path` writes it, without the case hack, a piece at a time.
//!
//! It walks as it reads, so a tree of a million files is never in memory as a plan (`nar::plan`).

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::vec::IntoIter;

use crate::nar::push_string;
use crate::Failure;

struct Directory {
    path: PathBuf,
    /// Its names that are still to come, in the order of their bytes.
    names: IntoIter<OsString>,
}

struct Open {
    path: PathBuf,
    file: File,
    size: u64,
    left: u64,
}

pub struct Dump {
    root: Option<PathBuf>,
    max_depth: usize,
    directories: Vec<Directory>,
    open: Option<Open>,
}

impl Dump {
    pub fn new(root: PathBuf, max_depth: usize) -> Self {
        Dump {
            root: Some(root),
            max_depth,
            directories: Vec::new(),
            open: None,
        }
    }

    /// The next bytes, at least *size* of them unless the NAR ends. Empty at the end.
    pub fn next(&mut self, size: usize) -> Result<Vec<u8>, Failure> {
        let mut out = Vec::with_capacity(size + 1024);
        if let Some(root) = self.root.take() {
            push_string(&mut out, b"nix-archive-1");
            self.enter(root, &mut out)?;
        }
        while out.len() < size {
            if self.open.is_some() {
                self.read(size, &mut out)?;
            } else if let Some(directory) = self.directories.last_mut() {
                match directory.names.next() {
                    Some(name) => {
                        let path = directory.path.join(&name);
                        push_string(&mut out, b"entry");
                        push_string(&mut out, b"(");
                        push_string(&mut out, b"name");
                        push_string(&mut out, name.as_bytes());
                        push_string(&mut out, b"node");
                        self.enter(path, &mut out)?;
                    }
                    None => {
                        self.directories.pop();
                        self.close(&mut out);
                    }
                }
            } else {
                break;
            }
        }
        Ok(out)
    }

    /// The end of a node, and of the entry that holds it.
    fn close(&self, out: &mut Vec<u8>) {
        push_string(out, b")");
        if !self.directories.is_empty() {
            push_string(out, b")");
        }
    }

    fn enter(&mut self, at: PathBuf, out: &mut Vec<u8>) -> Result<(), Failure> {
        if self.directories.len() >= self.max_depth {
            return Err(Failure::Depth(at, self.max_depth));
        }
        let meta = std::fs::symlink_metadata(&at).map_err(|e| Failure::Io(at.clone(), e))?;
        push_string(out, b"(");
        push_string(out, b"type");
        let kind = meta.file_type();
        if kind.is_file() {
            push_string(out, b"regular");
            if meta.permissions().mode() & 0o100 != 0 {
                push_string(out, b"executable");
                push_string(out, b"");
            }
            let (file, size) = open(&at).map_err(|e| Failure::Io(at.clone(), e))?;
            push_string(out, b"contents");
            out.extend_from_slice(&size.to_le_bytes());
            self.open = Some(Open {
                path: at,
                file,
                size,
                left: size,
            });
        } else if kind.is_dir() {
            push_string(out, b"directory");
            let names = names(&at).map_err(|e| Failure::Io(at.clone(), e))?;
            self.directories.push(Directory {
                path: at,
                names: names.into_iter(),
            });
        } else if kind.is_symlink() {
            let target = std::fs::read_link(&at).map_err(|e| Failure::Io(at.clone(), e))?;
            push_string(out, b"symlink");
            push_string(out, b"target");
            push_string(out, target.as_os_str().as_bytes());
            self.close(out);
        } else {
            return Err(Failure::Unsupported(at));
        }
        Ok(())
    }

    /// Contents of the open file until *out* has *size* bytes, and the end of the file's node after the last.
    fn read(&mut self, size: usize, out: &mut Vec<u8>) -> Result<(), Failure> {
        let Some(open) = self.open.as_mut() else {
            return Ok(());
        };
        while open.left > 0 && out.len() < size {
            let from = out.len();
            let want = (size - from).min(usize::try_from(open.left).unwrap_or(usize::MAX));
            out.resize(from + want, 0);
            let got = match open.file.read(&mut out[from..]) {
                Ok(0) => return Err(Failure::Shrank(open.path.clone())),
                Ok(got) => got,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => 0,
                Err(error) => return Err(Failure::Io(open.path.clone(), error)),
            };
            out.truncate(from + got);
            open.left -= got as u64;
        }
        if open.left == 0 {
            out.extend_from_slice(&[0u8; 8][..((8 - open.size % 8) % 8) as usize]);
            self.open = None;
            self.close(out);
        }
        Ok(())
    }
}

fn open(at: &Path) -> io::Result<(File, u64)> {
    let file = File::open(at)?;
    let size = file.metadata()?.len();
    Ok((file, size))
}

fn names(at: &Path) -> io::Result<Vec<OsString>> {
    let mut names = std::fs::read_dir(at)?
        .map(|entry| entry.map(|e| e.file_name()))
        .collect::<io::Result<Vec<OsString>>>()?;
    names.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    Ok(names)
}
