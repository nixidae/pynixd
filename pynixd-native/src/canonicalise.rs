//! `canonicalisePathMetaData` (`posix-fs-canonicalise.cc:42`) as `pynixd_store.add.canonicalise` does it, in two
//! passes: the walk checks every entry against a snapshot of its metadata, then the fixes run on several threads.
//!
//! The serial walk sees a hard link's second name after the first was chowned, and accepts it through *seen*. In the
//! snapshot every name of an in-range inode is in range, so each is fixed again to the same result.

use std::collections::HashSet;
use std::ffi::{CStr, CString};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use crate::Failure;

const S_IFMT: u32 = 0o170000;
const S_IFREG: u32 = 0o100000;
const S_IFDIR: u32 = 0o040000;
const S_IFLNK: u32 = 0o120000;
const S_IXUSR: u32 = 0o100;

pub struct Entry {
    path: PathBuf,
    mode: u32,
    uid: u32,
    mtime: i64,
    atime: i64,
    atime_nsec: i64,
}

pub struct Settings<'a> {
    pub ignored_acls: &'a HashSet<Vec<u8>>,
    pub uid_range: Option<(u32, u32)>,
    pub euid: u32,
    pub egid: u32,
    pub mtime: i64,
}

/// The entries under *root* in `os.listdir` order, *root* first, each checked: a supported type, and with a uid range,
/// owned inside it or a name of an inode in *seen*. Adds each checked inode to *seen*.
pub fn walk(
    root: &Path,
    settings: &Settings,
    seen: &mut HashSet<(u64, u64)>,
) -> Result<Vec<Entry>, Failure> {
    let mut entries = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(at) = pending.pop() {
        let meta = std::fs::symlink_metadata(&at).map_err(|e| Failure::Io(at.clone(), e))?;
        let kind = meta.mode() & S_IFMT;
        if kind != S_IFREG && kind != S_IFDIR && kind != S_IFLNK {
            return Err(Failure::UnsupportedInStore(at));
        }
        if let Some((low, high)) = settings.uid_range {
            if !(low..=high).contains(&meta.uid()) {
                if kind == S_IFDIR || !seen.contains(&(meta.dev(), meta.ino())) {
                    return Err(Failure::Ownership(at));
                }
                continue;
            }
        }
        seen.insert((meta.dev(), meta.ino()));
        if kind == S_IFDIR {
            let mut children = Vec::new();
            for child in std::fs::read_dir(&at).map_err(|e| Failure::Io(at.clone(), e))? {
                children.push(child.map_err(|e| Failure::Io(at.clone(), e))?.path());
            }
            // A stack: reversed, so the first name comes off first, as `_walk` recurses.
            pending.extend(children.into_iter().rev());
        }
        entries.push(Entry {
            path: at,
            mode: meta.mode(),
            uid: meta.uid(),
            mtime: meta.mtime(),
            atime: meta.atime(),
            atime_nsec: meta.atime_nsec(),
        });
    }
    Ok(entries)
}

fn c_path(path: &Path) -> CString {
    CString::new(path.as_os_str().as_bytes()).expect("a path has no NUL byte")
}

fn check(path: &Path, result: libc::c_int) -> Result<(), Failure> {
    if result == 0 {
        Ok(())
    } else {
        Err(Failure::Io(path.to_path_buf(), io::Error::last_os_error()))
    }
}

#[cfg(target_os = "linux")]
fn remove_acls(path: &Path, c: &CStr, ignored: &HashSet<Vec<u8>>) -> Result<(), Failure> {
    let listed = unsafe { libc::llistxattr(c.as_ptr(), std::ptr::null_mut(), 0) };
    if listed < 0 {
        let error = io::Error::last_os_error();
        return match error.raw_os_error() {
            Some(libc::ENOTSUP) | Some(libc::ENODATA) => Ok(()),
            _ => Err(Failure::Io(path.to_path_buf(), error)),
        };
    }
    if listed == 0 {
        return Ok(());
    }
    let mut buffer = vec![0u8; listed as usize];
    let got = unsafe { libc::llistxattr(c.as_ptr(), buffer.as_mut_ptr().cast(), buffer.len()) };
    if got < 0 {
        return Err(Failure::Io(path.to_path_buf(), io::Error::last_os_error()));
    }
    buffer.truncate(got as usize);
    for name in buffer.split(|&b| b == 0).filter(|name| !name.is_empty()) {
        if ignored.contains(name) {
            continue;
        }
        let c_name = CString::new(name).expect("an xattr name has no NUL byte");
        check(path, unsafe {
            libc::lremovexattr(c.as_ptr(), c_name.as_ptr())
        })?;
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn remove_acls(_: &Path, _: &CStr, _: &HashSet<Vec<u8>>) -> Result<(), Failure> {
    Ok(())
}

/// One entry's fixes, as `canonicalise`'s loop body makes them.
pub fn fix(entry: &Entry, settings: &Settings) -> Result<(), Failure> {
    let path = &entry.path;
    let c = c_path(path);
    remove_acls(path, &c, settings.ignored_acls)?;
    let kind = entry.mode & S_IFMT;
    if kind != S_IFLNK {
        let mode = entry.mode & 0o7777;
        let is_dir = kind == S_IFDIR;
        if (mode != 0o444 || is_dir) && mode != 0o555 {
            let wanted = 0o444
                | if entry.mode & S_IXUSR != 0 || is_dir {
                    0o111
                } else {
                    0
                };
            check(path, unsafe {
                libc::chmod(c.as_ptr(), wanted as libc::mode_t)
            })?;
        }
    }
    if entry.mtime != settings.mtime {
        let times = [
            libc::timespec {
                tv_sec: entry.atime as libc::time_t,
                tv_nsec: entry.atime_nsec as _,
            },
            libc::timespec {
                tv_sec: settings.mtime as libc::time_t,
                tv_nsec: 0,
            },
        ];
        check(path, unsafe {
            libc::utimensat(
                libc::AT_FDCWD,
                c.as_ptr(),
                times.as_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        })?;
    }
    if entry.uid != settings.euid {
        check(path, unsafe {
            libc::lchown(c.as_ptr(), settings.euid, settings.egid)
        })?;
    }
    Ok(())
}
