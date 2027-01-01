//! `recursiveSync`: the files and directories under a path, and one `fsync` each.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use crate::Failure;

/// The regular files and the directories under *root*, *root* included; neither follows a symlink.
pub fn walk(root: &Path) -> Result<(Vec<PathBuf>, Vec<PathBuf>), Failure> {
    let io = |at: &Path| {
        let at = at.to_path_buf();
        move |error| Failure::Io(at, error)
    };
    let kind = std::fs::symlink_metadata(root)
        .map_err(io(root))?
        .file_type();
    if kind.is_file() {
        return Ok((vec![root.to_path_buf()], Vec::new()));
    }
    if !kind.is_dir() {
        return Ok((Vec::new(), Vec::new()));
    }
    let (mut files, mut directories) = (Vec::new(), Vec::new());
    let mut pending = vec![root.to_path_buf()];
    while let Some(current) = pending.pop() {
        for entry in std::fs::read_dir(&current).map_err(io(&current))? {
            let entry = entry.map_err(io(&current))?;
            let kind = entry.file_type().map_err(io(&entry.path()))?;
            if kind.is_dir() {
                pending.push(entry.path());
            } else if kind.is_file() {
                files.push(entry.path());
            }
        }
        directories.push(current);
    }
    Ok((files, directories))
}

pub fn fsync(path: &Path, directory: bool) -> Result<(), Failure> {
    open(path, directory)?
        .sync_all()
        .map_err(|error| Failure::Io(path.to_path_buf(), error))
}

/// Start to write a file's data, and do not wait for the writes to end: `startFsync` (`fs-sink.cc:233`). It makes
/// nothing durable.
///
/// Called for every file before the first [`fsync`]: a file system with a journal then commits many of them at once,
/// where each `fsync` alone waits for a commit of its own. On ext4, 1,875 files with 3 MB in total took 0.2 s and not
/// 6.4 s; btrfs gains nothing.
///
/// An error of this call is a failed sync. Where ext4 finds no blocks for the data, it drops the pages and tells only the
/// call that started the write (`mpage_map_and_submit_extent`): the `fsync` after it finds nothing to write, and succeeds.
#[cfg(target_os = "linux")]
pub fn start_write(path: &Path) -> Result<(), Failure> {
    use std::os::fd::AsRawFd;

    let file = open(path, false)?;
    // SAFETY: the descriptor is open for the whole call, which takes no pointer.
    let done = unsafe { libc::sync_file_range(file.as_raw_fd(), 0, 0, libc::SYNC_FILE_RANGE_WRITE) };
    if done == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    match error.raw_os_error() {
        // No such call here, or a seccomp filter refuses it; or the data is still to write. The `fsync` does all of it.
        Some(
            libc::ENOSYS
            | libc::EOPNOTSUPP
            | libc::EPERM
            | libc::ENOMEM
            | libc::EAGAIN
            | libc::EINTR,
        ) => Ok(()),
        _ => Err(Failure::Io(path.to_path_buf(), error)),
    }
}

#[cfg(not(target_os = "linux"))]
pub fn start_write(_path: &Path) -> Result<(), Failure> {
    Ok(())
}

fn open(path: &Path, directory: bool) -> Result<File, Failure> {
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(libc_flags(directory));
    options
        .open(path)
        .map_err(|error| Failure::Io(path.to_path_buf(), error))
}

/// `O_NOFOLLOW`, and `O_DIRECTORY` for a directory, as `pynixd_store.add._fsync` opens them. From `libc`: their
/// values differ between x86_64 and aarch64.
fn libc_flags(directory: bool) -> i32 {
    libc::O_NOFOLLOW | if directory { libc::O_DIRECTORY } else { 0 }
}
