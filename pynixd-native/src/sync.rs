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
    let io = |error| Failure::Io(path.to_path_buf(), error);
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(libc_flags(directory));
    let file: File = options.open(path).map_err(io)?;
    file.sync_all().map_err(io)
}

/// `O_NOFOLLOW`, and `O_DIRECTORY` for a directory, as `pynixd_store.add._fsync` opens them. From `libc`: their
/// values differ between x86_64 and aarch64.
fn libc_flags(directory: bool) -> i32 {
    libc::O_NOFOLLOW | if directory { libc::O_DIRECTORY } else { 0 }
}
