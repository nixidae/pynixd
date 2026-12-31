//! A NAR into the file system, a piece at a time, as `pynixd_store.nar_fs.restore_path` behind `HashingReader` does it,
//! without the case hack.
//!
//! The grammar and the words of its errors are `pynixd_store.nar_parse.NarParser`'s. That parser never takes a byte past
//! the NAR's end, so it asks for a few bytes at a time. This one takes any piece and stops at the end.

use std::collections::HashMap;
use std::ffi::{CString, OsStr};
use std::fs::{DirBuilder, File, OpenOptions, Permissions};
use std::io::{self, Write};
use std::os::fd::IntoRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::nar::{push_string, Hash};
use crate::nix32;

const MAGIC: &[u8] = b"nix-archive-1";
const MAX_TAG: u64 = 32;
const MAX_NAME: u64 = 255;
const MAX_TARGET: u64 = 4095;

/// Why an unpack stopped.
pub enum Stop {
    /// The file system: the path, and why.
    Io(PathBuf, io::Error),
    /// `ArchiveError`.
    Archive(Vec<u8>),
    /// `BadArchive`.
    Bad(Vec<u8>),
    /// `ArchiveEnded`.
    Ended,
    /// A call after the unpack stopped.
    Misused,
}

fn bad(parts: &[&[u8]]) -> Stop {
    Stop::Bad(parts.concat())
}

fn at(path: &Path) -> impl Fn(io::Error) -> Stop + '_ {
    move |error| Stop::Io(path.to_path_buf(), error)
}

#[derive(Clone, Copy, PartialEq)]
enum Step {
    Magic,
    /// The `(` of a node.
    Open,
    Type,
    Kind,
    /// `entry`, or the `)` of the directory.
    Directory,
    EntryOpen,
    NameTag,
    Name,
    NodeTag,
    EntryClose,
    /// `executable` or `contents`.
    Regular,
    Executable,
    ContentsTag,
    Size,
    Contents,
    Padding,
    FileClose,
    TargetTag,
    Target,
    LinkClose,
    Done,
    /// It refused a piece, or `close` ended it.
    Stopped,
}

struct Directory {
    path: PathBuf,
    /// The entry before: names come in the order of their bytes.
    previous: Vec<u8>,
}

enum Node {
    /// No `.links`: written as it comes.
    Plain(PathBuf, File),
    /// Above the inline limit: hashed as it is written.
    Hashed(PathBuf, File, Sha256),
    /// Looked up in `.links` before a byte is written.
    Held(PathBuf, Vec<u8>),
}

struct Links {
    directory: PathBuf,
    inline_limit: u64,
    /// The small files and symlinks this NAR made, by link name: a later copy is a hard link to the first.
    made: HashMap<Hash, PathBuf>,
    missed: Vec<(Vec<u8>, String)>,
    hits: u64,
    hit_bytes: u64,
}

pub struct Unpacked {
    pub hash: Vec<u8>,
    pub size: u64,
    pub missed: Vec<(Vec<u8>, String)>,
    pub hits: u64,
    pub hit_bytes: u64,
}

pub struct Unpack {
    root_length: usize,
    max_depth: usize,
    /// Where the next node goes.
    at: PathBuf,
    step: Step,
    /// The start of a word, a size or a padding that a piece cut.
    cut: Vec<u8>,
    word: Vec<u8>,
    directories: Vec<Directory>,
    executable: bool,
    size: u64,
    left: u64,
    node: Option<Node>,
    links: Option<Links>,
    hasher: Sha256,
    taken: u64,
}

impl Unpack {
    pub fn new(
        root: PathBuf,
        links_dir: Option<PathBuf>,
        inline_limit: u64,
        max_depth: usize,
    ) -> Self {
        Unpack {
            root_length: root.as_os_str().len(),
            max_depth,
            at: root,
            step: Step::Magic,
            cut: Vec::new(),
            word: Vec::new(),
            directories: Vec::new(),
            executable: false,
            size: 0,
            left: 0,
            node: None,
            links: links_dir.map(|directory| Links {
                directory,
                inline_limit,
                made: HashMap::new(),
                missed: Vec::new(),
                hits: 0,
                hit_bytes: 0,
            }),
            hasher: Sha256::new(),
            taken: 0,
        }
    }

    /// Unpack *data*; whether the NAR is complete. An empty piece is the end of the stream.
    pub fn feed(&mut self, data: &[u8]) -> Result<bool, Stop> {
        match self.step {
            Step::Done => return Ok(true),
            Step::Stopped => return Err(Stop::Misused),
            _ => {}
        }
        if data.is_empty() {
            self.close();
            return Err(Stop::Ended);
        }
        let mut rest = data;
        if let Err(stop) = self.run(&mut rest) {
            self.close();
            return Err(stop);
        }
        let taken = data.len() - rest.len();
        self.hasher.update(&data[..taken]);
        self.taken += taken as u64;
        Ok(self.step == Step::Done)
    }

    /// Close the file that is open: a traceback can keep the object alive.
    pub fn close(&mut self) {
        self.node = None;
        if self.step != Step::Done {
            self.step = Step::Stopped;
        }
    }

    /// What the unpack did, once; None before the NAR is complete.
    pub fn finish(&mut self) -> Option<Unpacked> {
        if self.step != Step::Done {
            return None;
        }
        self.step = Step::Stopped;
        let (missed, hits, hit_bytes) = match self.links.as_mut() {
            Some(links) => (std::mem::take(&mut links.missed), links.hits, links.hit_bytes),
            None => (Vec::new(), 0, 0),
        };
        Some(Unpacked {
            hash: self.hasher.finalize_reset().to_vec(),
            size: self.taken,
            missed,
            hits,
            hit_bytes,
        })
    }

    fn run(&mut self, rest: &mut &[u8]) -> Result<(), Stop> {
        loop {
            match self.step {
                Step::Done | Step::Stopped => return Ok(()),
                Step::Size => {
                    if !self.gather(rest, 8) {
                        return Ok(());
                    }
                    self.size = little_endian(&self.cut);
                    self.cut.clear();
                    self.left = self.size;
                    self.start_file()?;
                    self.step = Step::Contents;
                }
                Step::Contents => {
                    if self.left > 0 {
                        if rest.is_empty() {
                            return Ok(());
                        }
                        let take = usize::try_from(self.left).unwrap_or(usize::MAX).min(rest.len());
                        let (now, later) = rest.split_at(take);
                        *rest = later;
                        self.left -= take as u64;
                        self.write(now)?;
                    }
                    if self.left == 0 {
                        self.step = Step::Padding;
                    }
                }
                Step::Padding => {
                    if !self.gather(rest, padding(self.size)) {
                        return Ok(());
                    }
                    let zeros = self.cut.iter().all(|byte| *byte == 0);
                    self.cut.clear();
                    if !zeros {
                        return Err(Stop::Archive(b"non-zero padding".to_vec()));
                    }
                    self.step = Step::FileClose;
                }
                _ => {
                    if !self.read_word(rest)? {
                        return Ok(());
                    }
                    let word = std::mem::take(&mut self.word);
                    let next = self.take_word(&word);
                    self.word = word;
                    self.step = next?;
                }
            }
        }
    }

    /// Fill `cut` to *size* bytes; false when the piece ends first.
    fn gather(&mut self, rest: &mut &[u8], size: usize) -> bool {
        let take = size.saturating_sub(self.cut.len()).min(rest.len());
        let (now, later) = rest.split_at(take);
        self.cut.extend_from_slice(now);
        *rest = later;
        self.cut.len() >= size
    }

    /// The next word into `word` (`readString`, `serialise.cc`); false when the piece ends first.
    fn read_word(&mut self, rest: &mut &[u8]) -> Result<bool, Stop> {
        if self.step == Step::Open && self.directories.len() >= self.max_depth {
            return Err(bad(&[
                b"NAR directory nesting exceeds maximum depth of ",
                self.max_depth.to_string().as_bytes(),
            ]));
        }
        if !self.gather(rest, 8) {
            return Ok(false);
        }
        let size = little_endian(&self.cut[..8]);
        let limit = match self.step {
            Step::Magic => MAGIC.len() as u64,
            Step::Executable => 0,
            Step::Name => MAX_NAME,
            Step::Target => MAX_TARGET,
            _ => MAX_TAG,
        };
        // Refused before its bytes are read, as `readString` does.
        if size > limit {
            return Err(match self.step {
                Step::Magic => bad(&[b"input doesn't look like a Nix archive"]),
                _ => Stop::Archive(b"string is too long".to_vec()),
            });
        }
        let end = 8 + size as usize;
        if !self.gather(rest, end + padding(size)) {
            return Ok(false);
        }
        if self.cut[end..].iter().any(|byte| *byte != 0) {
            return Err(match self.step {
                Step::Magic => bad(&[b"input doesn't look like a Nix archive"]),
                _ => Stop::Archive(b"non-zero padding".to_vec()),
            });
        }
        self.word.clear();
        self.word.extend_from_slice(&self.cut[8..end]);
        self.cut.clear();
        Ok(true)
    }

    fn take_word(&mut self, word: &[u8]) -> Result<Step, Stop> {
        let tag = |wanted: &[u8], next: Step| {
            if word == wanted {
                Ok(next)
            } else {
                Err(bad(&[b"expected tag '", wanted, b"', got '", word, b"'"]))
            }
        };
        match self.step {
            Step::Magic => {
                if word != MAGIC {
                    return Err(bad(&[b"input doesn't look like a Nix archive"]));
                }
                Ok(Step::Open)
            }
            Step::Open => tag(b"(", Step::Type),
            Step::Type => tag(b"type", Step::Kind),
            Step::Kind => match word {
                b"regular" => Ok(Step::Regular),
                b"symlink" => Ok(Step::TargetTag),
                b"directory" => {
                    DirBuilder::new()
                        .mode(0o777)
                        .create(&self.at)
                        .map_err(at(&self.at))?;
                    self.directories.push(Directory {
                        path: self.at.clone(),
                        previous: Vec::new(),
                    });
                    Ok(Step::Directory)
                }
                _ => Err(bad(&[b"unknown file type '", word, b"'"])),
            },
            Step::Directory => match word {
                b")" => {
                    self.directories.pop();
                    Ok(self.after_node())
                }
                b"entry" => Ok(Step::EntryOpen),
                _ => Err(bad(&[b"expected tag 'entry' or ')', got '", word, b"'"])),
            },
            Step::EntryOpen => tag(b"(", Step::NameTag),
            Step::NameTag => tag(b"name", Step::Name),
            Step::Name => self.enter(word),
            Step::NodeTag => tag(b"node", Step::Open),
            Step::EntryClose => tag(b")", Step::Directory),
            Step::Regular => match word {
                b"executable" => {
                    self.executable = true;
                    Ok(Step::Executable)
                }
                b"contents" => {
                    self.executable = false;
                    Ok(Step::Size)
                }
                _ => Err(bad(&[b"expected tag 'contents', got '", word, b"'"])),
            },
            Step::Executable => Ok(Step::ContentsTag),
            Step::ContentsTag => tag(b"contents", Step::Size),
            Step::FileClose => {
                tag(b")", Step::Done)?;
                self.end_file()?;
                Ok(self.after_node())
            }
            Step::TargetTag => tag(b"target", Step::Target),
            Step::Target => {
                if word.is_empty() || word.contains(&0) {
                    return Err(bad(&[b"NAR contains invalid symlink target"]));
                }
                self.symlink(word)?;
                Ok(Step::LinkClose)
            }
            Step::LinkClose => {
                tag(b")", Step::Done)?;
                Ok(self.after_node())
            }
            // `run` takes these: they read no word.
            Step::Size | Step::Contents | Step::Padding | Step::Done | Step::Stopped => {
                Ok(self.step)
            }
        }
    }

    fn after_node(&self) -> Step {
        if self.directories.is_empty() {
            Step::Done
        } else {
            Step::EntryClose
        }
    }

    fn enter(&mut self, name: &[u8]) -> Result<Step, Stop> {
        // `BadFilename::whyInvalid`, as `nar_parse._name_fault` words it.
        let fault: Option<Vec<u8>> = if name.is_empty() {
            Some(b"cannot be empty".to_vec())
        } else if name == b"." || name == b".." {
            Some([b"cannot be '", name, b"'"].concat())
        } else if name.contains(&b'/') {
            Some(b"cannot contain '/'".to_vec())
        } else if name.contains(&0) {
            Some(b"cannot contain a NUL byte".to_vec())
        } else {
            None
        };
        if let Some(fault) = fault {
            return Err(bad(&[b"NAR contains invalid file name '", name, b"': ", &fault]));
        }
        if let Some(directory) = self.directories.last_mut() {
            if name <= directory.previous.as_slice() {
                return Err(bad(&[b"NAR directory is not sorted"]));
            }
            directory.previous.clear();
            directory.previous.extend_from_slice(name);
            self.at = directory.path.join(OsStr::from_bytes(name));
        }
        Ok(Step::NodeTag)
    }

    fn start_file(&mut self) -> Result<(), Stop> {
        let path = self.at.clone();
        self.node = Some(match &self.links {
            Some(links) if self.size <= links.inline_limit => Node::Held(path, Vec::new()),
            Some(_) => {
                let file = create(&path, self.executable)?;
                let hasher = file_hasher(self.executable, self.size);
                Node::Hashed(path, file, hasher)
            }
            None => {
                let file = create(&path, self.executable)?;
                Node::Plain(path, file)
            }
        });
        Ok(())
    }

    fn write(&mut self, data: &[u8]) -> Result<(), Stop> {
        match self.node.as_mut() {
            Some(Node::Plain(path, file)) => file.write_all(data).map_err(at(path)),
            Some(Node::Hashed(path, file, hasher)) => {
                hasher.update(data);
                file.write_all(data).map_err(at(path))
            }
            Some(Node::Held(_, held)) => {
                held.extend_from_slice(data);
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn end_file(&mut self) -> Result<(), Stop> {
        match self.node.take() {
            Some(Node::Plain(path, file)) => close(file).map_err(at(&path)),
            Some(Node::Hashed(path, file, mut hasher)) => {
                close(file).map_err(at(&path))?;
                hasher.update(file_trailer(self.size));
                let name = nix32(&hasher.finalize().into());
                let below = self.below(&path);
                if let Some(links) = self.links.as_mut() {
                    links.missed.push((below, name));
                }
                Ok(())
            }
            Some(Node::Held(path, held)) => {
                let mut hasher = file_hasher(self.executable, self.size);
                hasher.update(&held);
                hasher.update(file_trailer(self.size));
                let executable = self.executable;
                self.place(path, hasher.finalize().into(), self.size, false, |path| {
                    let mut file = create(path, executable)?;
                    file.write_all(&held).map_err(at(path))?;
                    close(file).map_err(at(path))
                })
            }
            None => Ok(()),
        }
    }

    fn symlink(&mut self, target: &[u8]) -> Result<(), Stop> {
        let path = self.at.clone();
        let make = |path: &Path| {
            std::os::unix::fs::symlink(OsStr::from_bytes(target), path).map_err(at(path))
        };
        if self.links.is_none() {
            return make(&path);
        }
        let mut nar = Vec::with_capacity(target.len() + 128);
        for text in [MAGIC, b"(", b"type", b"symlink", b"target", target, b")"] {
            push_string(&mut nar, text);
        }
        self.place(path, Sha256::digest(&nar).into(), target.len() as u64, true, make)
    }

    /// `nar_fs._place_held`: a hard link to the `.links` entry or to the first copy in this NAR, else what *make* makes.
    fn place(
        &mut self,
        path: PathBuf,
        hash: Hash,
        size: u64,
        is_symlink: bool,
        make: impl Fn(&Path) -> Result<(), Stop>,
    ) -> Result<(), Stop> {
        let below = self.below(&path);
        let Some(links) = self.links.as_mut() else {
            return make(&path);
        };
        let name = nix32(&hash);
        let entry = links.directory.join(&name);
        let found = match std::fs::symlink_metadata(&entry) {
            Ok(meta) => Some(meta),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(at(&entry)(error)),
        };
        // A wrong size or type is a corrupt entry; the placement replaces it (`optimise_path`).
        if found.is_some_and(|m| m.size() == size && m.is_symlink() == is_symlink)
            && hard_link(&entry, &path)?
        {
            links.hits += 1;
            links.hit_bytes += size;
            return Ok(());
        }
        if let Some(first) = links.made.get(&hash) {
            if hard_link(first, &path)? {
                return Ok(());
            }
        }
        make(&path)?;
        links.made.insert(hash, path);
        links.missed.push((below, name));
        Ok(())
    }

    fn below(&self, path: &Path) -> Vec<u8> {
        path.as_os_str().as_bytes()[self.root_length..].to_vec()
    }
}

fn little_endian(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .take(8)
        .enumerate()
        .fold(0, |sum, (i, byte)| sum | u64::from(*byte) << (8 * i))
}

fn padding(size: u64) -> usize {
    ((8 - size % 8) % 8) as usize
}

/// SHA-256 over the single-file NAR of a file, up to its first byte.
fn file_hasher(executable: bool, size: u64) -> Sha256 {
    let mut head = Vec::with_capacity(160);
    for text in [MAGIC, b"(", b"type", b"regular"] {
        push_string(&mut head, text);
    }
    if executable {
        push_string(&mut head, b"executable");
        push_string(&mut head, b"");
    }
    push_string(&mut head, b"contents");
    head.extend_from_slice(&size.to_le_bytes());
    let mut hasher = Sha256::new();
    hasher.update(&head);
    hasher
}

fn file_trailer(size: u64) -> Vec<u8> {
    let mut tail = vec![0u8; padding(size)];
    push_string(&mut tail, b")");
    tail
}

/// A new file, as `RestoreSink` creates it (`fs-sink.cc:268`): O_EXCL with O_CREAT follows no symlink.
fn create(path: &Path, executable: bool) -> Result<File, Stop> {
    let make = || {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o666)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        if executable {
            let mode = file.metadata()?.permissions().mode();
            file.set_permissions(Permissions::from_mode(mode & 0o7777 | 0o111))?;
        }
        Ok(file)
    };
    make().map_err(at(path))
}

/// Close *file* and say when it fails: some file systems report a failed write only here.
fn close(file: File) -> io::Result<()> {
    // SAFETY: `into_raw_fd` gives up the descriptor, so nothing else closes it.
    if unsafe { libc::close(file.into_raw_fd()) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// `nar_fs.link_entry`: false when the file system refuses the link and the caller writes the bytes instead.
fn hard_link(existing: &Path, to: &Path) -> Result<bool, Stop> {
    let c = |path: &Path| CString::new(path.as_os_str().as_bytes()).map_err(|e| at(path)(e.into()));
    let (from, target) = (c(existing)?, c(to)?);
    // SAFETY: both are NUL-terminated and live through the call. No flag: a symlink itself is linked, not its target.
    let done = unsafe {
        libc::linkat(libc::AT_FDCWD, from.as_ptr(), libc::AT_FDCWD, target.as_ptr(), 0)
    };
    if done == 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::ENOENT | libc::EMLINK | libc::ENOSPC) => Ok(false),
        _ => Err(at(existing)(error)),
    }
}
