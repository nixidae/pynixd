//! A build pod's build container runs this as its first process, from `/bin/launcher`, outside `/nix`: the
//! container's `/nix` holds the derivation's inputs alone (pynixd/docs/design/build-pod-isolation.md).
//!
//! `launcher <dir> -- <builder> [args...]`, where the controller owns `<dir>` on the pod's shared `/build`:
//!
//! 1. wait for `<dir>/ready`, which the controller writes once the build's directory and etc files are in place;
//! 2. open `<dir>/log`, a FIFO the controller already reads;
//! 3. run the builder on a pseudo-terminal, as Nix does, and copy the terminal's output to the log;
//! 4. write its status to `<dir>/exit` (temporary file, then rename), and exit with it.
//!
//! The terminal is Nix's (`derivation-builder.cc` `openSlave`, `child.cc` `commonChildInit`): raw mode, so no
//! `\n` becomes `\r\n`; stdout and stderr both; stdin `/dev/null`; a session of its own, so no controlling
//! terminal.
//!
//! The status is the exit code, or 128 plus the signal that ended the builder, as a shell reports it.
//! The launcher's own errors go to its stderr, the container's log, and end it with 127.

use std::ffi::{c_char, c_int, c_short, c_ulong, CStr};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, ExitStatus, Stdio};
use std::thread::sleep;
use std::time::Duration;

const POLL: Duration = Duration::from_millis(20);
const O_RDWR: c_int = 0o2;
const O_NOCTTY: c_int = 0o400;
const O_NONBLOCK: c_int = 0o4000;
const F_GETFL: c_int = 3;
const F_SETFL: c_int = 4;
const POLLIN: c_short = 1;
const TCSANOW: c_int = 0;
const EIO: i32 = 5;

#[repr(C)]
struct PollFd {
    fd: c_int,
    events: c_short,
    revents: c_short,
}

/// `struct termios` is 60 bytes on Linux; this holds it whatever its layout, and only libc reads the fields.
#[repr(C, align(8))]
struct Termios([u8; 256]);

extern "C" {
    fn posix_openpt(flags: c_int) -> c_int;
    fn unlockpt(fd: c_int) -> c_int;
    fn ptsname_r(fd: c_int, buf: *mut c_char, len: usize) -> c_int;
    fn tcgetattr(fd: c_int, term: *mut Termios) -> c_int;
    fn tcsetattr(fd: c_int, action: c_int, term: *const Termios) -> c_int;
    fn cfmakeraw(term: *mut Termios);
    fn setsid() -> c_int;
    fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
    fn poll(fds: *mut PollFd, nfds: c_ulong, timeout: c_int) -> c_int;
}

fn check(result: c_int, what: &str) -> Result<c_int, String> {
    if result < 0 {
        Err(format!("{what}: {}", io::Error::last_os_error()))
    } else {
        Ok(result)
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(status) => ExitCode::from(status),
        Err(message) => {
            eprintln!("launcher: {message}");
            ExitCode::from(127)
        }
    }
}

/// The master, non-blocking, and the slave in raw mode.
fn terminal() -> Result<(File, File), String> {
    // SAFETY: plain libc calls on descriptors this function owns; the buffers outlive each call.
    unsafe {
        let master = check(posix_openpt(O_RDWR | O_NOCTTY), "opening a pseudo-terminal")?;
        let master = File::from(OwnedFd::from_raw_fd(master));
        check(unlockpt(master.as_raw_fd()), "unlocking the pseudo-terminal")?;
        let mut name = [0 as c_char; 128];
        if ptsname_r(master.as_raw_fd(), name.as_mut_ptr(), name.len()) != 0 {
            return Err(format!("naming the pseudo-terminal: {}", io::Error::last_os_error()));
        }
        let name = CStr::from_ptr(name.as_ptr()).to_string_lossy().into_owned();
        let slave = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(O_NOCTTY)
            .open(&name)
            .map_err(|e| format!("opening {name}: {e}"))?;
        let mut term = Termios([0; 256]);
        check(tcgetattr(slave.as_raw_fd(), &mut term), "reading the terminal's mode")?;
        cfmakeraw(&mut term);
        check(tcsetattr(slave.as_raw_fd(), TCSANOW, &term), "putting the terminal in raw mode")?;
        let flags = check(fcntl(master.as_raw_fd(), F_GETFL), "reading the master's flags")?;
        check(fcntl(master.as_raw_fd(), F_SETFL, flags | O_NONBLOCK), "making the master non-blocking")?;
        Ok((master, slave))
    }
}

/// Copy what the master holds now. `false` once no process holds the slave: Linux reads `EIO` then.
fn drain(master: &mut File, log: &mut File) -> Result<bool, String> {
    let mut buf = [0u8; 65536];
    loop {
        match master.read(&mut buf) {
            Ok(0) => return Ok(false),
            Ok(n) => log.write_all(&buf[..n]).map_err(|e| format!("writing the log: {e}"))?,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(true),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) if e.raw_os_error() == Some(EIO) => return Ok(false),
            Err(e) => return Err(format!("reading the terminal: {e}")),
        }
    }
}

fn status_code(status: ExitStatus) -> u8 {
    match (status.code(), status.signal()) {
        (Some(code), _) => u8::try_from(code).unwrap_or(127),
        (None, Some(signal)) => u8::try_from(128 + signal).unwrap_or(127),
        (None, None) => 127,
    }
}

fn run() -> Result<u8, String> {
    let mut args = std::env::args_os().skip(1);
    let dir = PathBuf::from(args.next().ok_or("usage: launcher <dir> -- <builder> [args...]")?);
    if args.next().as_deref() != Some("--".as_ref()) {
        return Err("usage: launcher <dir> -- <builder> [args...]".into());
    }
    let builder = args.next().ok_or("no builder after --")?;
    let rest: Vec<_> = args.collect();

    while !dir.join("ready").exists() {
        sleep(POLL);
    }
    // Opening a FIFO for writing blocks until its reader is there: the controller opens it before `ready`.
    let mut log = OpenOptions::new()
        .write(true)
        .open(dir.join("log"))
        .map_err(|e| format!("opening {}: {e}", dir.join("log").display()))?;
    let (mut master, slave) = terminal()?;
    let out = slave.try_clone().map_err(|e| format!("duplicating the terminal: {e}"))?;

    let mut command = Command::new(&builder);
    command.args(&rest).stdin(Stdio::null()).stdout(Stdio::from(out)).stderr(Stdio::from(slave));
    // SAFETY: `setsid` is async-signal-safe, which is all a `pre_exec` hook may call.
    unsafe {
        command.pre_exec(|| if setsid() < 0 { Err(io::Error::last_os_error()) } else { Ok(()) });
    }
    let spawned = command.spawn();
    // The command holds the slave until it goes: only the builder may, or the master never reads its end.
    drop(command);
    let mut child = match spawned {
        Ok(child) => child,
        // The build's own log says why, and the exit file ends the controller's wait.
        Err(e) => {
            let _ = writeln!(log, "launcher: starting {}: {e}", Path::new(&builder).display());
            write_exit(&dir, 127).map_err(|e| format!("writing the exit status: {e}"))?;
            return Ok(127);
        }
    };
    let status = loop {
        let mut fd = PollFd { fd: master.as_raw_fd(), events: POLLIN, revents: 0 };
        // SAFETY: one valid pollfd, for the call's duration.
        unsafe { poll(&mut fd, 1, 100) };
        let open = drain(&mut master, &mut log)?;
        if let Some(status) = child.try_wait().map_err(|e| format!("waiting for the builder: {e}"))? {
            break status;
        }
        if !open {
            break child.wait().map_err(|e| format!("waiting for the builder: {e}"))?;
        }
    };
    // What the builder wrote before it ended. A process it left behind does not hold the build open: the
    // container's PID namespace ends with this process.
    drain(&mut master, &mut log)?;
    let code = status_code(status);
    write_exit(&dir, code).map_err(|e| format!("writing the exit status: {e}"))?;
    Ok(code)
}

fn write_exit(dir: &Path, code: u8) -> io::Result<()> {
    let partial = dir.join("exit.partial");
    // The builder can write this directory: a link it left here is removed, never followed.
    match fs::remove_file(&partial) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut file = OpenOptions::new().write(true).create_new(true).open(&partial)?;
    writeln!(file, "{code}")?;
    file.sync_all()?;
    fs::rename(partial, dir.join("exit"))
}
