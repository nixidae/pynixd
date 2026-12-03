//! A build pod's build container runs this as its first process, from `/bin/launcher`, outside `/nix`: the
//! container's `/nix` holds the derivation's inputs alone (pynixd/docs/design/build-pod-isolation.md).
//!
//! `launcher <dir> -- <builder> [args...]`, where the controller owns `<dir>` on the pod's shared `/build`:
//!
//! 1. wait for `<dir>/ready`, which the controller writes once the build's directory and etc files are in place;
//! 2. open `<dir>/log`, a FIFO the controller already reads, as the builder's stdout and stderr;
//! 3. run the builder, with the container's environment and working directory;
//! 4. write its status to `<dir>/exit` (temporary file, then rename), and exit with it.
//!
//! The status is the exit code, or 128 plus the signal that ended the builder, as a shell reports it.
//! The launcher's own errors go to its stderr, the container's log, and end it with 127.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::thread::sleep;
use std::time::Duration;

const POLL: Duration = Duration::from_millis(20);

fn main() -> ExitCode {
    match run() {
        Ok(status) => ExitCode::from(status),
        Err(message) => {
            eprintln!("launcher: {message}");
            ExitCode::from(127)
        }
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
    let log = OpenOptions::new()
        .write(true)
        .open(dir.join("log"))
        .map_err(|e| format!("opening {}: {e}", dir.join("log").display()))?;
    let out = log.try_clone().map_err(|e| format!("duplicating the log: {e}"))?;
    let err = log.try_clone().map_err(|e| format!("duplicating the log: {e}"))?;

    let started = Command::new(&builder)
        .args(&rest)
        .stdin(Stdio::null())
        .stdout(Stdio::from(out))
        .stderr(Stdio::from(err))
        .status();
    let code = match started {
        Ok(status) => match (status.code(), status.signal()) {
            (Some(code), _) => u8::try_from(code).unwrap_or(127),
            (None, Some(signal)) => u8::try_from(128 + signal).unwrap_or(127),
            (None, None) => 127,
        },
        // The build's own log says why, and the exit file ends the controller's wait.
        Err(e) => {
            let mut log = log;
            let _ = writeln!(log, "launcher: starting {}: {e}", Path::new(&builder).display());
            127
        }
    };
    write_exit(&dir, code).map_err(|e| format!("writing the exit status: {e}"))?;
    Ok(code)
}

fn write_exit(dir: &Path, code: u8) -> std::io::Result<()> {
    let partial = dir.join("exit.partial");
    let mut file = File::create(&partial)?;
    writeln!(file, "{code}")?;
    file.sync_all()?;
    fs::rename(partial, dir.join("exit"))
}
