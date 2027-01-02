use std::{
    io,
    path::Path,
    process::{Command, Stdio},
};

pub use std::process::Child as Process;

use crate::{ipc, own_program, unix::keep_open_files};

/// Starts `yonder daemon run` in a new session without a controlling terminal, so closing the terminal does
/// not kill the daemon and `ssh` cannot prompt for a password there. Always returns `false` as the second
/// value because Unix has no Windows job object that could terminate it.
pub async fn launch(working_directory: &Path) -> io::Result<(Process, bool)> {
    // Validate the socket path before spawning, because the detached daemon cannot report path errors back.
    ipc::address(working_directory)?;

    let mut command = Command::new(own_program()?);
    command
        .args(["daemon", "run", "--new-session"])
        .current_dir(working_directory)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    // Mark extra file descriptors close-on-exec so the daemon does not inherit them from our parent.
    // Otherwise a program reading from an inherited pipe until EOF would block until the daemon exits.
    keep_open_files()?;
    Ok((command.spawn()?, false))
}

/// Returns the exit code of a process if it has ended (`-1` when ended by a signal), or `None` while it is
/// still running.
pub fn exit_code(process: &mut Process) -> io::Result<Option<i32>> {
    let status = process.try_wait()?;
    Ok(status.map(|status| status.code().unwrap_or(-1)))
}
