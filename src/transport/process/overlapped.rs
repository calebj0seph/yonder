//! Overlapped named pipes for Windows' `ssh.exe`.

use std::{
    fs::OpenOptions, io, os::windows::fs::OpenOptionsExt, path::Path, process::Stdio,
    time::Duration,
};

use tokio::{
    net::windows::named_pipe::{NamedPipeServer, ServerOptions},
    process::Command,
    time::timeout,
};
use winsafe::co::FILE_FLAG;

use super::SshProcess;
use crate::{ipc::random_hex, transport::output::OutputReader};

#[cfg(test)]
mod tests;

/// Environment variable telling `ssh.exe` 9.8.2 and later which pipe mode it has. Earlier versions ignore it.
pub const STDIO_MODE: &str = "OPENSSH_STDIO_MODE";

/// Undocumented OpenSSH variable telling versions before 9.8.2 the same handle types. Because OpenSSH uses it
/// internally for child processes and could change its format, newer versions never receive it.
const HANDLE_TYPES: &str = "c28fc6f98a2c44abbbd89d6a3037d0d9_POSIX_FD_STATE";

/// Base64-encoded handle table: a 32-bit count of extra handles (0), the type for each of the three standard
/// handles (2, meaning overlapped), and a padding byte.
const THREE_OVERLAPPED_HANDLES: &str = "AAAAAAICAgA=";

const VERSION_TIME_LIMIT: Duration = Duration::from_secs(5);

pub async fn start(mut command: Command, program: &Path) -> io::Result<SshProcess> {
    command.env(STDIO_MODE, "nonsock");
    if needs_handle_types(&version(program).await?) {
        command.env(HANDLE_TYPES, THREE_OVERLAPPED_HANDLES);
    }

    let (stdin, child_stdin) = pipe(Direction::ToChild).await?;
    let (stdout, child_stdout) = pipe(Direction::FromChild).await?;
    let (stderr, child_stderr) = pipe(Direction::FromChild).await?;

    let child = command
        .stdin(child_stdin)
        .stdout(child_stdout)
        .stderr(child_stderr)
        .spawn()?;

    // Drop `command` to close our copies of the child pipe ends, or stdout and stderr would never reach EOF.
    drop(command);

    Ok(SshProcess {
        child,
        stdin: Box::new(stdin),
        stdout: Box::new(stdout),
        stderr: OutputReader::start(stderr),
    })
}

/// Runs `ssh -V` and returns its stderr output.
async fn version(program: &Path) -> io::Result<String> {
    let mut command = Command::new(program);
    command.arg("-V").stdin(Stdio::null()).kill_on_drop(true);
    let output = timeout(VERSION_TIME_LIMIT, command.output()).await??;
    Ok(String::from_utf8_lossy(&output.stderr).into_owned())
}

/// Returns whether `ssh -V` reports a Windows `ssh.exe` version too old to support [`STDIO_MODE`].
fn needs_handle_types(version: &str) -> bool {
    let Some(version) = version.strip_prefix("OpenSSH_for_Windows_") else {
        return false;
    };

    let mut numbers = version
        .split(|c: char| !c.is_ascii_digit())
        .map_while(|number| number.parse::<u32>().ok());
    let first_three = [(); 3].map(|()| numbers.next().unwrap_or(0));
    first_three < [9, 8, 2]
}

enum Direction {
    ToChild,
    FromChild,
}

/// Creates a one-way overlapped named pipe and returns our server end and the child's client end.
///
/// Another user could race to open the pipe before we open the child's end. Because `max_instances` is 1,
/// our open of the child's end then fails before any data is written.
async fn pipe(direction: Direction) -> io::Result<(NamedPipeServer, Stdio)> {
    let name = format!(r"\\.\pipe\yonder-{}", random_hex()?);
    let is_to_child = matches!(direction, Direction::ToChild);

    let ours = ServerOptions::new()
        .access_outbound(is_to_child)
        .access_inbound(!is_to_child)
        .first_pipe_instance(true)
        .max_instances(1)
        .reject_remote_clients(true)
        .create(&name)?;

    let childs = OpenOptions::new()
        .read(is_to_child)
        .write(!is_to_child)
        .custom_flags(FILE_FLAG::OVERLAPPED.raw())
        .open(&name)?;

    // The child end is already open, so `connect` completes immediately. Tokio requires it before reads.
    ours.connect().await?;
    Ok((ours, childs.into()))
}
