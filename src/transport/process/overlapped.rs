//! Overlapped pipes for Windows' `ssh.exe`.

use std::{
    fs::OpenOptions, io, os::windows::fs::OpenOptionsExt, path::Path, process::Stdio,
    time::Duration,
};

use tokio::{
    net::windows::named_pipe::{NamedPipeServer, ServerOptions},
    process::Command,
    time::timeout,
};

use super::SshProcess;
use crate::transport::output::OutputReader;

#[cfg(test)]
mod tests;

/// Tells `ssh.exe` 9.8.2 and later which kind of pipes it has. Earlier versions ignore it.
pub const STDIO_MODE: &str = "OPENSSH_STDIO_MODE";

/// Tells earlier versions the same. OpenSSH uses this undocumented variable for its own child
/// processes, so later versions, which could change its format, never get it.
const HANDLE_TYPES: &str = "c28fc6f98a2c44abbbd89d6a3037d0d9_POSIX_FD_STATE";

/// Base64 of a 32-bit count of extra handles (0), the type of each standard handle (2, which is
/// overlapped) and a byte of padding.
const THREE_OVERLAPPED_HANDLES: &str = "AAAAAAICAgA=";

const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;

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
    // `command` holds copies of the child's ends. Until they close, the output never ends.
    drop(command);
    Ok(SshProcess {
        child,
        stdin: Box::new(stdin),
        stdout: Box::new(stdout),
        stderr: OutputReader::start(stderr),
    })
}

/// Returns what `ssh -V` prints.
async fn version(program: &Path) -> io::Result<String> {
    let mut command = Command::new(program);
    command.arg("-V").stdin(Stdio::null()).kill_on_drop(true);
    let output = timeout(VERSION_TIME_LIMIT, command.output()).await??;
    Ok(String::from_utf8_lossy(&output.stderr).into_owned())
}

/// Whether `ssh -V` names a version of Windows' `ssh.exe` that does not know [`STDIO_MODE`].
fn needs_handle_types(version: &str) -> bool {
    let Some(version) = version.strip_prefix("OpenSSH_for_Windows_") else {
        return false;
    };
    let mut numbers = version
        .split(|c: char| !c.is_ascii_digit())
        .map_while(|number| number.parse::<u32>().ok());
    let numbers = [(); 3].map(|()| numbers.next().unwrap_or(0));
    numbers < [9, 8, 2]
}

enum Direction {
    ToChild,
    FromChild,
}

/// Creates a pipe, and returns our end and the child's end.
///
/// Another user could open the pipe before we open the child's end. Opening the child's end then
/// fails, before anything is written.
async fn pipe(direction: Direction) -> io::Result<(NamedPipeServer, Stdio)> {
    let mut id = [0; 16];
    getrandom::fill(&mut id)?;
    let name = format!(r"\\.\pipe\yonder-{:032x}", u128::from_ne_bytes(id));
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
        .custom_flags(FILE_FLAG_OVERLAPPED)
        .open(&name)?;
    // The child's end is already open, so this returns at once. Tokio reads nothing before it.
    ours.connect().await?;
    Ok((ours, childs.into()))
}
