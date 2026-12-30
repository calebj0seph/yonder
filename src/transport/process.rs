//! Spawning `ssh` with piped standard streams.

use std::{io, process::Stdio};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    process::{Child, Command},
};

use super::{output::OutputReader, remote::SshCommand};

#[cfg(windows)]
mod overlapped;

pub type Reader = Box<dyn AsyncRead + Send + Unpin>;
pub type Writer = Box<dyn AsyncWrite + Send + Unpin>;

/// Pipe implementation used for `ssh` standard I/O.
#[derive(Clone, Copy, Debug)]
pub enum Pipes {
    /// Standard OS pipes supported by every `ssh` build.
    Ordinary,

    /// Overlapped named pipes whose reads and writes complete asynchronously. Windows' `ssh.exe` reads
    /// ordinary pipes in blocks of at most 2 KiB, capping uploads at about 14 MiB/s.
    #[cfg(windows)]
    Overlapped,
}

/// Running `ssh` process, killed when `child` is dropped.
pub struct SshProcess {
    pub child: Child,
    pub stdin: Writer,
    pub stdout: Reader,
    pub stderr: OutputReader,
}

impl SshProcess {
    /// Starts `ssh` configured so nothing can prompt the user interactively.
    ///
    /// `BatchMode` does not reach the jump `ssh` started by `ProxyJump`, whereas `SSH_ASKPASS` and
    /// `SSH_ASKPASS_REQUIRE` do. Setting `SSH_ASKPASS` to `/dev/null` with `SSH_ASKPASS_REQUIRE=force`
    /// directs prompts to a non-executable path, which counts as a refusal instead of opening a terminal or
    /// GUI prompt.
    pub async fn start(ssh: &SshCommand, pipes: Pipes) -> io::Result<Self> {
        let mut command = Command::new(&ssh.program);
        command
            .args(&ssh.arguments)
            .env("SSH_ASKPASS", "/dev/null")
            .env("SSH_ASKPASS_REQUIRE", "force")
            .kill_on_drop(true);

        match pipes {
            Pipes::Ordinary => Self::start_ordinary(command),
            #[cfg(windows)]
            Pipes::Overlapped => overlapped::start(command, &ssh.program).await,
        }
    }

    fn start_ordinary(mut command: Command) -> io::Result<Self> {
        // Remove `STDIO_MODE` inherited from the user's environment, or `ssh.exe` fails on ordinary pipes.
        #[cfg(windows)]
        command.env_remove(overlapped::STDIO_MODE);

        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;

        let missing = "the child was started with a pipe";
        Ok(Self {
            stdin: Box::new(child.stdin.take().expect(missing)),
            stdout: Box::new(child.stdout.take().expect(missing)),
            stderr: OutputReader::start(child.stderr.take().expect(missing)),
            child,
        })
    }
}
