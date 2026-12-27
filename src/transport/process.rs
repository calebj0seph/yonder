//! Starting `ssh` with pipes for its input and output.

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

/// The kind of pipes that join us to `ssh`.
#[derive(Clone, Copy, Debug)]
pub enum Pipes {
    /// The pipes that every program can use.
    Ordinary,
    /// Pipes whose reads and writes finish in the background. Windows' `ssh.exe` reads ordinary
    /// pipes in blocks of at most 2 KiB, which limits uploads to about 14 MiB/s.
    #[cfg(windows)]
    Overlapped,
}

/// A running `ssh`, which is killed when `child` is dropped.
pub struct SshProcess {
    pub child: Child,
    pub stdin: Writer,
    pub stdout: Reader,
    pub stderr: OutputReader,
}

impl SshProcess {
    pub async fn start(ssh: &SshCommand, pipes: Pipes) -> io::Result<Self> {
        let mut command = Command::new(&ssh.program);
        command.args(&ssh.arguments).kill_on_drop(true);
        match pipes {
            Pipes::Ordinary => Self::start_ordinary(command),
            #[cfg(windows)]
            Pipes::Overlapped => overlapped::start(command, &ssh.program).await,
        }
    }

    fn start_ordinary(mut command: Command) -> io::Result<Self> {
        // With this variable in the user's environment, `ssh.exe` would fail on ordinary pipes.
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
