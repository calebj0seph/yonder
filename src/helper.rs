//! `yonder exec-helper`, which runs one command for a client in a sync's directory.
//!
//! The user's login shell reads its startup files, then replaces itself with an ordinary shell that runs the
//! command. "The program" below is that shell or whatever it starts.
//!
//! `ssh` starts it through a login that has a shell. It runs without a sandbox, because the client chooses
//! the command and can run any program through that shell anyway. The [server], which runs in a sandbox by
//! default, never starts it and shares no connection with it.
//!
//! Two processes take part. The *guard* is the process `ssh` starts. It spawns the *helper*, which leads a
//! new session (the processes descending from its leader unless they start their own session), and the helper
//! starts the program in that session. When the client disconnects, the helper ends the session. If something
//! kills the helper, the guard ends the session instead.
//!
//! A helper can wait for its request as long as the client answers its pings, because clients can keep
//! connections ready. Until the request arrives, both processes hold only the standard streams from `ssh` and
//! the socket between them. They have not opened the data root, hold no lock, and keep the user, working
//! directory and environment from the login. The first request can start any program as that user without
//! logging in again, so whoever controls an idle connection can do whatever that login can do.
//!
//! Both processes take the sync's [lock](ProgramLock) before the program starts, so the server cannot delete
//! the sync until both have exited.

use std::{
    convert::Infallible,
    ffi::{OsStr, OsString},
    fs::File,
    future::pending,
    io::{self, Read, Write},
    os::{
        fd::{AsFd, OwnedFd},
        unix::{
            ffi::{OsStrExt, OsStringExt},
            fs::FileTypeExt,
            net::UnixStream,
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::Arc,
};

use rustix::{
    io::retry_on_intr,
    process::{Pid, Signal, WaitId, WaitIdOptions, getpid, setsid, waitid},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::unix::pipe,
    process::{Child, ChildStdin, Command},
    select,
    sync::mpsc,
    task::{spawn_blocking, yield_now},
};
use tokio_io_timeout::TimeoutReader;
use tokio_util::codec::FramedRead;

use crate::{
    protocol::{
        exec::{
            CHUNK_LENGTH, FromHelper, FromProgram, INPUT_WINDOW, NotStarted, ShellCommand, Start,
            ToHelper, ToProgram, frame,
        },
        frame::{Frame, FrameCodec},
        hello::send_banner,
        message::Failure,
    },
    server::{self, ProgramDirectory, ProgramLock},
    sync::id::Id,
    transport::{
        link::{Link, QUEUE_LENGTH, SILENCE_LIMIT, link},
        remote::DataRoot,
    },
};

mod processes;
mod session;

/// Byte the guard sends back once it has taken the lock.
const LOCKED: [u8; 1] = [1];

/// Command passed to the login shell. If the login shell ran the user's command directly, `exit` in `bash`
/// would also run the logout file, whose failure can replace the exit code. The command and shell path travel
/// in environment variables because a startup file can overwrite positional arguments and `$SHELL`.
///
/// Setting `SHLVL=1` stops `bash` from reading `~/.bashrc`, which it otherwise does in the first shell after
/// an `ssh` login.
const REPLACE_LOGIN_SHELL: &str = r#"exec /usr/bin/env -u YONDER_COMMAND -u YONDER_SHELL SHLVL=1 "$YONDER_SHELL" -c "$YONDER_COMMAND""#;

/// Prepended to every command because a startup file can change the working directory. A startup file can
/// also export a function named `pwd`, which `command` bypasses. Until this runs, `YONDER_DIRECTORY` holds
/// the path from [`processes::path_of`] in case the directory has another name by then, and afterwards it
/// holds the real path.
const IN_DIRECTORY: &str = r#"cd "$YONDER_DIRECTORY" && cd "$(command pwd -P)" && export YONDER_DIRECTORY="$PWD" || exit; "#;

type ToClient = mpsc::Sender<Frame<FromHelper>>;

/// Runs the guard. `arguments` start this binary in [`serve`] for the same data root.
///
/// The helper receives its socket to the guard as standard error, because safe standard library functions
/// cannot pass another inherited file descriptor to a child process, and the client reads nothing there.
pub fn guard(arguments: &[&str], root: &DataRoot) -> io::Result<()> {
    let (socket, helpers_socket) = UnixStream::pair()?;
    let mut helper = std::process::Command::new(std::env::current_exe()?)
        .args(arguments)
        .stderr(OwnedFd::from(helpers_socket))
        .spawn()?;

    // This fails only when no program starts.
    let _lock = share_lock_of_helper(socket, root);

    let session = Pid::from_child(&helper);
    // `NOWAIT` keeps the helper's process ID, and therefore the session ID, reserved until `wait`.
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOWAIT;
    let ended = retry_on_intr(|| waitid(WaitId::Pid(session), options))?;

    // If the helper exited with status 0, it either ended the session itself or left it alone because the
    // program finished.
    if ended.and_then(|status| status.exit_status()) != Some(0) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(session::end(session));
    }

    helper.wait()?;
    Ok(())
}

/// Waits for the helper to send the ID of the sync it locked, then locks that sync too. Closing the socket
/// without replying tells the helper that locking failed.
fn share_lock_of_helper(mut socket: UnixStream, root: &DataRoot) -> io::Result<ProgramLock> {
    let mut id = [0; Id::LENGTH];
    socket.read_exact(&mut id)?;
    let id = String::from_utf8_lossy(&id).into_owned();
    let id = Id::try_from(id).map_err(io::Error::other)?;

    let lock = server::share_program_lock(root, &id)?;
    socket.write_all(&LOCKED)?;
    Ok(lock)
}

/// Sends the sync ID to the guard and waits until the guard also holds the lock.
fn wait_for_guard(id: &Id) -> io::Result<()> {
    let mut socket = UnixStream::from(io::stderr().as_fd().try_clone_to_owned()?);
    socket.write_all(id.as_str().as_bytes())?;
    socket.read_exact(&mut [0; LOCKED.len()])
}

/// Returns standard input, which `ssh` connects to either a socket or a pipe.
///
/// `tokio::io::stdin` reads on another thread, so checking what has arrived could miss the last bytes.
pub fn input() -> io::Result<Box<dyn AsyncRead + Unpin>> {
    let input = io::stdin().as_fd().try_clone_to_owned()?;
    let is_socket = File::from(input.try_clone()?)
        .metadata()?
        .file_type()
        .is_socket();
    if !is_socket {
        return Ok(Box::new(pipe::Receiver::from_owned_fd(input)?));
    }

    let socket = UnixStream::from(input);
    socket.set_nonblocking(true)?;
    Ok(Box::new(tokio::net::UnixStream::from_std(socket)?))
}

/// Runs the helper. Must run in its own process that is not already a process group leader.
pub async fn serve(
    reader: impl AsyncRead,
    mut writer: impl AsyncWrite + Unpin,
    root: &DataRoot,
) -> io::Result<()> {
    setsid()?;

    // The connection has ended if this fails.
    if send_banner(&mut writer).await.is_err() {
        return Ok(());
    }

    let reader = Box::pin(TimeoutReader::new(reader));
    let (mut link, carry) = link(
        FramedRead::new(reader, FrameCodec::new()),
        writer,
        Some(SILENCE_LIMIT),
        QUEUE_LENGTH,
    );
    let mut carry = Box::pin(carry);

    let request = select! {
        request = link.incoming.recv() => request,
        _ = &mut carry => None,
    };
    let Some(Frame {
        message: ToHelper::Start(start),
        ..
    }) = request
    else {
        return Ok(());
    };

    let start = Arc::new(start);
    let opening_task = spawn_blocking({
        let (root, start) = (root.clone(), Arc::clone(&start));
        move || open_directory(&root, &start)
    });
    let opening = async {
        let opened = opening_task
            .await
            .expect("opening a directory does not panic");
        // Let the runtime notice anything that arrived in the meantime, even if the server was stalled.
        yield_now().await;
        opened
    };

    let opened = select! {
        biased;
        // `carry` also reads whatever has arrived, so check it first.
        _ = &mut carry => return Ok(()),
        // Before the program has started, the client only sends a request to end.
        _ = link.incoming.recv() => return Ok(()),
        opened = opening => opened,
    };

    let started = opened.and_then(|directory| start_program(directory, &start));
    let (program, _directory) = match started {
        Ok(started) => started,
        Err(reason) => {
            // The queue has room for the only message.
            let _ = link
                .outgoing
                .try_send(frame(FromHelper::NotStarted(reason)));
            drop(link);
            let _ = carry.await;
            return Ok(());
        }
    };

    let Link {
        outgoing, incoming, ..
    } = link;

    // The channel can hold every input chunk the client is allowed to have in flight, so sending another
    // chunk when the channel is full breaks the protocol.
    let (input, chunks) = mpsc::channel(INPUT_WINDOW);
    let input = start.has_input.then_some(input);
    let mut requests = Box::pin(follow_requests(incoming, input));
    let mut run = Box::pin(run(program, chunks, outgoing));

    let mut has_ended = false;
    loop {
        select! {
            () = &mut run, if !has_ended => has_ended = true,
            () = &mut requests => break,
            _ = &mut carry => {
                if has_ended {
                    return Ok(());
                }
                break;
            }
        }
    }

    // Nobody receives the output from here on.
    drop(carry);

    let discard_output = async {
        // Keep draining output so a program blocked on a full pipe can still clean up.
        if !has_ended {
            run.await;
        }
        pending().await
    };
    select! {
        () = session::end(getpid()) => {}
        () = discard_output => {}
    }

    Ok(())
}

/// Opens the sync directory for the program and waits until the guard also holds the sync lock. On a stalled
/// server this can take arbitrarily long.
fn open_directory(root: &DataRoot, start: &Start) -> Result<ProgramDirectory, NotStarted> {
    let unusable = |error: io::Error| NotStarted::Directory(Failure(error.to_string()));
    let directory = server::open_for_program(root, &start.directory, &start.client, &start.sync)
        .map_err(unusable)?
        .ok_or(NotStarted::OtherDirectory)?;
    wait_for_guard(&start.sync.id).map_err(unusable)?;
    Ok(directory)
}

/// Starts the user's login shell for the command in its own process group. Some shell scripts kill their
/// whole process group, which would otherwise include the helper.
fn start_program(
    directory: ProgramDirectory,
    start: &Start,
) -> Result<(Child, ProgramDirectory), NotStarted> {
    let path = processes::path_of(&directory.directory);

    // `sshd` always sets `SHELL` to the account's shell.
    let shell = PathBuf::from(std::env::var_os("SHELL").unwrap_or_default());
    let shell_name = shell.file_name().unwrap_or_default();

    // A leading `-` tells every shell to run as a login shell, whereas not every shell has a flag for this.
    let mut login_shell_name = OsString::from("-");
    login_shell_name.push(shell_name);

    // Some builds of `bash`, such as on macOS and Alpine, ignore a leading `-` when `-c` is given.
    let login_option = (shell_name == "bash").then_some("-l");

    let (arguments, text, words) = match &start.command {
        // `fish` does not support `$@`.
        ShellCommand::Text(text) => ("", &text[..], &[][..]),
        // Without `exec`, some shells stay around and hide how the program handled a signal.
        ShellCommand::Words(words) => {
            (r#" "$YONDER_SHELL" "$@""#, &br#"exec "$@""#[..], &words[..])
        }
    };

    let script = OsString::from_vec([IN_DIRECTORY.as_bytes(), text].concat());
    let mut command = std::process::Command::new(&shell);
    command
        .arg0(&login_shell_name)
        .args(login_option)
        .arg("-c")
        .arg(format!("{REPLACE_LOGIN_SHELL}{arguments}"))
        .arg(&login_shell_name)
        .args(words.iter().map(|word| OsStr::from_bytes(word)))
        .current_dir(&path)
        .env("YONDER_DIRECTORY", path)
        .env("YONDER_COMMAND", script)
        .env("YONDER_SHELL", &shell)
        .process_group(0)
        .stdin(if start.has_input {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let program = Command::from(command)
        .spawn()
        .map_err(|error| NotStarted::Shell(Failure(error.to_string())))?;
    Ok((program, directory))
}

/// Handles client requests until the client asks to stop, breaks the protocol, or disconnects.
async fn follow_requests(
    mut incoming: mpsc::Receiver<Frame<ToHelper>>,
    mut input: Option<mpsc::Sender<Vec<u8>>>,
) {
    while let Some(Frame { message, .. }) = incoming.recv().await {
        match message {
            ToHelper::ToProgram(ToProgram::Input(chunk)) if chunk.len() <= CHUNK_LENGTH => {
                match input.as_ref().map(|input| input.try_send(chunk)) {
                    // The program stopped reading stdin, and the client may not know yet.
                    Some(Ok(()) | Err(mpsc::error::TrySendError::Closed(_))) => {}
                    Some(Err(mpsc::error::TrySendError::Full(_))) | None => return,
                }
            }
            ToHelper::ToProgram(ToProgram::EndInput) => input = None,
            ToHelper::ToProgram(ToProgram::Interrupt) => {
                session::signal(getpid(), Signal::INT);
            }
            ToHelper::ToProgram(ToProgram::Input(_)) | ToHelper::Start(_) | ToHelper::End => return,
        }
    }
}

/// Forwards the program's standard streams until the program exits and all output pipes are closed.
async fn run(mut program: Child, chunks: mpsc::Receiver<Vec<u8>>, outgoing: ToClient) {
    let missing = "the program was started with a pipe";
    let output = program.stdout.take().expect(missing);
    let errors = program.stderr.take().expect(missing);
    let input = program.stdin.take();

    // These fail only when the connection has ended.
    let _ = outgoing
        .send(frame(FromHelper::FromProgram(FromProgram::Started)))
        .await;

    let ended = async {
        let (status, (), ()) = tokio::join!(
            program.wait(),
            copy(output, FromProgram::Output, &outgoing),
            copy(errors, FromProgram::Errors, &outgoing),
        );
        status.expect("the program is our child")
    };

    let status = select! {
        status = ended => status_code(status),
        never = pass_input(input, chunks, &outgoing) => match never {},
    };
    let _ = outgoing
        .send(frame(FromHelper::FromProgram(FromProgram::Ended {
            status,
        })))
        .await;
}

async fn copy(
    mut from: impl AsyncRead + Unpin,
    to_message: fn(Vec<u8>) -> FromProgram,
    outgoing: &ToClient,
) {
    let mut buffer = vec![0; CHUNK_LENGTH];
    while let Ok(length @ 1..) = from.read(&mut buffer).await {
        let message = to_message(buffer[..length].to_vec());
        // Once the connection closes, sending fails and this discards the remaining output.
        let _ = outgoing.send(frame(FromHelper::FromProgram(message))).await;
    }
}

/// Writes client input to the program until input ends or the program closes stdin. Never returns, so the
/// caller can `select!` on it alongside waiting for the program.
async fn pass_input(
    input: Option<ChildStdin>,
    mut chunks: mpsc::Receiver<Vec<u8>>,
    outgoing: &ToClient,
) -> Infallible {
    if let Some(mut input) = input {
        while let Some(chunk) = chunks.recv().await {
            if input.write_all(&chunk).await.is_err() {
                break;
            }

            let _ = outgoing
                .send(frame(FromHelper::FromProgram(FromProgram::InputTaken)))
                .await;
        }
    }

    drop(chunks);
    pending().await
}

/// Returns the program's exit code, or `128 + signal` if a signal ended it, matching shell convention.
fn status_code(status: ExitStatus) -> u8 {
    status
        .code()
        .or_else(|| status.signal().map(|signal| 128 + signal))
        .and_then(|code| code.try_into().ok())
        .expect("exit codes and signals are small numbers")
}
