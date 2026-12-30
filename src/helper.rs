//! `yonder exec-helper`, which runs one command for a client in the directory of a sync.
//!
//! The user's login shell reads its startup files, and then replaces itself with an ordinary shell, which reads the
//! command. "The program" below is that shell, or what it started.
//!
//! `ssh` starts it through a login with a shell. It has no sandbox, because the client chooses the program,
//! and can run any program through that shell anyway. The [server](crate::server), which has a sandbox,
//! never starts it and shares no connection with it.
//!
//! Two processes take part. The *guard* is the one that `ssh` starts. It starts the *helper*, which leads a
//! new session (the processes that descend from its leader, unless they start a session of their own), and
//! the helper starts the program in that session. When the client goes away, the helper ends the session.
//! When something kills the helper, the guard does.
//!
//! A helper can wait for its request as long as the client answers its pings, because a client can keep
//! connections ready. Until the request comes, both processes have only the standard streams from `ssh` open, and
//! the socket between them. They have not opened the data root, hold no lock, and keep the user, the directory
//! and the environment that the login gave them. The first request can start any program as that user, without
//! another login, so whoever controls such a connection can do what the login can do.
//!
//! Both hold the [lock](ProgramLock) on the sync before the program starts, so that the server cannot delete
//! the sync until the last of them has ended.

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
        link::{Link, QUEUE_LENGTH, link},
        remote::DataRoot,
    },
};

mod processes;
mod session;

/// What the guard answers when it has the lock.
const LOCKED: [u8; 1] = [1];

/// The only command of the login shell. If it ran the user's command itself, `exit` in `bash` would run the logout file
/// too, whose failure can replace the exit code. Variables have the command and the path of the shell, because a
/// startup file can replace the arguments and `$SHELL`.
///
/// `SHLVL` keeps `bash` from reading `~/.bashrc`, as it does in the first shell after a login through `ssh`.
const REPLACE_LOGIN_SHELL: &str = r#"exec /usr/bin/env -u YONDER_COMMAND -u YONDER_SHELL SHLVL=1 "$YONDER_SHELL" -c "$YONDER_COMMAND""#;

/// Comes before every command, because a startup file can have changed the directory. It can also have exported a
/// function called `pwd`, which `command` passes over. The variable has the path of [`processes::path_of`] until here,
/// because the directory can have another name by now. Then it has the real path.
const IN_DIRECTORY: &str = r#"cd "$YONDER_DIRECTORY" && cd "$(command pwd -P)" && export YONDER_DIRECTORY="$PWD" || exit; "#;

type ToClient = mpsc::Sender<Frame<FromHelper>>;

/// Runs the guard. `arguments` make this program run [`serve`] for the same data root.
///
/// The helper gets a socket to the guard as its standard error. The safe functions of the standard library
/// give a process no other file that it inherits, and the client reads nothing there.
pub fn guard(arguments: &[&str], root: &DataRoot) -> io::Result<()> {
    let (socket, helpers_socket) = UnixStream::pair()?;
    let mut helper = std::process::Command::new(std::env::current_exe()?)
        .args(arguments)
        .stderr(OwnedFd::from(helpers_socket))
        .spawn()?;
    // This fails only when no program starts.
    let _lock = share_lock_of_helper(socket, root);
    let session = Pid::from_child(&helper);
    // `NOWAIT` leaves the helper's process ID taken, and with it the ID of the session, until `wait`.
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOWAIT;
    let ended = retry_on_intr(|| waitid(WaitId::Pid(session), options))?;
    // The helper has otherwise ended the session itself, or left it alone because the program has ended.
    if ended.and_then(|status| status.exit_status()) != Some(0) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(session::end(session));
    }
    helper.wait()?;
    Ok(())
}

/// Waits until the helper names the sync that it has locked, and locks it too. The end of the socket tells
/// the helper that this failed.
fn share_lock_of_helper(mut socket: UnixStream, root: &DataRoot) -> io::Result<ProgramLock> {
    let mut id = [0; Id::LENGTH];
    socket.read_exact(&mut id)?;
    let id = String::from_utf8_lossy(&id).into_owned();
    let id = Id::try_from(id).map_err(io::Error::other)?;
    let lock = server::share_program_lock(root, &id)?;
    socket.write_all(&LOCKED)?;
    Ok(lock)
}

/// Returns when the guard has the lock on the sync as well.
fn wait_for_guard(id: &Id) -> io::Result<()> {
    let mut socket = UnixStream::from(io::stderr().as_fd().try_clone_to_owned()?);
    socket.write_all(id.as_str().as_bytes())?;
    socket.read_exact(&mut [0; LOCKED.len()])
}

/// Returns the standard input, which `ssh` connects to a socket or a pipe.
///
/// `tokio::io::stdin` reads on another thread, so a look at what has arrived could miss the last bytes.
pub fn input() -> io::Result<Box<dyn AsyncRead + Unpin>> {
    let input = io::stdin().as_fd().try_clone_to_owned()?;
    if !File::from(input.try_clone()?)
        .metadata()?
        .file_type()
        .is_socket()
    {
        return Ok(Box::new(pipe::Receiver::from_owned_fd(input)?));
    }
    let socket = UnixStream::from(input);
    socket.set_nonblocking(true)?;
    Ok(Box::new(tokio::net::UnixStream::from_std(socket)?))
}

/// Runs the helper, which has to be a process of its own that leads no process group yet.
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
    let opened = spawn_blocking({
        let (root, start) = (root.clone(), Arc::clone(&start));
        move || open_directory(&root, &start)
    });
    let opened = async {
        let opened = opened.await.expect("opening a directory does not panic");
        // The runtime learns here what has arrived meanwhile, also when the whole server stood still.
        yield_now().await;
        opened
    };
    let opened = select! {
        biased;
        // This also takes what has arrived, so it comes first.
        _ = &mut carry => return Ok(()),
        // Before the program has started, the client only sends a request to end.
        _ = link.incoming.recv() => return Ok(()),
        opened = opened => opened,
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
    // Every message of input that the client may send has a place, so the client breaks the rules when
    // there is none.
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
        // A program that waits for space in a full pipe could not clean up.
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

/// Opens the directory for the program, and returns when the guard has the lock on the sync as well. A server
/// that stands still can take any time for this.
fn open_directory(root: &DataRoot, start: &Start) -> Result<ProgramDirectory, NotStarted> {
    let unusable = |error: io::Error| NotStarted::Directory(Failure(error.to_string()));
    let directory = server::open_for_program(root, &start.directory, &start.client, &start.sync)
        .map_err(unusable)?
        .ok_or(NotStarted::OtherDirectory)?;
    wait_for_guard(&start.sync.id).map_err(unusable)?;
    Ok(directory)
}

/// Starts the user's login shell for the command, in a process group of its own, because some shell scripts end
/// their whole group, which would otherwise have the helper in it.
fn start_program(
    directory: ProgramDirectory,
    start: &Start,
) -> Result<(Child, ProgramDirectory), NotStarted> {
    let path = processes::path_of(&directory.directory);
    // `sshd` always sets it, to the shell of the account.
    let shell = PathBuf::from(std::env::var_os("SHELL").unwrap_or_default());
    let shell_name = shell.file_name().unwrap_or_default();
    // The minus sign tells every shell that it is a login shell, and not every shell has an option for that.
    let mut name = OsString::from("-");
    name.push(shell_name);
    // Some builds of `bash`, such as those of macOS and Alpine, ignore the minus sign together with `-c`.
    let login_option = (shell_name == "bash").then_some("-l");
    let (arguments, text, words) = match &start.command {
        // `fish` does not know `$@`.
        ShellCommand::Text(text) => ("", &text[..], &[][..]),
        // Without `exec`, some shells stay, and hide what the program makes of a signal.
        ShellCommand::Words(words) => {
            (r#" "$YONDER_SHELL" "$@""#, &br#"exec "$@""#[..], &words[..])
        }
    };
    let text = OsString::from_vec([IN_DIRECTORY.as_bytes(), text].concat());
    let mut command = std::process::Command::new(&shell);
    command
        .arg0(&name)
        .args(login_option)
        .arg("-c")
        .arg(format!("{REPLACE_LOGIN_SHELL}{arguments}"))
        .arg(&name)
        .args(words.iter().map(|word| OsStr::from_bytes(word)))
        .current_dir(&path)
        .env("YONDER_DIRECTORY", path)
        .env("YONDER_COMMAND", text)
        .env("YONDER_SHELL", &shell)
        .process_group(0)
        .stdin(if start.has_input {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let program = Command::from(command).spawn();
    let program = program.map_err(|error| NotStarted::Shell(Failure(error.to_string())))?;
    Ok((program, directory))
}

/// Does what the client asks, until it asks for the end, breaks a rule or goes away.
async fn follow_requests(
    mut incoming: mpsc::Receiver<Frame<ToHelper>>,
    mut input: Option<mpsc::Sender<Vec<u8>>>,
) {
    while let Some(Frame { message, .. }) = incoming.recv().await {
        match message {
            ToHelper::ToProgram(ToProgram::Input(chunk)) if chunk.len() <= CHUNK_LENGTH => {
                match input.as_ref().map(|input| input.try_send(chunk)) {
                    // The program does not read any more, and the client may not know that yet.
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

/// Passes on what the program reads and writes, until it has ended and nobody has its output open.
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
    message: fn(Vec<u8>) -> FromProgram,
    outgoing: &ToClient,
) {
    let mut buffer = vec![0; CHUNK_LENGTH];
    while let Ok(length @ 1..) = from.read(&mut buffer).await {
        let message = message(buffer[..length].to_vec());
        // After the connection has ended, this throws the output away.
        let _ = outgoing.send(frame(FromHelper::FromProgram(message))).await;
    }
}

/// Writes the input to the program until the input ends or the program closes it. This never returns, so
/// that the caller can wait for the program at the same time.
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

/// Returns the exit code, or what a shell makes of the signal that ended the program.
fn status_code(status: ExitStatus) -> u8 {
    let code = status
        .code()
        .or_else(|| status.signal().map(|signal| 128 + signal));
    let code = code.and_then(|code| code.try_into().ok());
    code.expect("exit codes and signals are small numbers")
}
