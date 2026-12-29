//! `yonder exec`, which runs a program on a server, and the command that it runs there.

use std::{
    cell::Cell,
    ffi::OsString,
    future::pending,
    io::{self, ErrorKind, IsTerminal, Write},
    process::ExitCode,
};

use clap::Args;
use futures_util::SinkExt;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, Stdin},
    select,
    signal::ctrl_c,
    sync::{Notify, Semaphore},
};

use super::{SCHEMA, parse, print_error, sync::connect};
use crate::{
    config::ServerName,
    error::CliError,
    ipc::exec::{Answer, ExecRequest, Frames, next, outcome_unknown},
    protocol::exec::{
        CHUNK_LENGTH, FromProgram, INPUT_WINDOW, MAX_ARGUMENTS_LENGTH, ToProgram, frame,
    },
    sync::name::SyncName,
    transport::remote::DataRoot,
};

#[cfg(test)]
mod tests;

/// The exit code for every failure of Yonder itself. `ssh` uses the same one.
const FAILED: u8 = 255;

/// What a shell reports for a command that Ctrl+C ended, and for one whose reader has gone.
const INTERRUPTED: u8 = 128 + 2;
const NO_READER: u8 = 128 + 13;

const EXEC_HELP: &str = "\
The program:
  It starts in the sync's directory on the server, with the environment that `ssh <host> <command>` has.
  It gets the arguments exactly as they are, because no shell reads them. For pipes, variables or
  patterns, start a shell yourself: `-- sh -c 'make test | tail'`.
  Its input is empty without --stdin, and it has no terminal.
  It does not see files that Yonder cannot sync, such as symlinks from Windows. `yonder flush` names them.

  Tools such as `cargo` and `nvm` add themselves to the PATH in a startup file that this environment can
  lack. `-- bash -lc '...'` reads the files of a login shell. If that is not enough, `-- bash -ic '...'`
  also reads all of `~/.bashrc`, and prints two warnings about the missing terminal.

Changes while the program runs:
  Yonder goes on to copy every change of a sync that is watched, so files can change under the program. If
  that disturbs it, use `yonder sync start my-project --no-watch`. This command still copies everything
  before the program starts. Yonder never touches files that only the program makes. If it changes a file
  that is synced, such as a test snapshot, a later flush puts the one from this machine back.

Starting sooner:
  Each command logs in to the server first. To keep connections ready for the next commands, add a line to
  the server in the configuration file, which `yonder --help` names:
    [servers.devbox]
    exec_ready = 2
  The first command still logs in. As soon as a command has its connection, Yonder logs in until this number
  of connections is ready again, at most 8. It closes each one 10 minutes after its login if no command has
  used it. Yonder can then log in six times at once, which a server with a `MaxStartups` below 10 can refuse.
  A ready connection has already logged in, so every program that can use Yonder can run commands on the
  server without another login. Leave this out if a key asks for a touch at each login, because programs
  would start without one.
  A program gets the account and the environment of its login. After a change of the SSH configuration, such
  as another user for a host, or of a startup file on the server, a program can still run with the former ones
  for up to 10 minutes. A successful `yonder server check` closes the ready connections at once.

Executable files:
  If git's index cannot be read on this machine, Yonder does not know which files are executable, and each
  file on the server has the executable bit that Yonder copied last. The program starts all the same, after
  a warning on standard error. With --json, that is a line like the one of an error, with \"warning\" in
  place of \"error\".

When the command returns:
  It returns when the program has ended and nobody has its output or errors open any more, as `ssh` does.
  What the program left running then goes on. To start something in the background, redirect its output:
  `-- sh -c 'nohup ./server >log 2>&1 &'`. Without that, the command waits for the server's end.

How to end the program early:
  End this command, in any way. The server then sends SIGTERM to the program and everything that it
  started, also in the background, and SIGKILL 5 seconds later. The same happens when the daemon stops,
  when Yonder deletes the sync, and at most 20 seconds after the connection is lost. Only a
  program that moved to a session of its own, for example with `setsid`, goes on.
  Ctrl+C sends SIGINT to the program, and the command waits for it. A second Ctrl+C ends the command.
  Another program should end this command instead of sending Ctrl+C, which Windows can turn off.
  `yonder sync stop` does not end a program that runs, but keeps one from starting.

Exit codes:
  The one of the program, or 128 plus the number of the signal that ended it.
  255 if Yonder failed. Standard error then ends with the error. With --json, the error is the last line
  there, as {\"schema\": 1, \"error\": {\"code\": ..., \"message\": ..., \"hint\": ...}}. Standard output
  has only what the program printed, and Yonder adds nothing to it when the program ran to its end.
  130 after a second Ctrl+C, or after the first if the server has not said yet that the program started.
  141 if whatever reads the output of this command has gone, for example `head` in `... | head`. This
  command notices that only when the program prints again. The server then ends the program, as described
  above.
  2 if the options of this command are wrong, or if the arguments of the program are too long. Nothing has
  run then.

Examples:
  yonder exec my-project --server devbox -- make test
  yonder exec my-project --server devbox -- sh -c 'cd web && npm test'
  yonder exec my-project --server devbox --stdin -- psql my-database < query.sql

Error codes after which the program may have run. Look at what it changed before you run it again:
  exec-outcome-unknown   Something ended before the exit code of the program arrived, such as the
                         connection or the daemon
  sync-deleted           Yonder deletes the sync, because of `yonder sync delete` or because its directory
                         was deleted

Error codes after which nothing has run, as after any other code:
  program-not-started    The server could not start the program, for example because it is not in the PATH
                         or its file is not executable or has Windows line endings
  exec-unavailable       This login only syncs files, because the server fixes its command or hides
                         its boot ID
  sync-stopped           The sync is stopped, or was stopped before the program started
  server-changed         The program would have run in another directory than the one that the flush reached
  ignore-file-gone       `.yonderignore` is gone, and the flush would copy what it left out
  daemon-stopped         The daemon stopped before it asked the server to start the program
  `yonder flush --help` and `yonder server check --help` list the codes of a flush that failed.";

#[derive(Debug, Args)]
#[command(after_help = EXEC_HELP)]
pub struct ExecArguments {
    /// The name of the sync, as `yonder sync list` shows it
    #[arg(value_name = "NAME", value_parser = parse::<SyncName>)]
    sync: SyncName,
    /// The server on which the program runs
    #[arg(long, value_parser = parse::<ServerName>)]
    server: ServerName,
    /// Pass the standard input of this command on to the program
    #[arg(long)]
    stdin: bool,
    // This replaces the description of the option that every command has.
    /// Print an error of Yonder as JSON, on the last line of standard error
    #[arg(long)]
    json: bool,
    /// The program and its arguments, after `--`
    #[arg(last = true, required = true, value_name = "PROGRAM")]
    command: Vec<OsString>,
}

/// Start one program for a client on standard input and output
///
/// `yonder exec` runs this command on a server through SSH, so there is no need to run it by hand. The
/// login needs a shell. A login with a forced command cannot use it.
#[derive(Debug, Args)]
pub struct HelperArguments {
    /// The directory that holds every sync, as an absolute path or one that starts with `~/`
    #[arg(long, value_parser = parse::<DataRoot>)]
    root: DataRoot,
    /// Changes nothing. A script that adds this for `yonder serve` adds it to every command
    #[arg(long, hide = true)]
    no_sandbox: bool,
    /// Lead a new session, in which the program runs
    #[arg(long, hide = true)]
    new_session: bool,
}

/// Runs the program, and returns its exit code. Standard output belongs to the program, so every error
/// goes to standard error.
pub async fn exec(arguments: ExecArguments, is_json: bool) -> ExitCode {
    let is_json = is_json || arguments.json;
    let print = |error: &CliError| {
        if is_json {
            print_json_line(error);
        } else {
            print_error(error);
        }
    };
    let request = match ExecRequest::try_from(arguments) {
        Ok(request) => request,
        Err(error) => {
            print(&error);
            return error.exit_code.into();
        }
    };
    let is_in_line = Cell::new(false);
    let status = run(request, is_json, &is_in_line).await;
    let status = status.unwrap_or_else(|error| {
        if is_in_line.get() {
            let _ = writeln!(io::stderr());
        }
        print(&error);
        FAILED
    });
    status.into()
}

impl TryFrom<ExecArguments> for ExecRequest {
    type Error = CliError;

    fn try_from(arguments: ExecArguments) -> Result<Self, CliError> {
        let command = arguments.command.into_iter().map(into_bytes);
        let command = command.collect::<Result<Vec<_>, _>>()?;
        if command.iter().map(Vec::len).sum::<usize>() > MAX_ARGUMENTS_LENGTH {
            return Err(CliError::usage(format!(
                "the program and its arguments are longer than {} KiB. Put them in a file in the sync, or \
                 send them with `--stdin`",
                MAX_ARGUMENTS_LENGTH / 1024
            )));
        }
        Ok(Self {
            sync: arguments.sync,
            server: arguments.server,
            command,
            has_input: arguments.stdin,
        })
    }
}

/// Prints what does not keep the program from running, before it starts.
fn print_warning(warning: &CliError, is_json: bool) {
    if is_json {
        let document = json!({ "schema": SCHEMA, "warning": warning.json() });
        let _ = writeln!(io::stderr(), "{document}");
        return;
    }
    let _ = writeln!(io::stderr(), "warning: {}", warning.message);
    if let Some(hint) = &warning.hint {
        let _ = writeln!(io::stderr(), "hint: {hint}");
    }
}

/// Prints an error as JSON on one line of standard error.
pub fn print_json_line(error: &CliError) {
    let document = json!({ "schema": SCHEMA, "error": error.json() });
    // When standard error is closed, only the exit code can report anything.
    let _ = writeln!(io::stderr(), "{document}");
}

/// Runs the program, and sets `is_in_line` to whether its errors have ended without a line break so far.
async fn run(request: ExecRequest, is_json: bool, is_in_line: &Cell<bool>) -> Result<u8, CliError> {
    let has_input = request.has_input;
    let Frames {
        mut incoming,
        mut outgoing,
    } = connect().await?.exec(request).await?;

    let is_starting = Cell::new(false);
    let has_started = Cell::new(false);
    let interrupt = Notify::new();
    // The number of messages of input that we may send now.
    let window = Semaphore::new(0);
    let output = async {
        let mut output = Output::new(tokio::io::stdout(), io::stdout().is_terminal());
        let mut errors = Output::new(tokio::io::stderr(), io::stderr().is_terminal());
        let print = async {
            while let Some(answer) = next::<_, Answer>(&mut incoming).await {
                let message = match answer {
                    Answer::Warning(warning) => {
                        print_warning(&warning, is_json);
                        continue;
                    }
                    Answer::Starting => {
                        is_starting.set(true);
                        continue;
                    }
                    Answer::FromProgram(message) => message,
                    Answer::Failed(error) => return Err(error),
                };
                let written = match message {
                    FromProgram::Started => {
                        has_started.set(true);
                        window.add_permits(INPUT_WINDOW);
                        Ok(())
                    }
                    FromProgram::Output(bytes) => output.write(&bytes).await,
                    FromProgram::Errors(bytes) => {
                        is_in_line.set(bytes.last().is_some_and(|last| *last != b'\n'));
                        errors.write(&bytes).await
                    }
                    FromProgram::InputTaken => {
                        window.add_permits(1);
                        Ok(())
                    }
                    FromProgram::Ended { status } => return Ok(status),
                };
                match written {
                    // The next program in a pipeline can stop reading early, as `head` does.
                    Err(error) if error.kind() == ErrorKind::BrokenPipe => return Ok(NO_READER),
                    Err(error) => {
                        let cause = format!("could not write what the program printed ({error})");
                        return Err(outcome_unknown(&cause));
                    }
                    Ok(()) => {}
                }
            }
            if is_starting.get() {
                return Err(outcome_unknown("the daemon stopped"));
            }
            Err(CliError::new(
                "daemon-stopped",
                7,
                "the daemon stopped before it asked the server to start the program".to_owned(),
                "Nothing has run. Run the command again.".to_owned(),
            ))
        };
        let ended = print.await;
        output.finish().await;
        errors.finish().await;
        ended
    };
    let input = async {
        let mut stdin = has_input.then(tokio::io::stdin);
        loop {
            let message = select! {
                           () = interrupt.notified() => ToProgram::Interrupt,
                           chunk = read_chunk(&mut stdin, &window) => match chunk {
                               Ok(chunk) if chunk.is_empty() => {
                                   stdin = None;
                                   ToProgram::EndInput
                               }
                               Ok(chunk) => ToProgram::Input(chunk),
                               Err(error) => {
            return format!("could not read standard input ({error})"); }
                           },
                       };
            // This fails only when the daemon has gone, which `output` notices.
            let _ = outgoing.send(frame(message)).await;
        }
    };
    let interrupted = async {
        // Without a handler, the system ends this process.
        let _ = ctrl_c().await;
        if has_started.get() {
            interrupt.notify_one();
            let _ = ctrl_c().await;
        }
    };
    select! {
        ended = output => ended,
        cause = input => Err(outcome_unknown(&cause)),
        () = interrupted => Ok(INTERRUPTED),
    }
}

/// Returns the next part of the input, or nothing at its end. This waits for ever without an input.
async fn read_chunk(stdin: &mut Option<Stdin>, window: &Semaphore) -> io::Result<Vec<u8>> {
    let Some(stdin) = stdin else {
        return pending().await;
    };
    let permit = window.acquire().await.expect("nothing closes it");
    let mut chunk = vec![0; CHUNK_LENGTH];
    let length = stdin.read(&mut chunk).await?;
    chunk.truncate(length);
    permit.forget();
    Ok(chunk)
}

/// Where the output of the program goes.
struct Output<W> {
    writer: W,
    /// The start of a character whose end has not arrived yet. Missing unless this is a console of
    /// Windows, which takes only Unicode.
    unfinished: Option<Vec<u8>>,
}

impl<W: AsyncWrite + Unpin> Output<W> {
    fn new(writer: W, is_terminal: bool) -> Self {
        Self {
            writer,
            unfinished: (cfg!(windows) && is_terminal).then(Vec::new),
        }
    }

    /// Shows that the last character is not complete, if the rest of it never came.
    async fn finish(&mut self) {
        if let Some(unfinished) = &self.unfinished
            && !unfinished.is_empty()
        {
            // Nobody misses it on a console that is gone.
            let _ = self.writer.write_all("\u{fffd}".as_bytes()).await;
            let _ = self.writer.flush().await;
        }
    }

    /// Writes the bytes as they are, except that a console of Windows gets `U+FFFD` for what is no Unicode.
    async fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        if let Some(unfinished) = &mut self.unfinished {
            unfinished.extend_from_slice(bytes);
            let rest = unfinished.split_off(end_of_characters(unfinished));
            let text = String::from_utf8_lossy(unfinished).into_owned();
            *unfinished = rest;
            self.writer.write_all(text.as_bytes()).await?;
        } else {
            self.writer.write_all(bytes).await?;
        }
        self.writer.flush().await
    }
}

/// Returns the length without a character at the end that more bytes could finish.
fn end_of_characters(bytes: &[u8]) -> usize {
    let starts = bytes.len().saturating_sub(3)..bytes.len();
    let mut starts = starts.filter(|start| {
        let error = str::from_utf8(&bytes[*start..]).err();
        error.is_some_and(|error| error.valid_up_to() == 0 && error.error_len().is_none())
    });
    starts.next().unwrap_or(bytes.len())
}

#[cfg(unix)]
fn into_bytes(argument: OsString) -> Result<Vec<u8>, CliError> {
    use std::os::unix::ffi::OsStringExt;

    Ok(argument.into_vec())
}

#[cfg(windows)]
fn into_bytes(argument: OsString) -> Result<Vec<u8>, CliError> {
    let text = argument.into_string();
    text.map(String::into_bytes).map_err(|argument| {
        let argument = argument.display();
        CliError::usage(format!("`{argument}` is not valid Unicode"))
    })
}

/// Runs the guard, or the helper that the guard starts.
#[cfg(has_server)]
pub fn exec_helper(arguments: &HelperArguments) -> Result<(), CliError> {
    use super::block_on;
    use crate::helper::{guard, input, serve};

    let root = &arguments.root;
    let ended = if arguments.new_session {
        block_on(async { serve(input()?, tokio::io::stdout(), root).await })
    } else {
        guard(
            &["exec-helper", "--new-session", "--root", root.as_str()],
            root,
        )
    };
    ended.map_err(|error| CliError::unexpected("helper-failed", error.to_string()))
}

#[cfg(not(has_server))]
pub fn exec_helper(_: &HelperArguments) -> Result<(), CliError> {
    Err(CliError::unexpected(
        "helper-unsupported",
        "`yonder exec-helper` runs only on Linux for now, on x86-64 and ARM64".to_owned(),
    ))
}
