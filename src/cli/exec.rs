//! `yonder exec`, which runs a command on a server, and the command that it runs there.

use std::{
    cell::Cell,
    ffi::OsString,
    future::pending,
    io::{self, ErrorKind, IsTerminal, Read, Write},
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

use super::{HELP_TEMPLATE, SCHEMA, parse, print_error, sync::connect};
use crate::{
    config::ServerName,
    error::CliError,
    ipc::exec::{Answer, ExecRequest, Frames, next, outcome_unknown},
    protocol::exec::{
        CHUNK_LENGTH, FromProgram, INPUT_WINDOW, MAX_COMMAND_LENGTH, ShellCommand, ToProgram, frame,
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

const EXEC_USAGE: &str = "\
yonder exec [OPTIONS] --server <SERVER> <NAME> [COMMAND]
       yonder exec [OPTIONS] --server <SERVER> <NAME> -- <PROGRAM> [ARGUMENT]...";

const EXEC_EXAMPLES: &str = "\
Examples:
  yonder exec my-project --server devbox \"make test 2>&1 | tail -20\"
  yonder exec my-project --server devbox -- make test
  yonder exec my-project --server devbox < steps.sh
  yonder exec my-project --server devbox --stdin \"sort -u\" < names.txt

WARNING: This undoes changes to copied files on the server
  Yonder flushes first, and so puts back every copied file that something else
  changed or deleted there, also an earlier command. Nothing that a command
  changes comes back to this machine.";

const EXEC_HELP: &str = "\
The command:
  It runs in the sync's directory, in your login shell, without a terminal. The
  shell reads its startup files for a login, which set the PATH, and not those
  for a terminal. Of the variables and functions in `~/.profile` and the like,
  only exported ones reach the command.
  Options of Yonder go before it. Several arguments are a program and its
  arguments, as after `--`. The shell starts the program and changes nothing in
  its arguments, so put text that you did not write after `--`.
  $YONDER_DIRECTORY has the path of the sync's directory.

While it runs:
  Changes of a watched sync are still copied.
  `yonder exec` returns when the command has ended and nobody has its output
  open, so redirect that of background programs.
  Ending `yonder exec` ends everything that the command started, with SIGTERM
  and 5 seconds later SIGKILL. Ctrl+C sends SIGINT, after which a script can go
  on with its next line. A second Ctrl+C ends `yonder exec`.

Exit codes:
  The one of the command, or 128 plus the number of the signal that ended it.
  255 if Yonder failed. After `exec-outcome-unknown` and `sync-deleted`, the
  command may have run, and after any other error it has not.
  130 after a second Ctrl+C, 141 if nobody reads the output, 2 for wrong
  arguments.";

#[derive(Debug, Args)]
#[command(
    override_usage = EXEC_USAGE,
    help_template = HELP_TEMPLATE,
    before_help = EXEC_EXAMPLES,
    after_long_help = EXEC_HELP
)]
pub struct ExecArguments {
    /// The name of the sync
    #[arg(value_name = "NAME", value_parser = parse::<SyncName>)]
    sync: SyncName,
    /// The server on which the command runs
    #[arg(long, value_parser = parse::<ServerName>)]
    server: ServerName,
    /// Pass the standard input on to the command, which
    /// is otherwise empty
    #[arg(long, verbatim_doc_comment)]
    stdin: bool,
    // This replaces the description of the option that every command has.
    /// Print an error of Yonder as JSON, on the last line
    /// of standard error
    #[arg(long, verbatim_doc_comment)]
    json: bool,
    /// One argument, which your login shell on the server
    /// reads. Without it, standard input has the command
    #[arg(verbatim_doc_comment, num_args = 0.., allow_hyphen_values = true)]
    command: Vec<OsString>,
    /// A program and its arguments, which stay as they are
    #[arg(last = true, value_name = "PROGRAM")]
    program: Vec<OsString>,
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
        let into_words = |words: Vec<_>| words.into_iter().map(into_bytes).collect();
        let command: Result<Vec<_>, _> = into_words(arguments.command);
        let program: Result<Vec<_>, _> = into_words(arguments.program);
        Ok(Self {
            sync: arguments.sync,
            server: arguments.server,
            command: shell_command(command?, program?, arguments.stdin)?,
            has_input: arguments.stdin,
        })
    }
}

/// `program` is what comes after `--`. One of the lists is empty, because words before `--` keep it for themselves.
fn shell_command(
    words: Vec<Vec<u8>>,
    program: Vec<Vec<u8>>,
    has_input: bool,
) -> Result<ShellCommand, CliError> {
    let has_loose_words = words.len() > 1;
    let command = match (&words[..], &program[..]) {
        ([], []) => ShellCommand::Text(unix_text(&read_command(has_input)?)),
        ([text], []) => ShellCommand::Text(unix_text(text)),
        _ => ShellCommand::Words([words, program].concat()),
    };
    let (first, length) = match &command {
        ShellCommand::Text(text) => (text, text.len() + 1),
        ShellCommand::Words(words) => (&words[0], words.iter().map(|word| word.len() + 1).sum()),
    };
    let mistake = if first.trim_ascii().is_empty() {
        "the command is empty"
    } else if first.contains(&0) {
        "the command has a zero byte in it, so it is no UTF-8 text"
    } else if first.starts_with(b"-") {
        "no command starts with `-`, and `yonder exec` has no such option. If a program really has that name, \
         write its path, such as `./-l`"
    } else if has_loose_words && first.starts_with(b"'") {
        "the command starts with a single quote, which `cmd` does not know. Put double quotes around the \
         command"
    } else if has_loose_words && first.iter().any(u8::is_ascii_whitespace) {
        "options of Yonder go before the command. If the name of a program really has a space in it, put `--` \
         before the name"
    } else if !has_input && is_bare_shell(&command) {
        "the shell would get no input, from which it reads its commands. Leave out the shell, and give the \
         script to `yonder exec` directly, or add `--stdin`"
    } else if length > MAX_COMMAND_LENGTH {
        "the command is longer than 127 KiB. Put it into a script in the sync's directory, and run that"
    } else {
        return Ok(command);
    };
    Err(CliError::usage(mistake.to_owned()))
}

/// Whether the command is one of the usual ways to start a shell that reads its commands from its input, such as
/// `bash -euo pipefail`. Everything else runs.
fn is_bare_shell(command: &ShellCommand) -> bool {
    let text = match command {
        ShellCommand::Text(text) => String::from_utf8_lossy(text).into_owned(),
        ShellCommand::Words(words) => String::from_utf8_lossy(&words.join(&b' ')).into_owned(),
    };
    let mut words = text.split_whitespace();
    let name = words.next().and_then(|shell| shell.rsplit('/').next());
    let options: Vec<_> = words.collect();
    let is_known = |word: &&str| {
        let letters = word.strip_prefix('-').unwrap_or_default();
        let has_letters = letters.bytes().all(|byte| byte.is_ascii_alphabetic());
        *word == "pipefail" || !letters.is_empty() && has_letters && !letters.contains('c')
    };
    // `bash -o` lists the settings.
    let lists_settings = options
        .last()
        .is_some_and(|word| word.ends_with(['o', 'O']));
    name.is_some_and(|name| ["sh", "bash", "zsh", "dash", "ksh", "fish"].contains(&name))
        && options.iter().all(is_known)
        && !lists_settings
}

/// Reads the command from standard input, but not much more than a command can have.
fn read_command(has_input: bool) -> Result<Vec<u8>, CliError> {
    // `clap` does not tell this apart. A script can write `-- "$@"` without having any arguments.
    if std::env::args_os()
        .next_back()
        .is_some_and(|last| last == "--")
    {
        return Err(CliError::usage("there is no program after `--`".to_owned()));
    }
    if has_input || io::stdin().is_terminal() {
        let message = "there is no command. Put it in quotes at the end, or send it to standard input without \
                       `--stdin`";
        return Err(CliError::usage(message.to_owned()));
    }
    let mut command = Vec::new();
    // Every second byte at most is a carriage return that goes away, after the three of a byte order mark.
    let mut input = io::stdin().take(3 + 2 * MAX_COMMAND_LENGTH as u64);
    let read = input.read_to_end(&mut command);
    read.map_err(|error| CliError::usage(format!("could not read standard input ({error})")))?;
    Ok(command)
}

/// Replaces the line endings of Windows, and drops the byte order mark that some of its editors write first. A shell
/// would take both for parts of a word, and go on after `cd` has failed.
fn unix_text(text: &[u8]) -> Vec<u8> {
    let text = text.strip_prefix(b"\xef\xbb\xbf").unwrap_or(text);
    let lines = text.split(|byte| *byte == b'\n');
    let lines: Vec<_> = lines
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
        .collect();
    lines.join(&b'\n')
}

/// Prints what does not keep the program from running, before it starts.
pub fn print_warning(warning: &CliError, is_json: bool) {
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
                    Err(error) => return format!("could not read standard input ({error})"),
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
        "`yonder exec-helper` runs only on Linux, on x86-64 and ARM64, and on Macs with Apple silicon".to_owned(),
    ))
}
