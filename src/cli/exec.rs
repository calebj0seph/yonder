//! `yonder exec` and the `yonder exec-helper` command it runs on the server.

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

/// Exit code when Yonder itself fails, matching `ssh`.
const FAILED: u8 = 255;

/// Shell-convention exit code when Ctrl+C (SIGINT) ends the command.
const INTERRUPTED: u8 = 128 + 2;
/// Shell-convention exit code when the output pipe's reader closes (SIGPIPE).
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

What this changes on the server:
  Before running your command, Yonder flushes your local files to the server
  and restores any copied file that was changed or deleted there, including by
  an earlier command. File changes made on the server are never copied back to
  this machine.";

const EXEC_HELP: &str = "\
The command:
  The command runs in the sync's directory on the server, in your login shell
  without a terminal. The shell reads its login startup files (such as
  `~/.profile`), which set PATH, rather than interactive terminal startup
  files. Only exported variables and functions from those files reach the
  command.
  Put Yonder's options before the command. When you pass multiple words, or
  anything after `--`, the shell runs the first word as the program and passes
  the remaining words unchanged as its arguments. Put untrusted text after
  `--` so the shell cannot interpret it.
  $YONDER_DIRECTORY is set to the path of the sync's directory on the server.

While it runs:
  If the sync is watched, local file changes continue to be copied while the
  command runs.
  `yonder exec` waits until the command exits and no process holds its output
  streams open, so redirect the output of any background processes.
  Stopping `yonder exec` terminates everything the command started, sending
  SIGTERM followed by SIGKILL 5 seconds later. Ctrl+C sends SIGINT to the
  remote command, after which a script can continue to its next line. A second
  Ctrl+C stops `yonder exec`.

Exit codes:
  Returns the command's exit code, or 128 plus the signal number if a signal
  terminated it.
  Returns 255 if Yonder failed. With `exec-outcome-unknown` or `sync-deleted`,
  the command may have run. With any other Yonder error, it did not run. To tell
  this from a command that returned 255 itself, use --json, with which an error
  of Yonder is the last line of standard error.
  Returns 130 on a second Ctrl+C, 141 on a broken output pipe, and 2 for
  invalid arguments.";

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

    /// Forward standard input to the command (otherwise
    /// the command receives empty input)
    #[arg(long, verbatim_doc_comment)]
    stdin: bool,

    // Overrides the global `--json` help text with `yonder exec`'s stderr behaviour.
    /// Print Yonder errors as JSON on the last line of
    /// standard error
    #[arg(long, verbatim_doc_comment)]
    json: bool,

    /// Single command string for the server's login shell.
    /// If omitted, Yonder reads it from standard input
    #[arg(verbatim_doc_comment, num_args = 0.., allow_hyphen_values = true)]
    command: Vec<OsString>,

    /// Program and arguments, not parsed by the shell
    #[arg(last = true, value_name = "PROGRAM")]
    program: Vec<OsString>,
}

/// Start a command for a client over standard input and output
///
/// `yonder exec` runs this command on the server over SSH, so you do not need to
/// run it by hand. The SSH login needs a shell, because a login with a forced
/// command cannot run this helper.
#[derive(Debug, Args)]
pub struct HelperArguments {
    /// Directory holding all syncs on the server, as an absolute path or starting
    /// with `~/`
    #[arg(long, value_parser = parse::<DataRoot>)]
    root: DataRoot,

    /// Ignored (accepted so wrapper scripts adding `--no-sandbox` for `yonder serve`
    /// work with all commands)
    #[arg(long, hide = true)]
    no_sandbox: bool,

    /// Start a new session for the command
    #[arg(long, hide = true)]
    new_session: bool,
}

/// Runs the remote command and returns its exit code. Standard output belongs to the remote command, so
/// all Yonder errors go to standard error.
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
    let result = run(request, is_json, &is_in_line).await;
    let status = result.unwrap_or_else(|error| {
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

/// Builds and validates the remote command from positional `words` and `program` (arguments after `--`).
/// At least one list is empty, because positional words before `--` absorb `--` and everything after it.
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
        "the command contains a zero byte"
    } else if first.starts_with(b"-") {
        "`yonder exec` has no such option, and commands cannot start with `-`. If a program really has that \
         name, pass its path, such as `./-l`"
    } else if has_loose_words && first.starts_with(b"'") {
        "the command starts with a single quote, which `cmd` does not treat as a quote. Put double quotes \
         around the command instead"
    } else if has_loose_words && first.iter().any(u8::is_ascii_whitespace) {
        "Yonder options must come before the command. If the program name really contains a space, put `--` \
         before it"
    } else if !has_input && is_bare_shell(&command) {
        "the shell would receive no standard input to read commands from. Omit the shell and pass the script \
         to `yonder exec` directly, or add `--stdin`"
    } else if length > MAX_COMMAND_LENGTH {
        "the command is longer than 127 KiB. Put it in a script in the sync's directory and run that instead"
    } else {
        return Ok(command);
    };

    Err(CliError::usage(mistake.to_owned()))
}

/// Returns whether `command` looks like a shell invocation that reads commands from standard input, such
/// as `bash -euo pipefail`. Other commands are allowed to run.
fn is_bare_shell(command: &ShellCommand) -> bool {
    let text = match command {
        ShellCommand::Text(text) => String::from_utf8_lossy(text).into_owned(),
        ShellCommand::Words(words) => String::from_utf8_lossy(&words.join(&b' ')).into_owned(),
    };

    let mut words = text.split_whitespace();
    let name = words.next().and_then(|shell| shell.rsplit('/').next());
    let options: Vec<_> = words.collect();

    let is_shell =
        name.is_some_and(|name| ["sh", "bash", "zsh", "dash", "ksh", "fish"].contains(&name));

    let is_option_without_command = |word: &&str| {
        let letters = word.strip_prefix('-').unwrap_or_default();
        let has_only_letters =
            !letters.is_empty() && letters.bytes().all(|byte| byte.is_ascii_alphabetic());
        *word == "pipefail" || (has_only_letters && !letters.contains('c'))
    };

    // `bash -o` lists the settings.
    let lists_settings = options
        .last()
        .is_some_and(|word| word.ends_with(['o', 'O']));

    is_shell && options.iter().all(is_option_without_command) && !lists_settings
}

/// Reads the command from standard input, capping the read at twice the maximum command length plus
/// three bytes (for a UTF-8 BOM and CRLF line endings).
fn read_command(has_input: bool) -> Result<Vec<u8>, CliError> {
    // `clap` does not distinguish an empty `--` from no command at all, as when a script writes `-- "$@"`.
    if std::env::args_os()
        .next_back()
        .is_some_and(|last| last == "--")
    {
        return Err(CliError::usage("no program after `--`".to_owned()));
    }

    if has_input || io::stdin().is_terminal() {
        let message = "no command provided. Pass it in quotes at the end, or send it on standard input \
                       without `--stdin`";
        return Err(CliError::usage(message.to_owned()));
    }

    let mut command = Vec::new();
    // Account for an optional 3-byte UTF-8 BOM and at most one stripped `\r` per remaining byte.
    let mut input = io::stdin().take(3 + 2 * MAX_COMMAND_LENGTH as u64);
    input
        .read_to_end(&mut command)
        .map_err(|error| CliError::usage(format!("could not read standard input ({error})")))?;

    Ok(command)
}

/// Converts Windows CRLF line endings to LF and strips a leading UTF-8 byte order mark. A shell would
/// treat both as part of a word and continue running after `cd` fails.
fn unix_text(text: &[u8]) -> Vec<u8> {
    let text = text.strip_prefix(b"\xef\xbb\xbf").unwrap_or(text);
    let lines: Vec<_> = text
        .split(|byte| *byte == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
        .collect();
    lines.join(&b'\n')
}

/// Prints a non-fatal warning to standard error, as one JSON line when `is_json` is set.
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

/// Runs the remote command, tracking in `is_in_line` whether its standard error currently ends mid-line.
async fn run(request: ExecRequest, is_json: bool, is_in_line: &Cell<bool>) -> Result<u8, CliError> {
    let has_input = request.has_input;
    let Frames {
        mut incoming,
        mut outgoing,
    } = connect().await?.exec(request).await?;

    let is_starting = Cell::new(false);
    let has_started = Cell::new(false);
    let interrupt = Notify::new();
    // Number of input messages we may currently send.
    let window = Semaphore::new(0);

    let output = async {
        let mut stdout = Output::new(tokio::io::stdout(), io::stdout().is_terminal());
        let mut stderr = Output::new(tokio::io::stderr(), io::stderr().is_terminal());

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
                    FromProgram::Output(bytes) => stdout.write(&bytes).await,
                    FromProgram::Errors(bytes) => {
                        is_in_line.set(bytes.last().is_some_and(|last| *last != b'\n'));
                        stderr.write(&bytes).await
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
                        let cause = format!("could not write command output ({error})");
                        return Err(outcome_unknown(&cause));
                    }
                    Ok(()) => {}
                }
            }

            if is_starting.get() {
                return Err(outcome_unknown("the daemon stopped"));
            }

            Err(daemon_stopped_before_start())
        };

        let ended = print.await;
        stdout.finish().await;
        stderr.finish().await;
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

            // Sending fails only when the daemon disconnects, which `output` handles.
            let _ = outgoing.send(frame(message)).await;
        }
    };

    let interrupted = async {
        // Without a handler, the OS terminates this process.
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

fn daemon_stopped_before_start() -> CliError {
    CliError::new(
        "daemon-stopped",
        7,
        "the daemon stopped before starting the command on the server".to_owned(),
        "Nothing has run. Run the command again.".to_owned(),
    )
}

/// Reads the next chunk of standard input, returning an empty vector at EOF. Waits indefinitely when
/// `stdin` is `None`.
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

/// Writer for a remote command's output stream.
struct Output<W> {
    writer: W,

    /// Trailing bytes of an incomplete UTF-8 sequence waiting for the next chunk. `None` unless writing to
    /// a Windows console, which accepts only Unicode.
    unfinished: Option<Vec<u8>>,
}

impl<W: AsyncWrite + Unpin> Output<W> {
    fn new(writer: W, is_terminal: bool) -> Self {
        Self {
            writer,
            unfinished: (cfg!(windows) && is_terminal).then(Vec::new),
        }
    }

    /// Writes a replacement character if a trailing incomplete UTF-8 sequence was never finished.
    async fn finish(&mut self) {
        if let Some(unfinished) = &self.unfinished
            && !unfinished.is_empty()
        {
            // Ignore write errors if the console is already closed.
            let _ = self.writer.write_all("\u{fffd}".as_bytes()).await;
            let _ = self.writer.flush().await;
        }
    }

    /// Writes `bytes` verbatim, except on a Windows console where invalid UTF-8 is replaced with `U+FFFD`.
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

/// Returns the prefix length of `bytes` excluding any trailing incomplete UTF-8 sequence.
fn end_of_characters(bytes: &[u8]) -> usize {
    let mut starts = bytes.len().saturating_sub(3)..bytes.len();
    let is_incomplete_from = |start: &usize| {
        let error = str::from_utf8(&bytes[*start..]).err();
        error.is_some_and(|error| error.valid_up_to() == 0 && error.error_len().is_none())
    };

    starts.find(is_incomplete_from).unwrap_or(bytes.len())
}

#[cfg(unix)]
fn into_bytes(argument: OsString) -> Result<Vec<u8>, CliError> {
    use std::os::unix::ffi::OsStringExt;

    Ok(argument.into_vec())
}

#[cfg(windows)]
fn into_bytes(argument: OsString) -> Result<Vec<u8>, CliError> {
    argument
        .into_string()
        .map(String::into_bytes)
        .map_err(|original| {
            let argument = original.display();
            CliError::usage(format!("`{argument}` is not valid Unicode"))
        })
}

/// Runs the exec-helper guard, or the session-leading helper when `--new-session` is passed.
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
        "`yonder exec-helper` only runs on Linux (x86-64 and ARM64) and macOS (Apple silicon)"
            .to_owned(),
    ))
}
