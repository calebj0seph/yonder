//! The command line, which is the arguments, the output and the exit codes.

use std::{
    io::{self, Write},
    process::ExitCode,
};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::runtime;

use crate::transport::remote::DataRoot;
use daemon::{DAEMON_HELP, DaemonCommand};
use error::CliError;
use server::ServerCommand;

mod daemon;
mod error;
mod server;

/// The version of the JSON output. Raise it when a field changes its meaning or goes away.
const SCHEMA: u32 = 1;

const HELP_AFTER: &str = "\
Examples:
  yonder server add devbox user@devbox.example.com
  yonder server check devbox
  yonder server list --json
  yonder daemon status

Exit codes:
  0  Success
  1  Unexpected error
  2  Wrong arguments, or a configuration file that is not valid
  3  No server with that name
  4  The server is not available
  7  The daemon cannot be used, or is from another build

Errors go to standard error. With --json, standard output also gets
{\"schema\": 1, \"error\": {\"code\": ..., \"message\": ..., \"hint\": ...}}.
The code is stable, so scripts can match it.";

const CONFIGURATION_HELP: &str = "\
Yonder keeps the servers in a file that you can also edit:
  Windows  %APPDATA%\\yonder\\config.toml
  Others   ~/.config/yonder/config.toml, or yonder/config.toml in $XDG_CONFIG_HOME

To use another `ssh` program for every server, put this line at the top of the file:
  ssh = '/path/to/ssh'";

/// Syncs directories with servers in real time over SSH.
#[derive(Debug, Parser)]
#[command(version, after_long_help = HELP_AFTER)]
struct Cli {
    /// Print one JSON document on standard output
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Add, check, list and remove servers
    #[command(subcommand, after_help = CONFIGURATION_HELP)]
    Server(ServerCommand),
    /// Manage the background process that keeps running between commands
    #[command(subcommand, after_help = DAEMON_HELP)]
    Daemon(DaemonCommand),
    #[command(hide = true)]
    Serve(ServeArguments),
}

/// Answer one client on standard input and output
///
/// `yonder` runs this command on a server through SSH, so there is no need to run it by hand. It
/// exits when its input closes. An administrator can name it in `ForceCommand` in `sshd_config`,
/// or in `command="..."` in `authorized_keys`. The login then uses the data root in that command,
/// whatever the client asks for.
///
/// Before it reads anything from the client, the command enters a sandbox. It can then no longer
/// read, write, create, rename or delete anything outside the data root, start programs or, from
/// Linux 6.7, use TCP. It can still change the mode of a file outside, which Landlock does not
/// cover. The sandbox needs Linux 6.2 or later with Landlock enabled.
#[derive(Debug, Args)]
struct ServeArguments {
    /// Talk to the client on standard input and output, which is the only way so far
    #[arg(long, required = true)]
    stdio: bool,
    /// The directory that holds every sync, as an absolute path or one that starts with `~/`
    ///
    /// The command creates a missing directory with mode 0700. It refuses a directory that belongs
    /// to another user or that other users can access. It also refuses the home directory and any
    /// directory above it, because startup files there could run programs outside the sandbox.
    ///
    /// Every directory and symlink on the way must belong to the user or root. Other users must not
    /// be able to write to those directories, unless they have the sticky bit, as `/tmp` does.
    #[arg(long, value_parser = parse::<DataRoot>)]
    root: DataRoot,
    /// Run without the sandbox, for a server that cannot provide it
    ///
    /// A flaw in Yonder could then reach everything that the user can reach. Clients never pass
    /// this option, so it has to be in a command on the server.
    ///
    /// For a login with a forced command, add it to that command. A client of that login cannot
    /// add it, because the SSH server ignores the command that the client asks for.
    ///
    /// For a login with a shell, install a script that runs `yonder "$@" --no-sandbox`, and name
    /// the script with `--remote-command` when you add the server. Any client of that login can do
    /// the same, and gains nothing by it, because the shell already runs any command as the user.
    #[arg(long)]
    no_sandbox: bool,
}

/// What a command prints when it succeeds.
struct Output {
    text: String,
    json: Value,
}

/// Runs the command that the process arguments name.
pub fn run() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => return report_usage(&error),
    };
    let result = match cli.command {
        Command::Server(command) => block_on(server::execute(command, cli.json)).map(Some),
        Command::Daemon(command) => block_on(daemon::execute(command)).map(Some),
        Command::Serve(arguments) => serve(&arguments).map(|()| None),
    };
    let printed = match result {
        Ok(None) => return ExitCode::SUCCESS,
        Ok(Some(output)) if cli.json => print_json(output.json),
        Ok(Some(output)) => writeln!(io::stdout(), "{}", output.text),
        Err(error) => return report(&error, cli.json),
    };
    match printed {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => report(&CliError::from(error), false),
    }
}

/// Prepares the server before the event loop starts, because the sandbox covers only the calling
/// thread and the threads that start after it.
#[cfg(target_os = "linux")]
fn serve(arguments: &ServeArguments) -> Result<(), CliError> {
    let prepared = crate::server::prepare(&arguments.root, !arguments.no_sandbox);
    let (stdin, stdout) = (tokio::io::stdin(), tokio::io::stdout());
    Ok(block_on(crate::server::serve(stdin, stdout, prepared))?)
}

#[cfg(not(target_os = "linux"))]
fn serve(_: &ServeArguments) -> Result<(), CliError> {
    Err(CliError::unexpected(
        "serve-unsupported",
        "`yonder serve` runs only on Linux for now".to_owned(),
    ))
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the operating system can start an event loop");
    let result = runtime.block_on(future);
    // A read from standard input that is still waiting would keep the process alive.
    runtime.shutdown_background();
    result
}

fn report(error: &CliError, is_json: bool) -> ExitCode {
    // When standard error or standard output is closed, only the exit code can report anything.
    let _ = writeln!(io::stderr(), "error: {}", error.message);
    if let Some(hint) = &error.hint {
        let _ = writeln!(io::stderr(), "\nhint: {hint}");
    }
    if is_json {
        let _ = print_json(json!({ "error": error }));
    }
    ExitCode::from(error.exit_code)
}

/// Prints the help, the version or a mistake in the arguments.
fn report_usage(error: &clap::Error) -> ExitCode {
    let _ = error.print();
    // The arguments could not be parsed, so look for the option itself.
    if error.use_stderr() && std::env::args_os().any(|argument| argument == "--json") {
        let text = error.to_string();
        let message = text.trim_start_matches("error: ").trim_end().to_owned();
        let _ = print_json(json!({ "error": CliError::usage(message) }));
    }
    error
        .exit_code()
        .try_into()
        .map_or(ExitCode::FAILURE, u8::into)
}

fn print_json(mut document: Value) -> io::Result<()> {
    document["schema"] = json!(SCHEMA);
    writeln!(io::stdout(), "{document:#}")
}

/// Parses an argument into a type that validates it.
fn parse<T: TryFrom<String>>(argument: &str) -> Result<T, T::Error> {
    T::try_from(argument.to_owned())
}
