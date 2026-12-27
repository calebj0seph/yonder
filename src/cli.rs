//! The command line, which is the arguments, the output and the exit codes.

use std::{
    io::{self, Write},
    process::ExitCode,
};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::runtime;

use crate::{server::serve, transport::remote::DataRoot};
use error::CliError;
use server::ServerCommand;

mod error;
mod server;

/// The version of the JSON output. Raise it when a field changes its meaning or goes away.
const SCHEMA: u32 = 1;

const HELP_AFTER: &str = "\
Examples:
  yonder server add devbox user@devbox.example.com
  yonder server check devbox
  yonder server list --json

Exit codes:
  0  Success
  1  Unexpected error
  2  Wrong arguments, or a configuration file that is not valid
  3  No server with that name
  4  The server is not available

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
    #[command(hide = true)]
    Serve(ServeArguments),
}

/// Answer one client on standard input and output
///
/// `yonder` runs this command on a server through SSH, so there is no need to run it by hand. It
/// exits when its input closes. An administrator can name it in `ForceCommand` in `sshd_config`,
/// or in `command="..."` in `authorized_keys`.
#[derive(Debug, Args)]
struct ServeArguments {
    /// Talk to the client on standard input and output, which is the only way so far
    #[arg(long, required = true)]
    stdio: bool,
    /// The directory that holds every sync, as an absolute path or one that starts with `~/`
    #[arg(long, value_parser = parse::<DataRoot>)]
    root: DataRoot,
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
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the operating system can start an event loop");
    let result = runtime.block_on(execute(cli.command, cli.json));
    // A read from standard input that is still waiting would keep the process alive.
    runtime.shutdown_background();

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

async fn execute(command: Command, is_json: bool) -> Result<Option<Output>, CliError> {
    match command {
        Command::Server(command) => server::execute(command, is_json).await.map(Some),
        Command::Serve(_) => {
            serve(tokio::io::stdin(), tokio::io::stdout()).await?;
            Ok(None)
        }
    }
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
