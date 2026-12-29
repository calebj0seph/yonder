//! The command line, which is the arguments, the output and the exit codes.

use std::{
    io::{self, Write},
    process::ExitCode,
};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::runtime;

use crate::{error::CliError, transport::remote::DataRoot};
use daemon::{DAEMON_HELP, DaemonCommand};
use exec::{ExecArguments, HelperArguments};
use flush::{FlushArguments, VerifyArguments};
use server::ServerCommand;
use sync::{PathArguments, SyncCommand};

mod daemon;
mod exec;
mod flush;
mod paths;
mod server;
mod sync;
mod table;

/// The version of the JSON output. Raise it when a field changes its meaning or goes away.
const SCHEMA: u32 = 1;

const HELP_AFTER: &str = "\
Examples:
  yonder server add devbox user@devbox.example.com
  yonder server check devbox
  yonder sync create ./my-project --server devbox
  yonder sync list --json
  yonder flush my-project
  yonder exec my-project --server devbox -- make test
  yonder path my-project

Exit codes:
  0  Success
  1  Unexpected error
  2  Wrong arguments, a name or a directory that is taken, or a configuration file that is not valid
  3  No server or sync with that name
  4  The server is not available
  5  The time limit has passed
  6  The sync needs attention, for example because a file is in the way or cannot be read
  7  The daemon cannot be used, or is from another build

`yonder exec` ends with the exit code of the program that it ran, or with 255 for any of these.

Errors go to standard error. With --json, standard output also gets
{\"schema\": 1, \"error\": {\"code\": ..., \"message\": ..., \"hint\": ...}}, next to what the
command found out before it failed. `yonder exec` writes that to standard error, because its
standard output belongs to the program.
The code is stable, so scripts can match it.";

const CONFIGURATION_HELP: &str = "\
Yonder keeps the servers in a file that you can also edit:
  Windows  %APPDATA%\\yonder\\config.toml
  Others   ~/.config/yonder/config.toml, or yonder/config.toml in $XDG_CONFIG_HOME

To use another `ssh` program for every server, put this line at the top of the file:
  ssh = '/path/to/ssh'";

const RESTRICTED_LOGIN_HELP: &str = "\
Restricted logins:
  An administrator can limit a login to this command. The login then uses the data root in the
  command, whatever the client asks for. Both examples also turn off port forwarding, through which
  the client could otherwise reach other machines.

  For every member of a group, add this to the end of /etc/ssh/sshd_config:

    Match Group yonder-only
        ForceCommand /usr/local/bin/yonder serve --stdio --root ~/yonder
        DisableForwarding yes
        PermitTTY no
        PermitUserRC no

  For one key, change its line in ~/.ssh/authorized_keys to this form:

    restrict,command=\"/usr/local/bin/yonder serve --stdio --root ~/yonder\" ssh-ed25519 AAAA...

  Run `sshd -t` to check sshd_config, and then reload the SSH server, for example with
  `systemctl reload ssh` on Ubuntu or `systemctl reload sshd` on Fedora. A login is not limited
  before that. Test one before you close your own session.

  AcceptEnv in sshd_config must not accept variables of the program loader, such as LD_PRELOAD. They
  could run a client's code before the sandbox starts. OpenSSH accepts none by default.";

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
    /// Create, compare, list, stop, start and delete syncs
    ///
    /// A sync joins a directory on this machine to a directory on one or more servers. Yonder watches the
    /// directory and copies every change in the background. `yonder flush` waits until the servers have
    /// them all.
    #[command(subcommand)]
    Sync(SyncCommand),
    /// Copy every change to the servers, and return when they have it
    ///
    /// When the command succeeds, every change that was complete before it started is on every server that
    /// it was for, and every file that Yonder put there is as on this machine. Yonder never replaces or
    /// deletes anything else there. If something is in the way, the command names it and fails.
    ///
    /// Yonder also copies changes by itself, unless the sync was created or started with --no-watch. That
    /// makes this command quicker and does not replace it, because only this command says that everything
    /// has arrived. It also undoes every change that something else made to these files on the server.
    /// Yonder by itself undoes only what is in the way of a change on this machine.
    ///
    /// The first flush of a sync copies everything, which can take long. The flush goes on in the
    /// background when the command ends early, and the next flush of the sync continues from there. To
    /// end a flush, run `yonder daemon restart`, which ends everything that the daemon does.
    Flush(FlushArguments),
    /// Read every file on both sides, and show what differs
    ///
    /// A flush trusts the size and the time of a file, and reads it only when one of them has changed.
    /// This command reads everything, so it also finds a change that shows in neither.
    Verify(VerifyArguments),
    /// Copy every change to a server, and run a program there in the sync's directory
    ///
    /// The program starts only after a flush of the sync to that server has succeeded. The flush
    /// does not notice a changed file that has the same size and time as before, which only `yonder verify`
    /// finds. The command passes on the program's output while it runs, and ends with its exit code.
    Exec(ExecArguments),
    /// Print a sync's directory on a server
    Path(PathArguments),
    /// Manage the background process that keeps running between commands
    #[command(subcommand, after_help = DAEMON_HELP)]
    Daemon(DaemonCommand),
    #[command(hide = true, after_long_help = RESTRICTED_LOGIN_HELP)]
    Serve(ServeArguments),
    #[command(hide = true)]
    ExecHelper(HelperArguments),
}

/// Answer one client on standard input and output
///
/// `yonder` runs this command on a server through SSH, so there is no need to run it by hand. It
/// exits when its input closes, or when the client falls silent for 15 seconds.
///
/// Before it reads anything from the client, the command enters a sandbox. It can then no longer
/// read, write, create, rename or delete anything outside the data root, change the mode, owner or
/// times of a file there, start programs, open network connections or share memory with other
/// processes. It can still find out whether a file outside exists, and see where a symlink leads. It
/// can also use files that were already open when it started, which an SSH server does not pass on.
///
/// On Linux, it can also see the size, owner, mode, times and extended attributes of a file outside,
/// change the priority and the resource limits of the user's other processes and, before Linux 6.12,
/// send signals to them. The sandbox needs Linux 6.2 or later with Landlock and seccomp filters
/// enabled.
///
/// On macOS, the sandbox does not tell upper and lower case apart, even on a volume that does. A directory
/// beside the data root whose name differs from it only in that is not protected.
#[derive(Debug, Args)]
struct ServeArguments {
    /// Talk to the client on standard input and output, which is the only way so far
    #[arg(long, required = true)]
    stdio: bool,
    /// The directory that holds every sync, as an absolute path or one that starts with `~/`
    ///
    /// The command creates a missing directory with mode 0700. It refuses a directory that belongs
    /// to another user, that other users can access, or that its owner cannot read, write and
    /// search. It also refuses the home directory and any directory above it, because startup files
    /// there could run programs outside the sandbox.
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
        Command::Server(command) => block_on(server::execute(command, cli.json)).map(succeeded),
        Command::Sync(command) => block_on(sync::execute(command)).map(succeeded),
        Command::Flush(arguments) => block_on(flush::flush(arguments)),
        Command::Verify(arguments) => block_on(flush::verify(arguments)),
        Command::Path(arguments) => block_on(sync::path(arguments)).map(succeeded),
        Command::Daemon(command) => block_on(daemon::execute(command)).map(succeeded),
        Command::Exec(arguments) => return block_on(exec::exec(arguments, cli.json)),
        Command::Serve(arguments) => match serve(&arguments) {
            Ok(()) => return ExitCode::SUCCESS,
            Err(error) => Err(error),
        },
        Command::ExecHelper(arguments) => match exec::exec_helper(&arguments) {
            Ok(()) => return ExitCode::SUCCESS,
            Err(error) => Err(error),
        },
    };
    let (Output { text, mut json }, error) = match result {
        Ok(result) => result,
        Err(error) => return report(&error, cli.json),
    };
    let printed = if cli.json {
        if let Some(error) = &error {
            json["error"] = error.json();
        }
        print_json(json)
    } else {
        writeln!(io::stdout(), "{text}")
    };
    match (printed, error) {
        (Ok(()), None) => ExitCode::SUCCESS,
        (_, Some(error)) => report(&error, false),
        (Err(error), None) => report(&CliError::from(error), false),
    }
}

fn succeeded(output: Output) -> (Output, Option<CliError>) {
    (output, None)
}

/// Prepares the server before the event loop starts, because the sandbox covers only the calling
/// thread and the threads that start after it.
#[cfg(has_server)]
fn serve(arguments: &ServeArguments) -> Result<(), CliError> {
    let prepared = crate::server::prepare(&arguments.root, !arguments.no_sandbox);
    let (stdin, stdout) = (tokio::io::stdin(), tokio::io::stdout());
    let signalled = crate::server::signalled();
    Ok(block_on(crate::server::serve(
        stdin, stdout, prepared, signalled,
    ))?)
}

#[cfg(not(has_server))]
fn serve(_: &ServeArguments) -> Result<(), CliError> {
    Err(CliError::unexpected(
        "serve-unsupported",
        "`yonder serve` runs only on Linux, on x86-64 and ARM64, and on Macs with Apple silicon"
            .to_owned(),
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
    print_error(error);
    if is_json {
        let _ = print_json(json!({ "error": error.json() }));
    }
    ExitCode::from(error.exit_code)
}

fn print_error(error: &CliError) {
    // When standard error is closed, only the exit code can report anything.
    let _ = writeln!(io::stderr(), "error: {}", error.message);
    if let Some(hint) = &error.hint {
        let _ = writeln!(io::stderr(), "\nhint: {hint}");
    }
}

/// Prints the help, the version or a mistake in the arguments.
fn report_usage(error: &clap::Error) -> ExitCode {
    // The arguments could not be parsed, so look for the option itself. What follows `--` is for a program
    // on a server.
    let arguments = std::env::args_os().skip(1);
    let ours: Vec<_> = arguments.take_while(|argument| argument != "--").collect();
    let is_json = error.use_stderr() && ours.iter().any(|argument| argument == "--json");
    // No other option can come before the command.
    let command = ours.iter().find(|argument| *argument != "--json");
    let is_exec = command.is_some_and(|command| command == "exec");
    if !(is_json && is_exec) {
        let _ = error.print();
    }
    if is_json {
        let text = error.to_string();
        let message = text
            .strip_prefix("error: ")
            .unwrap_or(&text)
            .trim_end()
            .to_owned();
        let error = CliError::usage(message);
        if is_exec {
            exec::print_json_line(&error);
        } else {
            let _ = print_json(json!({ "error": error.json() }));
        }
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
