//! The `yonder daemon` commands.

use clap::{Args, Subcommand};
use serde_json::json;

use super::{IS_JSON, Output, exec::print_warning};
use crate::{
    BUILD,
    daemon::{self, AnyDaemon, Ending, directory::StateDirectory},
    error::CliError,
};

pub const DAEMON_HELP: &str = "\
Error codes (exit code 7):
  daemon-other-build    The running daemon is from a different build. Run
                        `yonder daemon restart`, which also stops running
                        flushes and programs started by `yonder exec`
  daemon-start-failed   The daemon failed to start
  daemon-not-answering  The daemon is running but not responding
  daemon-stopped        The daemon stopped before responding";

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Report whether the daemon is running without starting it
    Status,

    /// Start the daemon in the background if it is not running
    ///
    /// Commands that need the daemon start it automatically.
    ///
    /// On Windows, some parent programs terminate the daemon when the command that
    /// started it exits. If that happens, run `yonder daemon start` in an independent
    /// terminal first.
    #[command(verbatim_doc_comment)]
    Start,

    /// Stop the daemon until another command needs it
    ///
    /// While stopped, Yonder watches no directories and copies nothing. Stopping the
    /// daemon cancels every running flush and terminates every command running under
    /// `yonder exec`.
    #[command(verbatim_doc_comment)]
    Stop,

    /// Restart the daemon using this build of Yonder
    ///
    /// Stops the daemon if it is running and starts a new one. This cancels every
    /// running flush and terminates every command running under `yonder exec`.
    #[command(verbatim_doc_comment)]
    Restart,

    /// Run the daemon in the foreground until a command stops it
    ///
    /// Prints the daemon log to standard error as well. If a daemon is already
    /// running, this command says so and exits with success.
    #[command(verbatim_doc_comment)]
    Run(RunArguments),
}

#[derive(Debug, Args)]
pub struct RunArguments {
    /// Detach from the calling command's session and terminal
    #[cfg(unix)]
    #[arg(long, hide = true)]
    new_session: bool,
}

pub async fn execute(command: DaemonCommand) -> Result<Output, CliError> {
    let directory = StateDirectory::prepare()?;

    match command {
        DaemonCommand::Status => match daemon::connect(&directory).await? {
            Some(daemon) => status(daemon, &directory).await,
            None => Ok(Output {
                text: "The daemon is not running. The next command that needs it will start it."
                    .to_owned(),
                json: json!({ "running": false }),
            }),
        },
        DaemonCommand::Start => status(start(&directory).await?, &directory).await,

        DaemonCommand::Stop => {
            let was_running = daemon::stop(&directory).await?;
            let text = if was_running {
                "Stopped the daemon"
            } else {
                "The daemon was not running"
            };

            Ok(Output {
                text: text.to_owned(),
                json: json!({ "stopped": was_running }),
            })
        }

        DaemonCommand::Restart => {
            daemon::stop(&directory).await?;
            status(start(&directory).await?, &directory).await
        }
        DaemonCommand::Run(arguments) => run(&arguments, &directory).await,
    }
}

/// Starts the daemon if it is not running, and warns when the calling program may terminate it on
/// exit.
pub async fn start(directory: &StateDirectory) -> Result<AnyDaemon, CliError> {
    let (daemon, is_in_job) = daemon::start(directory).await?;
    if is_in_job {
        let warning = CliError::new(
            "daemon-can-end",
            0,
            "the daemon may exit when the program running this command ends".to_owned(),
            "To avoid this, run `yonder daemon restart` in your own terminal. This also stops \
             running flushes and every program started by `yonder exec`."
                .to_owned(),
        );
        print_warning(&warning, IS_JSON.get() == Some(&true));
    }

    Ok(daemon)
}

async fn status(daemon: AnyDaemon, directory: &StateDirectory) -> Result<Output, CliError> {
    let status = daemon.require_our_build()?.status().await?;
    let log = directory.log();

    Ok(Output {
        text: format!(
            "The daemon is running\n  process  {}\n  uptime   {} s\n  build    {BUILD}\n  \
             log      {}",
            status.process_id,
            status.uptime_seconds,
            log.display(),
        ),
        json: json!({
            "running": true,
            "process_id": status.process_id,
            "uptime_seconds": status.uptime_seconds,
            "build": BUILD,
            "log": log.to_string_lossy(),
        }),
    })
}

async fn run(arguments: &RunArguments, directory: &StateDirectory) -> Result<Output, CliError> {
    #[cfg(unix)]
    if arguments.new_session {
        rustix::process::setsid().map_err(|error| daemon::DaemonError::Start(error.into()))?;
    }
    #[cfg(windows)]
    let RunArguments {} = arguments;

    let (text, was_running) = match daemon::run(directory).await? {
        Ending::AlreadyRunning => ("The daemon is already running", true),
        Ending::Stopped => ("The daemon has stopped", false),
    };

    Ok(Output {
        text: text.to_owned(),
        json: json!({ "already_running": was_running }),
    })
}
