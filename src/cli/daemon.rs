//! The `yonder daemon` commands.

use clap::{Args, Subcommand};
use serde_json::json;

use super::Output;
use crate::{
    BUILD,
    daemon::{self, AnyDaemon, Ending, directory::StateDirectory},
    error::CliError,
};

pub const DAEMON_HELP: &str = "\
Error codes (exit code 7):
  daemon-other-build    The daemon is from another build. Run `yonder daemon restart`
  daemon-start-failed   The daemon could not start
  daemon-not-answering  The daemon runs but does not answer
  daemon-stopped        The daemon stopped before it answered";

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Report whether the daemon is running, without starting it
    Status,
    /// Start the daemon in the background, unless it is running
    ///
    /// Commands that need the daemon do this themselves. On Windows, some programs end every
    /// process that a command started when the command ends, and that can include the daemon. To
    /// keep the daemon, start it outside such a program first.
    Start,
    /// Stop the daemon. The next command that needs it starts it again
    ///
    /// Until then, Yonder watches no directory and copies no changes. This ends every flush, and every program that `yonder exec` runs on a server.
    Stop,
    /// Stop the daemon if it is running, and start this build of it
    ///
    /// This ends every flush, and every program that `yonder exec` runs on a server.
    Restart,
    /// Run the daemon in the foreground until a command stops it
    ///
    /// It prints its log on standard error too. If a daemon is already running, the command says so
    /// and succeeds.
    Run(RunArguments),
}

#[derive(Debug, Args)]
pub struct RunArguments {
    /// Leave the session and the terminal of the command that started this one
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
                text: "The daemon is not running. The next command that needs it starts it."
                    .to_owned(),
                json: json!({ "running": false }),
            }),
        },
        DaemonCommand::Start => status(daemon::start(&directory).await?, &directory).await,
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
            status(daemon::start(&directory).await?, &directory).await
        }
        DaemonCommand::Run(arguments) => run(&arguments, &directory).await,
    }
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
