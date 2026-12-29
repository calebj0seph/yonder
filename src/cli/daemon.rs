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
  daemon-other-build    The daemon is from another build. Run
                        `yonder daemon restart`
  daemon-start-failed   The daemon could not start
  daemon-not-answering  The daemon runs but does not answer
  daemon-stopped        The daemon stopped before it answered";

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Report whether the daemon is running, without starting it
    Status,
    /// Start the daemon in the background, unless it is running
    ///
    /// Commands that need the daemon start it themselves.
    ///
    /// On Windows, some programs also end the daemon when they end a command that
    /// started it. If that happens, run `yonder daemon start` in a terminal outside
    /// that program first.
    #[command(verbatim_doc_comment)]
    Start,
    /// Stop the daemon. The next command that needs it starts it again
    ///
    /// Until then, Yonder copies nothing and watches no directory. This ends every
    /// flush, and every program that `yonder exec` runs on a server.
    #[command(verbatim_doc_comment)]
    Stop,
    /// Stop the daemon if it is running, and start this build of it
    ///
    /// This ends every flush, and every program that `yonder exec` runs on a server.
    #[command(verbatim_doc_comment)]
    Restart,
    /// Run the daemon in the foreground until a command stops it
    ///
    /// It also prints its log on standard error. If a daemon is running already, the
    /// command says so and succeeds.
    #[command(verbatim_doc_comment)]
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

/// Starts the daemon if it is not running, and warns when it can end too early.
pub async fn start(directory: &StateDirectory) -> Result<AnyDaemon, CliError> {
    let (daemon, is_in_job) = daemon::start(directory).await?;
    if is_in_job {
        let warning = CliError::new(
            "daemon-can-end",
            0,
            "the daemon can end together with the program that runs this command".to_owned(),
            "To avoid that, run `yonder daemon restart` in a terminal of your own.".to_owned(),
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
