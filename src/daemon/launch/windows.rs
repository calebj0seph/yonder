use std::{
    env, io,
    os::windows::process::CommandExt,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::{task::spawn_blocking, time::timeout};
use winsafe::{HPROCESS, co, guard::CloseHandleGuard};
use wmi::{WMIConnection, WMIResult};

use crate::{
    own_program,
    windows::{job::is_in_job, os_error},
};

pub type Process = CloseHandleGuard<HPROCESS>;

/// Maximum wait for WMI to start the process. The command that needs the daemon waits 10 seconds in total, so
/// this leaves time to start the daemon without WMI.
const WMI_TIME_LIMIT: Duration = Duration::from_secs(5);

/// Starts `yonder daemon run --background` with a hidden console, which the daemon and its child processes
/// share. Returns the process and whether it had to remain in the caller's job object, which can end the
/// daemon.
///
/// Some callers run each command in a job object, which can terminate every process in it when the command
/// ends. So if we are in a job, we let Windows start the process outside it. We do not use
/// `CREATE_BREAKAWAY_FROM_JOB`, because jobs can be nested. If only the inner ones allow the process to leave,
/// Windows keeps it in the outer ones without an error.
pub async fn launch(working_directory: &Path) -> io::Result<(Process, bool)> {
    let program = own_program()?;
    let is_in_job = is_in_job()?;
    if is_in_job && let Some(process) = launch_with_wmi(&program, working_directory).await {
        return Ok((process, false));
    }

    let mut command = Command::new(&program);
    command
        .args(["daemon", "run", "--background"])
        .current_dir(working_directory)
        // Disable handle inheritance so a program reading our stdout or stderr until EOF does not block on
        // the daemon. The daemon does not inherit the null streams either, and Windows attaches its hidden
        // console's streams instead.
        .inherit_handles(false)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    let process = command
        .creation_flags(co::CREATE::NO_WINDOW.raw())
        .spawn()?;
    Ok((open(process.id())?, is_in_job))
}

/// Returns the exit code of a process if it has ended, or `None` while it is still running.
pub fn exit_code(process: &mut Process) -> io::Result<Option<i32>> {
    let state = process.WaitForSingleObject(Some(0)).map_err(os_error)?;
    if state == co::WAIT::TIMEOUT {
        return Ok(None);
    }

    let code = process.GetExitCodeProcess().map_err(os_error)?;
    Ok(Some(code.cast_signed()))
}

fn open(process_id: u32) -> io::Result<Process> {
    let rights = co::PROCESS::QUERY_LIMITED_INFORMATION | co::PROCESS::SYNCHRONIZE;
    HPROCESS::OpenProcess(rights, false, process_id).map_err(os_error)
}

/// Starts the process through Windows Management Instrumentation (WMI), a system service whose processes are
/// outside our job. Returns `None` if that fails, for example because WMI is turned off or a policy blocks
/// it.
async fn launch_with_wmi(program: &Path, working_directory: &Path) -> Option<Process> {
    // WMI accepts any UTF-16, but the `wmi` crate only valid Unicode.
    let variables = env::vars_os().map(|(name, value)| {
        let (name, value) = (name.into_string().ok()?, value.into_string().ok()?);
        Some(format!("{name}={value}"))
    });
    let arguments = CreateArguments {
        // A path on Windows cannot contain a quotation mark.
        command_line: format!("\"{}\" daemon run --background", program.to_str()?),
        current_directory: working_directory.to_str()?.to_owned(),
        process_startup_information: ProcessStartup {
            environment_variables: variables.collect::<Option<_>>()?,
            show_window: co::SW::HIDE.raw(),
        },
    };

    // A call to WMI has no time limit of its own. One that takes too long goes on in the background, and does
    // not keep this process from ending.
    let call = spawn_blocking(move || create_process(&arguments));
    let created = timeout(WMI_TIME_LIMIT, call).await.ok()?.ok()?.ok()?;

    // WMI returns a code such as "access denied" instead of an error, and then no process ID.
    open(created.process_id?).ok()
}

/// Calls the `Create` method of the WMI class `Win32_Process`.
fn create_process(arguments: &CreateArguments) -> WMIResult<Created> {
    WMIConnection::new()?.exec_class_method::<ProcessClass, _>("Create", arguments)
}

#[derive(Deserialize)]
#[serde(rename = "Win32_Process")]
struct ProcessClass {}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct CreateArguments {
    command_line: String,
    current_directory: String,
    process_startup_information: ProcessStartup,
}

#[derive(Serialize)]
#[serde(rename = "Win32_ProcessStartup", rename_all = "PascalCase")]
struct ProcessStartup {
    /// Replaces the user's default environment, which the process would get otherwise.
    environment_variables: Vec<String>,

    /// Applies to the console window, which the daemon's child processes share.
    show_window: i32,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Created {
    process_id: Option<u32>,
}
