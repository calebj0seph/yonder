use std::{
    io,
    os::windows::process::CommandExt,
    path::Path,
    process::{Child, Command, Stdio},
};

use winsafe::co::CREATE;

/// Starts `yonder daemon run` with a hidden console, which the programs that it starts share. Returns the
/// process, and whether it had to stay in a job object, which can end it.
pub fn launch(working_directory: &Path) -> io::Result<(Child, bool)> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["daemon", "run"])
        .current_dir(working_directory)
        // A program that reads our output until it ends would otherwise wait for the daemon as well. The
        // daemon does not get these streams either, and Windows gives it those of its console.
        .inherit_handles(false)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    // Some programs run each command in a job object, which can end every process in it with the
    // command. The daemon leaves the job if it may. Otherwise it stays, and can end with the job.
    let flags = CREATE::NO_WINDOW | CREATE::BREAKAWAY_FROM_JOB;
    match command.creation_flags(flags.raw()).spawn() {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            let process = command.creation_flags(CREATE::NO_WINDOW.raw()).spawn()?;
            Ok((process, true))
        }
        result => Ok((result?, false)),
    }
}
