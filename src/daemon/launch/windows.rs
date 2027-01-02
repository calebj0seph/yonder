use std::{
    io,
    os::windows::process::CommandExt,
    path::Path,
    process::{Child, Command, Stdio},
};

use winsafe::co::CREATE;

use crate::own_program;

/// Starts `yonder daemon run` with a hidden console shared by its child processes. Returns the child
/// process and whether it had to remain in the caller's job object, which can end it.
pub fn launch(working_directory: &Path) -> io::Result<(Child, bool)> {
    let mut command = Command::new(own_program()?);
    command
        .args(["daemon", "run"])
        .current_dir(working_directory)
        // Disable handle inheritance so a program reading our stdout or stderr until EOF does not block on
        // the daemon. The daemon does not inherit the null streams either, and Windows attaches its hidden
        // console's streams instead.
        .inherit_handles(false)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    // Some callers run each command in a job object, which can terminate every process in it when the
    // command ends. Break out of the job if allowed, otherwise stay in it.
    let flags = CREATE::NO_WINDOW | CREATE::BREAKAWAY_FROM_JOB;
    match command.creation_flags(flags.raw()).spawn() {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
            let process = command.creation_flags(CREATE::NO_WINDOW.raw()).spawn()?;
            Ok((process, true))
        }
        result => Ok((result?, false)),
    }
}
