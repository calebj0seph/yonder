use std::{io, path::Path};

use winsafe::{CreateProcess, STARTUPINFO, co, guard::CloseHandlePiGuard};

use crate::windows::os_error;

/// Starts `yonder daemon run` with a hidden console, which the programs that it starts share.
///
/// `std::process::Command` would let the daemon inherit every handle that this process inherited.
/// A program that reads our output until it ends would then wait for the daemon as well.
pub fn launch(working_directory: &Path) -> io::Result<CloseHandlePiGuard> {
    let not_unicode = || io::Error::other("a path is not valid Unicode");
    let program = std::env::current_exe()?;
    let program = program.to_str().ok_or_else(not_unicode)?;
    let working_directory = working_directory.to_str().ok_or_else(not_unicode)?;
    let command_line = format!("\"{program}\" daemon run");
    let create = |flags| {
        CreateProcess(
            Some(program),
            Some(&command_line),
            None,
            None,
            false,
            flags,
            &[],
            Some(working_directory),
            &mut STARTUPINFO::default(),
        )
    };

    // Some programs run each command in a job object, which can end every process in it with the
    // command. The daemon leaves the job if it may. Otherwise it stays, and can end with the job.
    match create(co::CREATE::NO_WINDOW | co::CREATE::BREAKAWAY_FROM_JOB) {
        Err(co::ERROR::ACCESS_DENIED) => create(co::CREATE::NO_WINDOW),
        result => result,
    }
    .map_err(os_error)
}

pub fn exit_code(process: &mut CloseHandlePiGuard) -> io::Result<Option<i32>> {
    let process = &process.hProcess;
    match process.WaitForSingleObject(Some(0)).map_err(os_error)? {
        co::WAIT::TIMEOUT => Ok(None),
        _ => {
            let code = process.GetExitCodeProcess().map_err(os_error)?;
            Ok(Some(code.cast_signed()))
        }
    }
}
