use std::{
    fs::{self, File},
    io,
    path::Path,
    process::{Child, Command, Stdio},
};

use command_fds::{CommandFdExt, FdMapping};

/// Starts `yonder daemon run` in a new session, so that it has no terminal. The end of a terminal
/// would end it, and `ssh` could ask for a password there.
pub fn launch(working_directory: &Path) -> io::Result<Child> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["daemon", "run", "--new-session"])
        .current_dir(working_directory)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .fd_mappings(cover_open_files()?)
        .map_err(io::Error::other)?;
    command.spawn()
}

/// Puts `/dev/null` in the place of every other file that is open. The daemon would otherwise
/// inherit the files that our own parent passed on, and a program that reads from such a pipe until
/// its end would wait for the daemon as well.
fn cover_open_files() -> io::Result<Vec<FdMapping>> {
    let mut mappings = Vec::new();
    for entry in fs::read_dir("/dev/fd")?.collect::<io::Result<Vec<_>>>()? {
        let number = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse().ok());
        // The descriptor that listed the directory has closed again.
        if let Some(child_fd) = number.filter(|number| *number > 2 && entry.path().exists()) {
            mappings.push(FdMapping {
                parent_fd: File::open("/dev/null")?.into(),
                child_fd,
            });
        }
    }
    Ok(mappings)
}

/// Returns the exit code of a process that has ended, or -1 when a signal ended it.
pub fn exit_code(process: &mut Child) -> io::Result<Option<i32>> {
    let status = process.try_wait()?;
    Ok(status.map(|status| status.code().unwrap_or(-1)))
}
