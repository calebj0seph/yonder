use std::{
    io,
    path::Path,
    process::{Child, Command, Stdio},
};

use crate::unix::keep_open_files;

/// Starts `yonder daemon run` in a new session, so that it has no terminal. The end of a terminal
/// would end it, and `ssh` could ask for a password there.
pub fn launch(working_directory: &Path) -> io::Result<Child> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["daemon", "run", "--new-session"])
        .current_dir(working_directory)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // The daemon would otherwise inherit the files that our own parent passed on, and a program that reads from
    // such a pipe until its end would wait for the daemon as well.
    keep_open_files()?;
    command.spawn()
}
