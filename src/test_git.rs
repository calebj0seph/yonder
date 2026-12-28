//! Running `git` in tests, without the configuration and the environment of the person who runs them.

use std::{
    env,
    path::Path,
    process::{Command, Output},
};

/// What the tests need. It wins over the configuration of a repository.
const SETTINGS: &[&str] = &[
    "user.name=tester",
    "user.email=tester@example.com",
    "protocol.file.allow=always",
    "core.autocrlf=false",
    // Linux would otherwise find that the files on the disk have other bits.
    "core.fileMode=false",
    "init.defaultBranch=main",
];

/// Returns a command that runs `git` in a directory.
pub fn command(directory: &Path, arguments: &[&str]) -> Command {
    let mut command = Command::new("git");
    for (name, _) in env::vars_os() {
        if name.to_string_lossy().to_uppercase().starts_with("GIT_") {
            command.env_remove(name);
        }
    }
    command
        .args(SETTINGS.iter().flat_map(|setting| ["-c", setting]))
        .args(arguments)
        .current_dir(directory)
        .env("GIT_CONFIG_GLOBAL", "no-such-file")
        .env("GIT_CONFIG_NOSYSTEM", "1");
    command
}

/// Runs `git` with success.
#[track_caller]
pub fn run(directory: &Path, arguments: &[&str]) -> Output {
    let output = command(directory, arguments).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    output
}
