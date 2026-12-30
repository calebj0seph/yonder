//! Running `git` in tests, isolated from the caller's git configuration and environment.

use std::{
    env,
    path::Path,
    process::{Command, Output},
};

/// Default `git` settings for tests, overriding repository configuration.
const SETTINGS: &[&str] = &[
    "user.name=tester",
    "user.email=tester@example.com",
    "protocol.file.allow=always",
    "core.autocrlf=false",
    // Without this, Linux would report mode differences for files on disk.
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

/// Runs `git` in `directory` and panics if it exits with a non-zero status.
#[track_caller]
pub fn run(directory: &Path, arguments: &[&str]) -> Output {
    let output = command(directory, arguments).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    output
}
