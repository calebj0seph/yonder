//! Tests of what `yonder serve` can still do inside its sandbox. They need a C compiler, and
//! Linux 6.12 or later with Landlock enabled.
//!
//! `LD_PRELOAD` puts the library from `tests/sandbox/probe.c` into the real `yonder`. When the
//! process first reads its input, the library tries what an attacker would try there. Every
//! attempt that the sandbox must deny is also made with `--no-sandbox`, where it must succeed.
#![cfg(target_os = "linux")]

use std::{
    collections::HashMap,
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::LazyLock,
};

/// The compiled probe.
static PROBE: LazyLock<PathBuf> = LazyLock::new(|| {
    let library = Path::new(env!("CARGO_TARGET_TMPDIR")).join("probe.so");
    let source = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/sandbox/probe.c");
    let compiler = Command::new("cc")
        .args(["-shared", "-fPIC", "-Wall", "-Werror", "-o"])
        .args([library.as_os_str(), source.as_ref()])
        .status()
        .unwrap();
    assert!(compiler.success());
    library
});

/// Runs `yonder serve` with the probe, on a data root that does not exist yet.
fn serve(options: &[&str], environment: &[(&str, &str)]) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let outside = directory.path().join("outside");
    fs::create_dir(&outside).unwrap();
    for file in ["read", "write", "truncate", "delete"] {
        fs::write(outside.join(file), "content").unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let root = directory.path().join("root");
    Command::new(env!("CARGO_BIN_EXE_yonder"))
        .args(["serve", "--stdio", "--root"])
        .arg(&root)
        .args(options)
        .env("LD_PRELOAD", &*PROBE)
        .env("PROBE_ROOT", &root)
        .env("PROBE_OUTSIDE", &outside)
        .env(
            "PROBE_PORT",
            listener.local_addr().unwrap().port().to_string(),
        )
        .envs(environment.iter().copied())
        .output()
        .unwrap()
}

/// Returns the result of each attempt, which is `allowed`, `denied` or another error.
fn attempts(options: &[&str]) -> HashMap<String, String> {
    let output = serve(options, &[]);
    let text = String::from_utf8(output.stderr).unwrap();
    text.lines()
        .filter_map(|line| line.strip_prefix("probe: ")?.split_once(" = "))
        .map(|(attempt, result)| (attempt.to_owned(), result.to_owned()))
        .collect()
}

#[track_caller]
fn expect_denied(names: &[&str]) {
    let without_sandbox = attempts(&["--no-sandbox"]);
    let with_sandbox = attempts(&[]);
    for name in names {
        assert_eq!(without_sandbox[*name], "allowed", "{name} without sandbox");
        assert_eq!(with_sandbox[*name], "denied", "{name} with sandbox");
    }
}

mod outside_the_root {
    use super::*;

    #[test]
    fn cannot_read() {
        expect_denied(&["read outside", "list outside"]);
    }

    #[test]
    fn cannot_change_anything() {
        expect_denied(&[
            "write outside",
            "truncate outside",
            "create outside",
            "delete outside",
            "move out of the root",
        ]);
    }

    #[test]
    fn cannot_start_a_program() {
        expect_denied(&["start a program", "start a program from the root"]);
    }

    #[test]
    fn cannot_open_a_tcp_connection() {
        expect_denied(&["connect over TCP"]);
    }

    #[test]
    fn cannot_signal_another_process() {
        expect_denied(&["signal the parent"]);
    }
}

mod inside_the_root {
    use super::*;

    #[test]
    fn can_change_files_and_directories() {
        let attempts = attempts(&[]);
        for name in [
            "create a directory",
            "create a file",
            "read a file",
            "truncate a file",
            "create a symlink",
            "rename into another directory",
            "list a directory",
            "delete a file",
            "delete a directory",
        ] {
            assert_eq!(attempts[name], "allowed", "{name}");
        }
    }
}

mod old_kernels {
    use super::*;

    #[test]
    fn refuses_the_version_of_landlock_before_the_required_one() {
        let output = serve(&[], &[("PROBE_LANDLOCK_VERSION", "2")]);
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.contains("version 3 of Landlock"), "{text}");
        assert!(!text.contains("probe: "), "it read its input: {text}");
        assert_eq!(output.status.code(), Some(1));
    }

    #[test]
    fn accepts_the_required_version_of_landlock() {
        let output = serve(&[], &[("PROBE_LANDLOCK_VERSION", "3")]);
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.contains("probe: read outside = denied"), "{text}");
    }
}
