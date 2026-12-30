//! Tests of what `yonder serve` can still do inside its sandbox. Requires a C compiler and Linux 6.12
//! or later with Landlock enabled.
//!
//! `LD_PRELOAD` injects `tests/sandbox/probe.c` into the real `yonder` binary. When the process first
//! reads its input, the probe tries actions an attacker would attempt. Every action the sandbox must
//! deny is also run with `--no-sandbox` to confirm it is otherwise allowed.
//!
//! Static binaries ignore `LD_PRELOAD`, so on static builds we link the probe into a separate build of
//! `yonder`. This requires `musl-gcc`, or the compiler set in `CC`.
#![cfg(all(has_server, target_os = "linux"))]

use std::{
    collections::HashMap,
    env, fs,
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

/// Path to the `yonder` binary that either loads or statically embeds the probe.
static PROGRAM: LazyLock<PathBuf> = LazyLock::new(|| {
    if cfg!(not(target_feature = "crt-static")) {
        return env!("CARGO_BIN_EXE_yonder").into();
    }

    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join("static");
    let probe = directory.join("probe.o");
    fs::create_dir_all(&directory).unwrap();

    let source = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/sandbox/probe.c");
    let compiler = Command::new(env::var_os("CC").unwrap_or_else(|| "musl-gcc".into()))
        .args(["-DSTATIC", "-Wall", "-Werror", "-c", source, "-o"])
        .arg(&probe)
        .status();
    assert!(compiler.unwrap().success());

    let target = format!("{}-unknown-linux-musl", env::consts::ARCH);
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };

    let cargo = Command::new(env!("CARGO"))
        .args(["rustc", "--locked", "--bin", "yonder", "--target", &target])
        .args((profile == "release").then_some("--release"))
        .arg("--target-dir")
        .arg(&directory)
        .args(["--", "-C", "link-arg=-Wl,--wrap=read,--wrap=syscall", "-C"])
        .arg(format!("link-arg={}", probe.display()))
        // The probe comes after the C library, and uses functions that nothing else does.
        .args(["-C", "link-arg=-lc"])
        .status();
    assert!(cargo.unwrap().success());

    directory.join(target).join(profile).join("yonder")
});

/// Runs `yonder serve` with the probe, on a data root that does not exist yet.
fn serve(options: &[&str], environment: &[(&str, &str)]) -> Output {
    let directory = tempfile::tempdir().unwrap();
    let outside = directory.path().join("outside");
    fs::create_dir(&outside).unwrap();
    for file in ["read", "write", "truncate", "delete", "metadata"] {
        fs::write(outside.join(file), "content").unwrap();
    }

    let root = directory.path().join("root");
    let mut command = Command::new(&*PROGRAM);
    if cfg!(not(target_feature = "crt-static")) {
        command.env("LD_PRELOAD", &*PROBE);
    }

    command
        .args(["serve", "--stdio", "--root"])
        .arg(&root)
        .args(options)
        .env("PROBE_ROOT", &root)
        .env("PROBE_OUTSIDE", &outside)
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

/// Checks calls that some kernels and container profiles do not have. The filter runs before the
/// kernel looks for the call, so it denies these as well.
#[track_caller]
fn expect_filtered(names: &[&str]) {
    let without_sandbox = attempts(&["--no-sandbox"]);
    let with_sandbox = attempts(&[]);
    for name in names {
        assert_ne!(without_sandbox[*name], "denied", "{name} without sandbox");
        assert_eq!(with_sandbox[*name], "denied", "{name} with sandbox");
    }
}

#[track_caller]
fn expect_allowed(names: &[&str]) {
    let attempts = attempts(&[]);
    for name in names {
        assert_eq!(attempts[*name], "allowed", "{name}");
    }
}

/// Checks that the server refuses to run, and that it reads nothing before that.
#[track_caller]
fn expect_refusal(environment: (&str, &str), message: &str) {
    let output = serve(&[], &[environment]);
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(text.contains(message), "{text}");
    assert!(!text.contains("probe: "), "it read its input: {text}");
    assert_eq!(output.status.code(), Some(1));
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

    /// `fchmod` would accept a file that is open without access.
    #[test]
    fn cannot_open_a_file_without_access() {
        expect_denied(&["openat without access", "openat2 without access"]);
        #[cfg(target_arch = "x86_64")]
        expect_denied(&["open without access"]);
    }

    #[test]
    fn cannot_change_a_mode() {
        expect_denied(&["fchmodat", "fchmodat2"]);
        #[cfg(target_arch = "x86_64")]
        expect_denied(&["chmod"]);
    }

    #[test]
    fn cannot_change_an_owner() {
        expect_denied(&["fchownat"]);
        #[cfg(target_arch = "x86_64")]
        expect_denied(&["chown", "lchown"]);
    }

    #[test]
    fn cannot_change_times() {
        expect_denied(&["utimensat"]);
        #[cfg(target_arch = "x86_64")]
        expect_denied(&["utime", "utimes", "futimesat"]);
    }

    #[test]
    fn cannot_change_attributes() {
        expect_denied(&["setxattr", "lsetxattr", "removexattr", "lremovexattr"]);
        expect_filtered(&["setxattrat", "removexattrat", "file_setattr"]);
    }

    #[test]
    fn cannot_start_a_program() {
        expect_denied(&["start a program", "start a program from the root"]);
    }

    #[test]
    fn cannot_signal_another_process() {
        expect_denied(&["signal the parent"]);
    }
}

mod system_calls {
    use super::*;

    #[test]
    fn cannot_create_a_socket() {
        expect_denied(&[
            "TCP socket",
            "UDP socket",
            "Unix socket",
            "datagram pair",
            "raw pair",
            "packet pair",
        ]);
        expect_filtered(&["internet pair"]);
    }

    #[test]
    fn cannot_share_memory_messages_or_semaphores() {
        expect_filtered(&["shmget", "shmat", "shmctl"]);
        expect_filtered(&["msgget", "msgsnd", "msgrcv", "msgctl"]);
        expect_filtered(&["semget", "semop", "semtimedop", "semctl"]);
        expect_filtered(&["mq_open", "mq_unlink"]);
    }

    /// Docker's default seccomp profile also denies this call, which would hide a missing rule.
    #[test]
    #[ignore = "needs a kernel that allows io_uring, or `docker run --security-opt seccomp=unconfined`"]
    fn cannot_set_up_io_uring() {
        expect_denied(&["io_uring_setup"]);
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn cannot_avoid_the_filter_through_the_x32_table() {
        expect_filtered(&["chmod in the x32 table"]);
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn cannot_avoid_the_filter_through_the_32_bit_table() {
        // Some kernels are built without this table.
        let name = "socket in the 32-bit table";
        if attempts(&["--no-sandbox"])[name] == "allowed" {
            assert_eq!(attempts(&[])[name], "Bad system call");
        }
    }
}

mod inside_the_root {
    use super::*;

    #[test]
    fn can_change_files_and_directories() {
        expect_allowed(&[
            "create a directory",
            "create a file",
            "read a file",
            "truncate a file",
            "create a symlink",
            "rename into another directory",
            "list a directory",
            "delete a file",
            "delete a directory",
        ]);
    }

    #[test]
    fn can_change_the_metadata_of_an_open_file() {
        expect_allowed(&["fchmod", "fchown", "futimens", "fsetxattr", "fremovexattr"]);
    }
}

mod old_kernels {
    use super::*;

    #[test]
    fn refuses_the_version_of_landlock_before_the_required_one() {
        expect_refusal(
            ("PROBE_LANDLOCK_VERSION", "2"),
            "support Landlock version 3",
        );
    }

    #[test]
    fn refuses_a_kernel_that_does_not_install_the_filter() {
        expect_refusal(("PROBE_REFUSE_SECCOMP", "1"), "`seccomp`");
    }

    #[test]
    fn accepts_the_required_version_of_landlock() {
        let output = serve(&[], &[("PROBE_LANDLOCK_VERSION", "3")]);
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.contains("probe: read outside = denied"), "{text}");
    }
}
