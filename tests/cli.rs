//! Tests of the `yonder` command that need no server.

use std::{
    fs,
    process::{Command, Output},
};

use serde_json::Value;
use tempfile::TempDir;

/// Builds a `yonder` command that uses the configuration file and the daemon in `directory`.
fn command(directory: &TempDir, arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_yonder"));
    command
        .args(arguments)
        .env("APPDATA", directory.path())
        .env("LOCALAPPDATA", directory.path().join("state"))
        .env("XDG_STATE_HOME", directory.path().join("state"))
        .env("XDG_CONFIG_HOME", directory.path());
    command
}

fn run(directory: &TempDir, arguments: &[&str]) -> Output {
    command(directory, arguments).output().unwrap()
}

/// Returns a directory with a configuration file that holds `text`.
fn configured(text: &str) -> TempDir {
    let directory = tempfile::tempdir().unwrap();
    let yonder = directory.path().join("yonder");
    fs::create_dir(&yonder).unwrap();
    fs::write(yonder.join("config.toml"), text).unwrap();
    directory
}

fn json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| panic!("{error} in {output:?}"))
}

const DEVBOX: &str = "[servers.devbox]\ndestination = \"user@devbox\"\nroot = \"/srv/yonder\"\n";

mod output {
    use super::*;

    #[test]
    fn lists_servers_as_json() {
        let output = run(&configured(DEVBOX), &["server", "list", "--json"]);
        let expected = serde_json::json!({
            "schema": 1,
            "servers": [{
                "name": "devbox",
                "destination": "user@devbox",
                "root": "/srv/yonder",
                "remote_command": "yonder",
            }],
        });
        assert_eq!(json(&output), expected);
        assert_eq!(output.status.code(), Some(0));
    }

    #[test]
    fn lists_servers_as_a_table() {
        let output = run(&configured(DEVBOX), &["server", "list"]);
        let expected = "NAME    DESTINATION  DATA ROOT\n\
                        devbox  user@devbox  /srv/yonder\n";
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
    }

    #[test]
    fn removes_a_server() {
        let directory = configured(DEVBOX);
        let output = run(&directory, &["server", "remove", "devbox", "--json"]);
        assert_eq!(json(&output)["removed"], "devbox");
        let list = run(&directory, &["server", "list", "--json"]);
        assert_eq!(json(&list)["servers"], Value::Array(Vec::new()));
    }
}

mod errors {
    use super::*;

    #[track_caller]
    fn expect(config: &str, arguments: &[&str], code: &str, exit_code: i32) {
        let directory = configured(config);
        let output = run(&directory, &[arguments, &["--json"]].concat());
        let error = &json(&output)["error"];
        assert_eq!(error["code"], code);
        assert_eq!(output.status.code(), Some(exit_code));

        // Standard error has the same message as text.
        let text = String::from_utf8(output.stderr).unwrap();
        let message = error["message"].as_str().unwrap();
        assert!(text.starts_with(&format!("error: {message}")), "{text}");
    }

    #[test]
    fn reports_an_unknown_server() {
        let check = ["server", "check", "buildbox"];
        expect(DEVBOX, &check, "server-not-found", 3);
    }

    #[test]
    fn reports_a_name_that_is_taken() {
        let add = ["server", "add", "devbox", "user@other"];
        expect(DEVBOX, &add, "server-exists", 2);
    }

    #[test]
    fn reports_wrong_arguments() {
        let add = ["server", "add", "devbox"];
        expect("", &add, "usage", 2);
    }

    /// Nobody may accept by accident that a sync copies what its `.yonderignore` left out.
    #[test]
    fn reports_a_missing_ignore_file_accepted_for_other_than_one_sync() {
        for names in [&[][..], &["--all"], &["one", "two"]] {
            let flush = [&["flush", "--without-ignore-file"], names].concat();
            expect("", &flush, "usage", 2);
        }
    }

    /// Standard output of `yonder exec` belongs to the program.
    #[test]
    fn prints_wrong_arguments_of_exec_on_standard_error() {
        for exec in [
            ["--json", "exec", "my-project"],
            ["exec", "--json", "my-project"],
        ] {
            let output = run(&configured(DEVBOX), &exec);
            assert_eq!(output.stdout, b"");
            assert_eq!(output.status.code(), Some(2));
            let errors = String::from_utf8(output.stderr).unwrap();
            let last: Value = serde_json::from_str(errors.lines().last().unwrap()).unwrap();
            assert_eq!(last["error"]["code"], "usage");
        }
    }

    /// They have not left this machine, as with any other mistake in the arguments.
    #[test]
    fn refuses_arguments_of_a_program_that_nobody_can_send() {
        #[cfg(unix)]
        let arguments = vec!["a".repeat(70_000); 2];
        #[cfg(windows)]
        let arguments: [std::ffi::OsString; 1] =
            [std::os::windows::ffi::OsStringExt::from_wide(&[0xd800])];
        let exec = ["exec", "my-project", "--server", "devbox", "--", "echo"];
        let output = command(&configured(DEVBOX), &exec).args(arguments).output();
        let output = output.unwrap();
        assert_eq!(output.stdout, b"");
        assert_eq!(output.status.code(), Some(2), "{output:?}");
    }

    #[test]
    fn refuses_a_command_that_nobody_can_run() {
        let exec = ["exec", "my-project", "--server", "devbox", "--"];
        // This is too long by so little that a reader that forgets the byte order mark stops before the last line.
        let long = ["\u{feff}ls", &"\r\n".repeat(130_046), "exit 17"].concat();
        for (arguments, input, expected) in [
            (&exec[..4], " \r\n", "the command is empty"),
            (&exec[..4], &long, "longer than 127 KiB"),
            // The input may be meant for something else.
            (&exec, "echo ran", "no program after `--`"),
        ] {
            let directory = configured(DEVBOX);
            let file = directory.path().join("input");
            fs::write(&file, input).unwrap();
            let mut command = command(&directory, arguments);
            command.stdin(fs::File::open(file).unwrap());
            let output = command.output().unwrap();
            let errors = String::from_utf8(output.stderr).unwrap();
            assert!(errors.contains(expected), "{errors}");
            assert_eq!(output.status.code(), Some(2));
        }
    }

    /// The option belongs to the program after `--`.
    #[test]
    fn prints_no_json_when_only_the_program_has_the_option() {
        let exec = ["exec", "my-project", "--", "cargo", "--json"];
        let output = run(&configured(DEVBOX), &exec);
        assert_eq!(output.stdout, b"");
        let errors = String::from_utf8(output.stderr).unwrap();
        assert!(errors.contains("--server"), "{errors}");
        assert!(!errors.contains(r#""schema""#), "{errors}");
        assert_eq!(output.status.code(), Some(2));
    }

    #[test]
    fn reports_a_configuration_file_that_is_not_valid() {
        expect("servers = 1", &["server", "list"], "config-invalid", 2);
    }

    #[cfg(not(has_server))]
    #[test]
    fn reports_that_no_server_runs_on_this_system() {
        let serve = ["serve", "--stdio", "--root", "~/yonder"];
        expect("", &serve, "serve-unsupported", 1);
    }

    /// macOS has only names that are valid Unicode.
    #[cfg(all(has_server, target_os = "linux"))]
    #[test]
    fn refuses_a_data_root_above_a_home_directory_that_is_not_unicode() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let directory = tempfile::tempdir().unwrap();
        let home = directory.path().join(OsStr::from_bytes(b"\xff"));
        fs::create_dir(&home).unwrap();
        let root = directory.path().to_str().unwrap();
        let output = command(&directory, &["serve", "--stdio", "--root", root])
            .env("HOME", home)
            .output()
            .unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.contains("contains the home directory"), "{text}");
    }

    #[test]
    fn reports_an_ssh_program_that_does_not_exist() {
        let config = format!("ssh = 'no-such-ssh'\n{DEVBOX}");
        let check = ["server", "check", "devbox"];
        expect(&config, &check, "server-unreachable", 4);
    }

    #[test]
    fn does_not_look_for_ssh_in_the_current_directory() {
        let directory = configured(&format!("ssh = 'client'\n{DEVBOX}"));
        let program = format!("client{}", std::env::consts::EXE_SUFFIX);
        fs::copy(env!("CARGO_BIN_EXE_yonder"), directory.path().join(program)).unwrap();
        let output = command(&directory, &["server", "check", "devbox"])
            .current_dir(directory.path())
            .output()
            .unwrap();
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(
            text.starts_with("error: could not start `client`"),
            "{text}"
        );
    }
}
