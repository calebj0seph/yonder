//! Tests of access rules and job objects, which only Windows has.

use std::{
    ffi::OsString,
    io::Write,
    os::windows::{ffi::OsStringExt, io::AsRawHandle, process::CommandExt},
};

use win32job::{ExtendedLimitInfo, Job};
use winsafe::{
    DisabPriv, HACCESSTOKEN, HPROCESS, LUID, LUID_AND_ATTRIBUTES, LookupPrivilegeValue,
    TOKEN_PRIVILEGES, TokenInfo, co,
};

use super::*;

fn icacls(path: &Path, arguments: &[&str]) -> String {
    let output = Command::new("icacls")
        .arg(path)
        .args(arguments)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Returns the sorted security identifiers (SIDs) present in `path`'s access rules.
fn accounts(path: &Path) -> Vec<String> {
    let directory = tempfile::tempdir().unwrap();
    let saved = directory.path().join("rules");
    icacls(path, &["/save", saved.to_str().unwrap()]);

    let bytes = fs::read(saved).unwrap();
    let units: Vec<_> = bytes
        .as_chunks()
        .0
        .iter()
        .map(|unit| u16::from_le_bytes(*unit))
        .collect();
    let rules = String::from_utf16(&units).unwrap();

    let mut accounts: Vec<_> = rules
        .split(')')
        .filter_map(|rule| rule.rsplit_once(";;;"))
        .map(|(_, account)| account.to_owned())
        .collect();
    accounts.sort_unstable();
    accounts
}

/// `S-1-5-32-545` is the `Users` group, and `OW` represents whoever owns the file, who could otherwise
/// change its access rules.
#[test]
fn takes_access_from_another_account_that_had_it() {
    let user = User::new();
    icacls(user.0.path(), &["/grant", "*S-1-5-32-545:(OI)(CI)R"]);

    let directory = user.state_directory();
    let files = ["daemon.json", "daemon.log"].map(|file| directory.join(file));
    fs::create_dir(&directory).unwrap();
    icacls(&directory, &["/grant", "*S-1-5-32-545:(OI)(CI)F"]);

    for file in &files {
        fs::write(file, "").unwrap();
        icacls(file, &["/grant", "*S-1-5-32-545:F"]);
    }

    user.start("start");

    // `PATH` may contain a different `whoami`, such as the one shipped with Git for Windows.
    let windows = PathBuf::from(std::env::var_os("SystemRoot").unwrap());
    let output = Command::new(windows.join(r"System32\whoami.exe"))
        .args(["/user", "/fo", "csv", "/nh"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    let us = text.trim().trim_matches('"').rsplit('"').next().unwrap();

    // Windows writes the built-in administrator, whose SID ends in 500, as `LA`.
    let us = if us.ends_with("-500") { "LA" } else { us };
    let mut expected = ["OW", us];
    expected.sort_unstable();

    for path in files.iter().chain([&directory]) {
        assert_eq!(accounts(path), expected, "{}", path.display());
    }
}

/// Git Bash and WMI enable privileges of the user for the programs that they start. Windows lets every user
/// pass through directories that they cannot list, and only this privilege stays enabled.
#[test]
fn disables_the_privileges_of_the_user() {
    let class = co::TOKEN_INFORMATION_CLASS::Privileges;
    let enabled = |token: &HACCESSTOKEN| -> Vec<LUID> {
        let TokenInfo::Privileges(all) = token.GetTokenInformation(class).unwrap() else {
            unreachable!("the information has the requested class");
        };
        all.Privileges()
            .iter()
            .filter(|privilege| privilege.Attributes.has(co::SE_PRIV_ATTR::ENABLED))
            .map(|privilege| privilege.Luid)
            .collect()
    };

    let rights = co::TOKEN::QUERY | co::TOKEN::ADJUST_PRIVILEGES;
    let ours = HPROCESS::GetCurrentProcess()
        .OpenProcessToken(rights)
        .unwrap();
    let TokenInfo::Privileges(all) = ours.GetTokenInformation(class).unwrap() else {
        unreachable!("the information has the requested class");
    };
    let all: Vec<_> = all
        .Privileges()
        .iter()
        .map(|privilege| LUID_AND_ATTRIBUTES::new(privilege.Luid, co::SE_PRIV_ATTR::ENABLED))
        .collect();
    let all_enabled = TOKEN_PRIVILEGES::new(&all).unwrap();
    ours.AdjustTokenPrivileges(DisabPriv::Privs(&all_enabled))
        .unwrap();
    assert_eq!(enabled(&ours).len(), all.len());

    let user = User::new();
    let mut command = user.command(&["run"]);
    let mut daemon = command.stderr(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(daemon.stderr.take().unwrap()).lines();
    let line = lines.next().unwrap().unwrap();
    assert!(line.contains("started"), "{line}");

    let process =
        HPROCESS::OpenProcess(co::PROCESS::QUERY_LIMITED_INFORMATION, false, daemon.id()).unwrap();
    let theirs = process.OpenProcessToken(co::TOKEN::QUERY).unwrap();
    let pass_through = LookupPrivilegeValue(None, co::SE_PRIV::CHANGE_NOTIFY_NAME).unwrap();
    assert_eq!(enabled(&theirs), [pass_through]);

    user.run("stop");
    daemon.wait().unwrap();
}

#[test]
fn starts_from_a_path_that_is_not_valid_unicode() {
    let user = User::new();
    // Half of a surrogate pair.
    let directory = user.0.path().join(OsString::from_wide(&[0xD800]));
    fs::create_dir(&directory).unwrap();
    let program = directory.join("yonder.exe");
    fs::copy(env!("CARGO_BIN_EXE_yonder"), &program).unwrap();

    let output = user
        .command_of(&program)
        .args(["daemon", "start", "--json"])
        .output()
        .unwrap();
    assert_eq!(process_id(&result(&output)), user.start("status"));
}

/// Tests running inside a Windows job object, which some parent programs use to terminate all child
/// processes when a command finishes.
mod job {
    use super::*;

    fn shell(user: &User) -> Command {
        user.command_of("cmd".as_ref())
    }

    /// Runs `yonder daemon start --json` in `shell` inside kill-on-close job objects, each inside the one
    /// before, closes the jobs, and returns the command's standard error output.
    fn start_in_jobs(mut shell: Command, limits: &mut [ExtendedLimitInfo]) -> String {
        let jobs: Vec<_> = limits
            .iter_mut()
            .map(|limits| Job::create_with_limit_info(limits.limit_kill_on_job_close()).unwrap())
            .collect();

        // `cmd` waits for a line, so that it is in the jobs before it starts `yonder`.
        let mut shell = shell
            .args(["/d", "/c"])
            .raw_arg(r#"set /p line= & "%YONDER%" daemon start --json"#)
            .env("YONDER", env!("CARGO_BIN_EXE_yonder"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        for job in &jobs {
            job.assign_process(shell.as_raw_handle() as isize).unwrap();
        }
        shell.stdin.take().unwrap().write_all(b"\r\n").unwrap();
        let output = shell.wait_with_output().unwrap();

        process_id(&result(&output));
        String::from_utf8(output.stderr).unwrap()
    }

    /// The daemon uses the user's state directory only if it gets the environment of the command.
    #[test]
    fn starts_the_daemon_outside_a_job() {
        let user = User::new();
        let errors = start_in_jobs(shell(&user), &mut [ExtendedLimitInfo::new()]);
        assert_eq!(errors, "");
        assert_eq!(user.run("status").1["running"], true);
    }

    /// A process can leave the inner job, but Windows keeps it in the outer one without an error.
    #[test]
    fn starts_the_daemon_outside_nested_jobs() {
        let user = User::new();
        let mut limits = [ExtendedLimitInfo::new(), ExtendedLimitInfo::new()];
        limits[1].limit_breakaway_ok();
        assert_eq!(start_in_jobs(shell(&user), &mut limits), "");
        assert_eq!(user.run("status").1["running"], true);
    }

    #[test]
    fn warns_when_the_daemon_has_to_stay_in_the_job() {
        let user = User::new();
        let mut shell = shell(&user);
        // Half of a surrogate pair, which Yonder cannot pass to WMI.
        shell.env("UNPAIRED", OsString::from_wide(&[0xD800]));

        let errors = start_in_jobs(shell, &mut [ExtendedLimitInfo::new()]);
        let warning: Value = serde_json::from_str(&errors).unwrap();
        assert_eq!(warning["warning"]["code"], "daemon-can-end");

        // Closing the job terminated the daemon too, so the next command starts a new one.
        assert_eq!(user.run("status").1["running"], false);
        assert_eq!(user.run("start").1["running"], true);
    }
}
