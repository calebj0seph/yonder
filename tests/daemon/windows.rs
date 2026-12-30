//! Tests of access rules and job objects, which only Windows has.

use std::{
    ffi::OsString,
    io::Write,
    os::windows::{ffi::OsStringExt, io::AsRawHandle, process::CommandExt},
};

use win32job::{ExtendedLimitInfo, Job};
use winsafe::{
    DisabPriv, HACCESSTOKEN, HPROCESS, LUID_AND_ATTRIBUTES, LookupPrivilegeValue, TOKEN_PRIVILEGES,
    TokenInfo, co,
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

/// Git Bash enables these privileges for administrators, and Windows then ignores access rules and read locks.
#[test]
fn disables_the_backup_privileges() {
    let ids = [co::SE_PRIV::BACKUP_NAME, co::SE_PRIV::RESTORE_NAME]
        .map(|name| LookupPrivilegeValue(None, name).unwrap());
    // Returns whether each of these privileges that the process has is enabled.
    let are_enabled = |token: &HACCESSTOKEN| -> Vec<bool> {
        let class = co::TOKEN_INFORMATION_CLASS::Privileges;
        let TokenInfo::Privileges(all) = token.GetTokenInformation(class).unwrap() else {
            unreachable!("the information has the requested class");
        };
        all.Privileges()
            .iter()
            .filter(|privilege| ids.contains(&privilege.Luid))
            .map(|privilege| privilege.Attributes.has(co::SE_PRIV_ATTR::ENABLED))
            .collect()
    };

    let rights = co::TOKEN::QUERY | co::TOKEN::ADJUST_PRIVILEGES;
    let ours = HPROCESS::GetCurrentProcess()
        .OpenProcessToken(rights)
        .unwrap();
    let count = are_enabled(&ours).len();
    if count == 0 {
        eprintln!("not tested, because only an administrator has these privileges");
        return;
    }

    let enabled = ids.map(|id| LUID_AND_ATTRIBUTES::new(id, co::SE_PRIV_ATTR::ENABLED));
    let enabled = TOKEN_PRIVILEGES::new(&enabled).unwrap();
    ours.AdjustTokenPrivileges(DisabPriv::Privs(&enabled))
        .unwrap();
    assert_eq!(are_enabled(&ours), vec![true; count]);

    let user = User::new();
    let mut command = user.command(&["run"]);
    let mut daemon = command.stderr(Stdio::piped()).spawn().unwrap();
    let mut lines = BufReader::new(daemon.stderr.take().unwrap()).lines();
    let line = lines.next().unwrap().unwrap();
    assert!(line.contains("started"), "{line}");

    let process =
        HPROCESS::OpenProcess(co::PROCESS::QUERY_LIMITED_INFORMATION, false, daemon.id()).unwrap();
    let theirs = process.OpenProcessToken(co::TOKEN::QUERY).unwrap();
    assert_eq!(are_enabled(&theirs), vec![false; count]);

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

    /// Runs `yonder daemon start --json` inside a kill-on-close job object, closes the job, and returns the
    /// command's standard error output.
    fn start_in_job(user: &User, limits: &mut ExtendedLimitInfo) -> String {
        let job = Job::create_with_limit_info(limits.limit_kill_on_job_close()).unwrap();

        // `cmd` waits for a line, so that it is in the job before it starts `yonder`.
        let mut shell = user
            .command_of("cmd".as_ref())
            .args(["/d", "/c"])
            .raw_arg(r#"set /p line= & "%YONDER%" daemon start --json"#)
            .env("YONDER", env!("CARGO_BIN_EXE_yonder"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        job.assign_process(shell.as_raw_handle() as isize).unwrap();
        shell.stdin.take().unwrap().write_all(b"\r\n").unwrap();
        let output = shell.wait_with_output().unwrap();

        process_id(&result(&output));
        String::from_utf8(output.stderr).unwrap()
    }

    #[test]
    fn leaves_a_job_that_allows_it() {
        let user = User::new();
        let errors = start_in_job(&user, ExtendedLimitInfo::new().limit_breakaway_ok());
        assert_eq!(errors, "");
        assert_eq!(user.run("status").1["running"], true);
    }

    #[test]
    fn warns_in_a_job_that_the_daemon_cannot_leave() {
        let user = User::new();
        let errors = start_in_job(&user, &mut ExtendedLimitInfo::new());
        let warning: Value = serde_json::from_str(&errors).unwrap();
        assert_eq!(warning["warning"]["code"], "daemon-can-end");

        // Closing the job terminated the daemon too, so the next command starts a new one.
        assert_eq!(user.run("status").1["running"], false);
        assert_eq!(user.run("start").1["running"], true);
    }
}
