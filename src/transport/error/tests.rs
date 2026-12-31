use super::*;

fn diagnose_text(exit_code: i32, output: &str) -> ConnectError {
    diagnose(
        Ending::Closed {
            exit_code: Some(exit_code),
        },
        SshOutput(output.to_owned()),
    )
}

mod diagnosis {
    use super::*;

    #[test]
    fn reports_a_refused_login() {
        for output in [
            "user@devbox: Permission denied (publickey,password).\r\n",
            "Received disconnect from 203.0.113.5 port 22:2: Too many authentication failures\r\n\
             Disconnected from 203.0.113.5 port 22\r\n",
            "user@jump: Permission denied (publickey).\r\n\
             Connection closed by UNKNOWN port 65535\r\n",
        ] {
            let error = diagnose_text(255, output);
            assert!(matches!(error, ConnectError::LoginFailed(_)), "{error}");
        }
    }

    #[test]
    fn does_not_mistake_a_missing_file_permission_for_a_refused_login() {
        let error = diagnose_text(126, "bash: line 1: /opt/yonder: Permission denied\n");
        assert!(matches!(error, ConnectError::Closed(_)), "{error}");
    }

    #[test]
    fn reports_a_changed_host_key() {
        let output = "@    WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED!     @\r\n\
             Host key verification failed.\r\n";
        let error = diagnose_text(255, output);
        assert!(matches!(error, ConnectError::ChangedHostKey(_)), "{error}");
    }

    #[test]
    fn reports_a_refused_login_without_an_exit_code() {
        let output = "user@devbox: Permission denied (publickey).\r\n";
        for ending in [Ending::Closed { exit_code: None }, Ending::TimedOut] {
            let error = diagnose(ending, SshOutput(output.to_owned()));
            assert!(matches!(error, ConnectError::LoginFailed(_)), "{error}");
        }
    }

    #[test]
    fn reports_a_connection_without_a_known_cause() {
        let output = "ssh: Could not resolve hostname devbox: Name or service not known\r\n";
        let error = diagnose_text(255, output);
        assert!(matches!(error, ConnectError::Closed(_)), "{error}");
        assert_eq!(error.code(), "server-unreachable");
        assert!(error.to_string().contains("Could not resolve hostname"));
    }
}

/// The refusal itself names the requirement of the server's system, which the client does not know.
#[test]
fn hint_for_a_refused_sandbox_fits_every_system() {
    let refusal = Refusal::SandboxUnavailable("reason".to_owned());
    let hint = ConnectError::Refused(refusal).hint(&"devbox".to_owned().try_into().unwrap());

    assert!(hint.contains("--no-sandbox"), "{hint}");
    for system in ["Linux", "kernel", "Landlock"] {
        assert!(!hint.contains(system), "{hint}");
    }
}

/// The user may paste a command from a hint, and a compromised server chooses the path that it reports.
#[test]
fn hint_for_another_data_root_leaves_out_the_path_from_the_server() {
    let error = ConnectError::RootMismatch {
        configured: "~/yonder".to_owned().try_into().unwrap(),
        actual: "/srv/$(touch started)".to_owned(),
    };

    let hint = error.hint(&"devbox".to_owned().try_into().unwrap());
    assert!(!hint.contains("touch started"), "{hint}");
}
