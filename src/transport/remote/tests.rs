use super::*;

fn root(path: &str) -> Result<DataRoot, InvalidRemotePath> {
    DataRoot::try_from(path.to_owned())
}

mod arguments {
    use super::*;

    #[test]
    fn starts_the_server_without_asking_the_user() {
        let ssh = SshCommand::serve(
            &SshProgram::default(),
            &Destination::try_from("user@devbox".to_owned()).unwrap(),
            &RemoteCommand::default(),
            &root("~/my projects").unwrap(),
        );

        let expected = "-T -o LogLevel=INFO -o ForwardAgent=no -o ForwardX11=no \
             -o ClearAllForwardings=yes -o RemoteCommand=none -o PermitLocalCommand=no \
             -o ControlMaster=no -o BatchMode=yes -o Compression=no -- user@devbox";
        let (remote, local) = ssh.arguments.split_last().unwrap();
        assert_eq!(local.join(" "), expected);
        assert_eq!(remote, r"yonder serve --stdio --root ~/my\ projects");
    }

    /// `ssh` uses the first value of an option.
    #[test]
    fn begin_with_the_option_against_a_shared_connection() {
        let ssh = SshCommand {
            program: "ssh".into(),
            arguments: ["-o", "ControlPath=shared", "devbox"]
                .map(str::to_owned)
                .to_vec(),
        };
        assert_eq!(
            ssh.without_sharing().arguments.join(" "),
            "-o ControlPath=none -o ControlPath=shared devbox"
        );
    }

    #[test]
    fn starts_the_helper_with_nothing_but_the_data_root() {
        let ssh = SshCommand::exec_helper(
            &SshProgram::default(),
            &Destination::try_from("user@devbox".to_owned()).unwrap(),
            &RemoteCommand::default(),
            &root("~/$(id); x").unwrap(),
        );

        let remote = ssh.arguments.last().unwrap();
        assert_eq!(remote, r"yonder exec-helper --root ~/\$\(id\)\;\ x");
    }
}

mod quoting {
    use super::*;

    #[test]
    fn leaves_an_ordinary_path_unchanged() {
        for path in ["/srv/my-project_1.0", "~/yonder", "yonder", "/srv/ü"] {
            assert_eq!(quote(path), path);
        }
    }

    #[test]
    fn escapes_special_characters() {
        assert_eq!(quote(r#"a b'c"d\e$f"#), r#"a\ b\'c\"d\\e\$f"#);
    }

    #[test]
    fn escapes_a_tilde_that_does_not_name_the_users_home_directory() {
        assert_eq!(quote("~root/x"), r"\~root/x");
        assert_eq!(quote("~/a~"), r"~/a\~");
    }
}

mod validation {
    use super::*;

    #[test]
    fn rejects_a_root_that_a_local_shell_expanded() {
        for path in ["C:/Program Files/Git/srv/yonder", r"D:\yonder"] {
            assert_eq!(root(path), Err(InvalidRemotePath::NotAbsolute));
        }
    }

    #[test]
    fn rejects_a_relative_root() {
        for path in ["yonder", "~", "~root/yonder", "./yonder"] {
            assert_eq!(root(path), Err(InvalidRemotePath::NotAbsolute), "{path}");
        }
    }

    #[test]
    fn rejects_a_control_character() {
        assert_eq!(root("/srv/a\nb"), Err(InvalidRemotePath::ControlCharacter));

        let command = RemoteCommand::try_from("yonder\n".to_owned());
        assert_eq!(command, Err(InvalidRemotePath::ControlCharacter));
    }

    #[test]
    fn rejects_an_empty_command() {
        let command = RemoteCommand::try_from(String::new());
        assert_eq!(command, Err(InvalidRemotePath::Empty));
    }
}

mod comparison {
    use super::*;

    fn matches(configured: &str, server_root: &str, home: Option<&str>) -> bool {
        root(configured).unwrap().matches(&ServerDetails {
            root: server_root.to_owned(),
            home: home.map(str::to_owned),
            is_sandboxed: true,
            boot_id: None,
            ignores_case: false,
            pipes: None,
        })
    }

    #[test]
    fn expands_the_home_directory_of_the_servers_user() {
        let home = Some("/home/user");
        assert!(matches("~/yonder", "/home/user/yonder", home));
        assert!(!matches("~/yonder", "/home/other/yonder", home));
    }

    #[test]
    fn ignores_extra_slashes() {
        assert!(matches("/srv//yonder/", "/srv/yonder", None));
    }

    #[test]
    fn finds_no_match_for_a_home_directory_that_the_server_does_not_know() {
        assert!(!matches("~/yonder", "/yonder", None));
    }
}
