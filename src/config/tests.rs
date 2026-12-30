use std::{io::Read, thread};

use super::*;
use crate::{error::CliError, test_directory::TestDirectory};

/// A configuration file in a temporary directory.
struct Fixture {
    _directory: TestDirectory,
    path: PathBuf,
}

impl Fixture {
    fn new(text: &str) -> Self {
        let fixture = Self::without_file();
        fs::create_dir(fixture.path.parent().unwrap()).unwrap();
        fs::write(&fixture.path, text).unwrap();
        fixture
    }

    fn without_file() -> Self {
        let directory = TestDirectory::new();
        Self {
            path: directory.path().join("yonder").join("config.toml"),
            _directory: directory,
        }
    }

    fn text(&self) -> String {
        fs::read_to_string(&self.path).unwrap()
    }
}

fn name(name: &str) -> ServerName {
    ServerName::try_from(name.to_owned()).unwrap()
}

fn server() -> Server {
    Server {
        destination: Destination::try_from("user@devbox".to_owned()).unwrap(),
        root: DataRoot::try_from("~/yonder".to_owned()).unwrap(),
        remote_command: RemoteCommand::default(),
        ssh: None,
        exec_ready: ReadyCount::default(),
        connections: 1,
    }
}

const TWO_SERVERS: &str = r#"# Used for every server.
ssh = "first-ssh"

# The build server.
[servers.devbox]
destination = "devbox"   # an alias
root = "/srv/yonder"

[servers."build.box"]
destination = "user@buildbox"
root = "~/yonder"
ssh = "second-ssh"
"#;

mod loading {
    use super::*;

    #[test]
    fn reads_a_missing_file_as_no_servers() {
        let fixture = Fixture::without_file();
        assert_eq!(Config::load(&fixture.path).unwrap(), Config::default());
    }

    #[test]
    fn rejects_values_that_are_not_valid() {
        for (text, problem) in [
            (
                "[servers.a]\ndestination = \"a\"\nroot = \"/srv\"\nexec_ready = 9",
                "from 0 to 8",
            ),
            (
                "[servers.a]\ndestination = \"a\"\nroot = \"/srv\"\nconnections = 17",
                "from 1 to 16",
            ),
            (
                "[servers.a]\ndestination = \"-V\"\nroot = \"/srv\"",
                "starts with `-`",
            ),
            (
                "[servers.a]\ndestination = \"a\"\nroot = \"srv\"",
                "the data root must start with",
            ),
            (
                "[servers.A]\ndestination = \"a\"\nroot = \"/srv\"",
                "lower-case",
            ),
            (
                "[servers.a]\ndestination = \"a\"\nroot = \"/srv\"\nport = 1",
                "unknown field `port`",
            ),
            ("ssh = './client'", "an absolute path"),
            (
                "[servers.a]\ndestination = \"a\"\nroot = \"/srv\"\nssh = 'tools/client'",
                "an absolute path",
            ),
        ] {
            let fixture = Fixture::new(text);
            let error = Config::load(&fixture.path).unwrap_err();
            assert!(matches!(error, ConfigError::Invalid { .. }));
            assert!(error.to_string().contains(problem), "{error}");
        }
    }

    /// Some editors and shells on Windows save text as UTF-16 by default.
    #[test]
    fn rejects_a_file_in_another_encoding() {
        let fixture = Fixture::new("");
        let utf_16: Vec<_> = TWO_SERVERS
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        fs::write(&fixture.path, [&[0xff, 0xfe], &utf_16[..]].concat()).unwrap();

        let error = Config::load(&fixture.path).unwrap_err();
        assert!(error.to_string().contains("not UTF-8"), "{error}");

        let error = CliError::from(error);
        assert_eq!((&*error.code, error.exit_code), ("config-invalid", 2));
        assert!(error.hint.unwrap().contains("Fix the configuration file"));
    }
}

mod ssh_program {
    use super::*;

    #[test]
    fn prefers_the_servers_own_program() {
        let config = Config::load(&Fixture::new(TWO_SERVERS).path).unwrap();
        let program = |server| config.ssh_program(config.server(&name(server)).unwrap());
        assert_eq!(program("build.box").as_path(), Path::new("second-ssh"));
        assert_eq!(program("devbox").as_path(), Path::new("first-ssh"));
    }

    #[test]
    fn has_a_default() {
        let program = Config::default().ssh_program(&server());
        assert_eq!(program.as_path().file_stem().unwrap(), "ssh");
    }
}

mod adding {
    use super::*;

    #[test]
    fn creates_the_file() {
        let fixture = Fixture::without_file();
        add_server(&fixture.path, &name("devbox"), &server()).unwrap();
        assert_eq!(
            fixture.text(),
            "[servers.devbox]\n\
             destination = \"user@devbox\"\n\
             root = \"~/yonder\"\n\
             remote_command = \"yonder\"\n"
        );
    }

    #[test]
    fn keeps_the_rest_of_the_file() {
        let fixture = Fixture::new(TWO_SERVERS);

        add_server(&fixture.path, &name("new"), &server()).unwrap();
        assert!(fixture.text().starts_with(TWO_SERVERS));
        assert_eq!(
            Config::load(&fixture.path)
                .unwrap()
                .server(&name("new"))
                .unwrap(),
            &server()
        );
    }

    #[test]
    fn refuses_a_name_that_exists() {
        let fixture = Fixture::new(TWO_SERVERS);

        let error = add_server(&fixture.path, &name("devbox"), &server()).unwrap_err();
        assert!(matches!(error, ConfigError::ServerExists(_)));
        assert_eq!(fixture.text(), TWO_SERVERS);
    }

    #[test]
    fn keeps_every_server_that_is_added_at_the_same_time() {
        let fixture = Fixture::without_file();

        thread::scope(|scope| {
            for number in 0..16 {
                let path = &fixture.path;
                scope.spawn(move || add_server(path, &name(&format!("s{number}")), &server()));
            }
        });

        assert_eq!(Config::load(&fixture.path).unwrap().servers.len(), 16);
    }
}

mod replacing_the_file {
    use super::*;

    /// An open file handle from before the edit detects whether the edit overwrote the file in place.
    #[test]
    fn never_writes_to_the_old_file() {
        let fixture = Fixture::new(TWO_SERVERS);
        let mut old = File::open(&fixture.path).unwrap();

        add_server(&fixture.path, &name("new"), &server()).unwrap();
        let mut text = String::new();
        old.read_to_string(&mut text).unwrap();
        assert_eq!(text, TWO_SERVERS);
    }

    #[test]
    fn leaves_the_other_files_in_the_directory_alone() {
        let fixture = Fixture::new(TWO_SERVERS);
        let other = fixture.path.with_file_name("config.toml.new");
        fs::write(&other, "mine").unwrap();

        add_server(&fixture.path, &name("new"), &server()).unwrap();
        assert_eq!(fs::read_to_string(&other).unwrap(), "mine");
    }

    #[cfg(unix)]
    #[test]
    fn keeps_the_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let fixture = Fixture::new(TWO_SERVERS);
        fs::set_permissions(&fixture.path, fs::Permissions::from_mode(0o600)).unwrap();

        add_server(&fixture.path, &name("new"), &server()).unwrap();
        let mode = fs::metadata(&fixture.path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    /// Runs `icacls`, which shows and changes the access rules of a file.
    #[cfg(windows)]
    fn icacls(arguments: &[&str]) -> String {
        let output = std::process::Command::new("icacls")
            .args(arguments)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    #[cfg(windows)]
    #[test]
    fn keeps_the_access_rules() {
        let fixture = Fixture::new(TWO_SERVERS);
        let path = fixture.path.to_str().unwrap();

        // Remove inherited directory rules and leave only full control for whoever owns the file.
        icacls(&[path, "/inheritance:r", "/grant:r", "*S-1-3-4:F"]);
        let before = icacls(&[path]);

        add_server(&fixture.path, &name("new"), &server()).unwrap();
        assert_eq!(icacls(&[path]), before);
    }

    #[cfg(windows)]
    #[test]
    fn leaves_the_old_file_when_it_cannot_keep_the_access_rules() {
        let fixture = Fixture::new(TWO_SERVERS);
        let path = fixture.path.to_str().unwrap();
        icacls(&[path, "/inheritance:r", "/grant:r", "*S-1-3-4:F"]);
        let before = icacls(&[path]);

        // Files created here can be renamed, but whoever owns them cannot change their access rules.
        let directory = fixture.path.parent().unwrap();
        let rule = "*S-1-3-4:(OI)(CI)(WDAC)";
        icacls(&[directory.to_str().unwrap(), "/deny", rule]);

        let error = add_server(&fixture.path, &name("new"), &server()).unwrap_err();
        assert!(matches!(error, ConfigError::Io { .. }), "{error}");
        assert_eq!(icacls(&[path]), before);
        assert_eq!(fs::read_to_string(&fixture.path).unwrap(), TWO_SERVERS);
    }

    #[cfg(unix)]
    #[test]
    fn follows_a_symlink() {
        let fixture = Fixture::new("");
        let target = fixture.path.with_file_name("linked.toml");
        fs::rename(&fixture.path, &target).unwrap();
        std::os::unix::fs::symlink("linked.toml", &fixture.path).unwrap();

        add_server(&fixture.path, &name("new"), &server()).unwrap();
        assert!(fixture.path.is_symlink());
        assert!(
            fs::read_to_string(&target)
                .unwrap()
                .contains("[servers.new]")
        );
    }
}

mod removing {
    use super::*;

    #[test]
    fn keeps_the_rest_of_the_file() {
        let fixture = Fixture::new(TWO_SERVERS);
        remove_server(&fixture.path, &name("build.box")).unwrap();

        let end = TWO_SERVERS.find("\n[servers.\"build.box\"]").unwrap();
        assert_eq!(fixture.text(), TWO_SERVERS[..end]);
    }

    #[test]
    fn keeps_the_comments_at_the_top() {
        const TOP: &str = "# For every machine.\n\n# ssh = \"other-ssh\"\n\n";

        let tables = ["first", "second"].map(|name| {
            format!("[servers.{name}]\ndestination = \"{name}\"\nroot = \"~/yonder\"\n")
        });
        let dotted = ["first", "second"].map(|name| {
            format!("servers.{name}.destination = \"{name}\"\nservers.{name}.root = \"~/yonder\"\n")
        });

        for [first, second] in [tables, dotted] {
            for line_end in ["\n", "\r\n"] {
                let text = format!("{TOP}{first}{second}").replace('\n', line_end);
                for (removed, rest) in [
                    (&["first"][..], &*second),
                    (&["second"], &*first),
                    (&["first", "second"], ""),
                ] {
                    let fixture = Fixture::new(&text);
                    for server in removed {
                        remove_server(&fixture.path, &name(server)).unwrap();
                    }

                    // The parser always writes line feeds.
                    assert_eq!(
                        fixture.text(),
                        format!("{TOP}{rest}"),
                        "{removed:?} of {text:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn keeps_equal_comments_of_two_servers_apart() {
        let [first, second] = ["first", "second"].map(|name| {
            format!(
                "# A server.\n\n[servers.{name}]\ndestination = \"{name}\"\nroot = \"~/yonder\"\n"
            )
        });

        for (removed, rest) in [("first", &second), ("second", &first)] {
            let fixture = Fixture::new(&format!("{first}{second}"));
            remove_server(&fixture.path, &name(removed)).unwrap();
            assert_eq!(fixture.text(), *rest);
        }
    }

    #[test]
    fn reports_an_unknown_name() {
        let fixture = Fixture::without_file();
        let error = remove_server(&fixture.path, &name("devbox")).unwrap_err();
        assert!(matches!(error, ConfigError::ServerNotFound(_)));
        assert!(!fixture.path.exists());
    }
}

mod names {
    use super::*;

    #[test]
    fn accepts_the_documented_characters() {
        for text in ["devbox", "0", "a.b_c-d"] {
            assert_eq!(name(text).as_str(), text);
        }
    }

    #[test]
    fn rejects_other_names() {
        for text in ["", "Devbox", ".a", "-a", "a b", "a/b", "é"] {
            let result = ServerName::try_from(text.to_owned());
            assert_eq!(result, Err(InvalidServerName), "{text:?}");
        }
    }
}
