use std::fs;

use super::*;
use crate::test_directory::{TestDirectory, open};

/// Returns a synced directory whose `.yonderignore` has this content.
fn root(content: impl AsRef<[u8]>) -> TestDirectory {
    let root = TestDirectory::new();
    fs::write(root.path().join(IGNORE_FILE), content).unwrap();
    root
}

fn parse(content: impl AsRef<[u8]>) -> Result<Patterns, IgnoreFileError> {
    Patterns::parse(content.as_ref())
}

/// Whether the patterns leave out a path or a directory that holds it, as a scan finds out from the top
/// down. As in git, no later pattern brings back a file in a directory that is left out.
fn leaves_out(patterns: &Patterns, path: &str, is_directory: bool) -> bool {
    let mut ends = path.match_indices('/').map(|(end, _)| end);
    ends.any(|end| patterns.leaves_out_entry(path[..end].as_ref(), true))
        || patterns.leaves_out_entry(path.as_ref(), is_directory)
}

/// Checks which of two files the patterns leave out.
#[track_caller]
fn expect(content: &str, left_out: &str, synced: &str) {
    let patterns = parse(content).unwrap();
    assert!(leaves_out(&patterns, left_out, false), "{left_out}");
    assert!(!leaves_out(&patterns, synced, false), "{synced}");
}

mod patterns {
    use super::*;

    #[test]
    fn leave_out_everything_in_a_directory() {
        expect(".git\n", "nested/.git/objects/a", ".gitignore");
    }

    #[test]
    fn can_apply_to_the_root_only() {
        expect("/target/\n", "target/debug/a", "nested/target/a");
    }

    #[test]
    fn can_bring_back_a_file() {
        expect("*.log\n!keep.log\n", "a.log", "keep.log");
    }

    /// Git has the same rule. The walk never enters the directory, so it would not find the file.
    #[test]
    fn cannot_bring_back_a_file_in_a_directory_that_is_left_out() {
        expect("build\n!build/keep\n", "build/keep", "keep");
    }

    #[test]
    fn tell_upper_case_from_lower_case() {
        expect("build\n", "build/a", "Build/a");
    }

    /// A Mac takes both forms of a name for one, so a pattern can have another form than the name on the disk.
    #[test]
    fn mean_both_forms_of_an_accent() {
        let [composed, decomposed] = ["caf\u{e9}", "cafe\u{301}"];
        for (ours, theirs) in [(composed, decomposed), (decomposed, composed)] {
            expect(ours, theirs, "cafe");
            expect(&format!("{ours}/"), &format!("x/{theirs}/a"), theirs);
            expect(&format!("*\n!{ours}"), "a", theirs);
        }
        expect("\u{e9}", "e\u{301}", "E\u{301}");
        for pattern in ["e\\\u{301}", "\\\u{e9}"] {
            expect(pattern, "e\u{301}", "e");
            expect(pattern, "\u{e9}", "e");
        }
    }

    #[test]
    fn can_come_from_a_windows_editor() {
        expect("\u{feff}first\r\nsecond\r\n", "first", "third");
        expect("\u{feff}first\r\nsecond\r\n", "second", "third");
    }
}

mod git {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };

    use super::*;

    /// The content of an ignore file, and paths of which some are left out. Those of directories end
    /// with `/`.
    const CASES: &[(&str, &[&str])] = &[
        ("*.{js,ts}", &["a.js", "a.ts", "a.{js,ts}"]),
        (
            ".env.*\n!.env.{prod,stage}",
            &[".env.prod", ".env.{prod,stage}"],
        ),
        ("{a}\nb}\n{c", &["a", "{a}", "b", "b}", "c", "{c"]),
        ("\\{a\\}", &["a", "{a}"]),
        ("[{]a[}]", &["a", "{a}"]),
        ("[!!]{b,c}[d]", &["abd", "a{b,c}d"]),
        ("[a]{b,c}", &["ab", "ac", "a{b,c}"]),
        ("a", &["a", "b", "x/a", "a/x"]),
        ("/a", &["a", "x/a"]),
        ("a/", &["a", "x/a/", "y/a/z"]),
        ("a/b", &["a/b", "x/a/b"]),
        ("*", &["a", ".a", "x/a"]),
        ("*\n!*/\n!*.rs", &["a", "a.rs", "x/a.rs", "x/b"]),
        ("a/*\n!a/b", &["a/b", "a/c"]),
        ("a\n!a/b", &["a/b", "b"]),
        ("**/a", &["a", "x/a", "x/y/a"]),
        ("a/**", &["a/", "x/a/b"]),
        ("/a/**", &["a/b", "a/c/d", "x/a/b"]),
        ("a/**/b", &["a/b", "a/x/b", "a/x/y/b", "ab"]),
        ("a**b", &["ab", "axb", "a/b"]),
        ("a*b", &["ab", "axb", "a/b"]),
        ("a?b", &["ab", "axb", "a/b"]),
        ("[a-c]x", &["ax", "dx"]),
        ("[!a-c]x\n[^d]y", &["ax", "dx", "cy", "dy"]),
        ("[[:digit:]]", &["1", "a"]),
        ("# a\n\\#b\n\\!c", &["# a", "a", "#b", "!c"]),
        ("a  \n b\r\nc\\ ", &["a", " b", "b", "c", "c "]),
        ("A", &["a", "b"]),
    ];

    /// Returns the paths that git leaves out. Each case has a directory with its own ignore file.
    fn left_out_by_git(cases: &[(&str, &[&str])]) -> Vec<String> {
        let repository = TestDirectory::new();
        let mut input = Vec::new();
        for (number, (patterns, paths)) in cases.iter().enumerate() {
            let root = repository.path().join(number.to_string());
            fs::create_dir(&root).unwrap();
            fs::write(root.join(".gitignore"), patterns).unwrap();
            for path in *paths {
                // Git looks at the disk to find out what is a directory.
                if path.ends_with('/') {
                    fs::create_dir_all(root.join(path)).unwrap();
                }
                input.extend(format!("{number}/{}\0", path.trim_end_matches('/')).bytes());
            }
        }
        let git = |arguments: &[&str]| {
            let mut command = Command::new("git");
            command
                .args(["-c", "core.ignoreCase=false", "-c", "core.excludesFile="])
                .args(arguments)
                .current_dir(repository.path())
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", repository.path().join("none"))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped());
            command.spawn().unwrap()
        };
        assert!(git(&["init", "-q"]).wait().unwrap().success());
        let mut check = git(&["check-ignore", "--no-index", "-z", "--stdin"]);
        let mut stdin = check.stdin.take().unwrap();
        let written = std::thread::spawn(move || stdin.write_all(&input));
        let output = check.wait_with_output().unwrap();
        written.join().unwrap().unwrap();
        assert!(output.status.success(), "{output:?}");
        let output = String::from_utf8(output.stdout).unwrap();
        output.split_terminator('\0').map(str::to_owned).collect()
    }

    fn left_out_by_us(cases: &[(&str, &[&str])]) -> Vec<String> {
        let mut left_out = Vec::new();
        for (number, (content, paths)) in cases.iter().enumerate() {
            let patterns = parse(content).unwrap();
            for path in *paths {
                let (name, is_directory) = match path.strip_suffix('/') {
                    Some(name) => (name, true),
                    None => (*path, false),
                };
                if leaves_out(&patterns, name, is_directory) {
                    left_out.push(format!("{number}/{}", path.trim_end_matches('/')));
                }
            }
        }
        left_out
    }

    #[test]
    fn leaves_out_the_same_paths() {
        assert_eq!(left_out_by_us(CASES), left_out_by_git(CASES));
    }
}

mod file {
    use super::*;

    #[test]
    fn can_have_one_mebibyte() {
        let read = |size| {
            read(&open(root("#".repeat(size)).path()), || {
                Ok::<_, IgnoreFileError>(())
            })
        };
        assert!(read(1024 * 1024).is_ok());
        let error = read(1024 * 1024 + 1).unwrap_err();
        assert!(matches!(error, IgnoreFileError::TooLarge), "{error}");
    }

    /// Someone else can have written the link, and it could lead to an endless device.
    #[cfg(unix)]
    #[test]
    fn cannot_be_a_link() {
        let root = TestDirectory::new();
        fs::write(root.path().join("patterns"), "target\n").unwrap();
        std::os::unix::fs::symlink("patterns", root.path().join(IGNORE_FILE)).unwrap();
        let error = read(&open(root.path()), || Ok::<_, IgnoreFileError>(())).unwrap_err();
        assert!(matches!(error, IgnoreFileError::Link), "{error}");
    }

    /// Opening a named pipe usually waits for a writer.
    #[cfg(unix)]
    #[test]
    fn cannot_be_a_named_pipe() {
        let root = TestDirectory::new();
        let path = root.path().join(IGNORE_FILE);
        let made = std::process::Command::new("mkfifo").arg(path).status();
        assert!(made.unwrap().success());
        let error = read(&open(root.path()), || Ok::<_, IgnoreFileError>(())).unwrap_err();
        assert!(matches!(error, IgnoreFileError::NotAFile), "{error}");
    }

    #[test]
    fn can_be_missing() {
        let root = TestDirectory::new();
        assert!(
            read(&open(root.path()), || Ok::<_, IgnoreFileError>(()))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn names_the_line_of_a_wrong_pattern() {
        let error = parse("target\n[b-a]\n").err().unwrap().to_string();
        assert!(error.starts_with("line 2: "), "{error}");
        assert!(error.contains("[b-a]"), "{error}");
    }

    /// Someone else can have written the file. It took 20 seconds when each bracket caused a search for
    /// its end.
    #[test]
    fn is_refused_quickly_when_no_class_has_an_end() {
        let started = std::time::Instant::now();
        assert!(parse("[".repeat(1024 * 1024)).is_err());
        assert!(parse("[[:".to_owned() + &"[:".repeat(512 * 1024 - 2)).is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    /// The `ignore` crate reads these in another way than git, and could copy a file that the user wants
    /// to leave out.
    #[test]
    fn cannot_have_a_backslash_that_git_reads_in_another_way() {
        for pattern in [
            r"secrets[\-_.]*",
            r"[!\]]",
            r"file[[:alnum:]\-_].txt",
            r"**\.env",
            r"a/**\b",
        ] {
            let error = parse(format!("target\n{pattern}\n")).err().unwrap();
            assert!(
                matches!(error, IgnoreFileError::Backslash { line: 2 }),
                "{error}"
            );
        }
        for pattern in [
            r"# [\a]", r"\[a]", r"a\*b", r"\**", r"[a]\[", "**/a", r"\\[a]",
        ] {
            assert!(parse(pattern).is_ok(), "{pattern}");
        }
    }

    /// A class matches one byte, as in git, and such a character has more.
    #[test]
    fn cannot_have_a_class_with_a_character_outside_of_ascii() {
        for pattern in [
            "caf[\u{e9}e]",
            "[e\u{301}]",
            "[!\u{e9}]",
            "[a-\u{e9}]",
            // The composed form of this sign is an ordinary `K`.
            "[\u{212a}]",
            // The name of a group of characters has no end here, so all of this is a class.
            "[[:\u{e9}:]",
        ] {
            let error = parse(format!("target\n{pattern}\n")).err().unwrap();
            assert!(
                matches!(error, IgnoreFileError::NotAscii { line: 2 }),
                "{error}"
            );
        }
        for pattern in ["# [\u{e9}]", "\\[\u{e9}]", "[a]\u{e9}", "\u{e9}?"] {
            assert!(parse(pattern).is_ok(), "{pattern}");
        }
        let error = parse("[ab/\u{e9}").err().unwrap();
        assert!(matches!(error, IgnoreFileError::Pattern { .. }), "{error}");
    }

    /// Redirected output of old Windows shells has this encoding.
    #[test]
    fn cannot_be_utf_16() {
        let error = parse(b"\xff\xfet\0a\0").err().unwrap();
        assert!(matches!(error, IgnoreFileError::Encoding));
    }
}
