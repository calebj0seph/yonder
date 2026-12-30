use std::fs;

use super::*;
use crate::test_directory::{TestDirectory, open};

mod git;

/// Returns a synced directory whose `.yonderignore` has this content.
fn root(content: impl AsRef<[u8]>) -> TestDirectory {
    let root = TestDirectory::new();
    fs::write(root.path().join(IGNORE_FILE), content).unwrap();
    root
}

fn parse(content: impl AsRef<[u8]>) -> Result<Patterns, IgnoreFileError> {
    Patterns::parse(content.as_ref())
}

/// Returns whether `patterns` excludes `path` or any of its parent directories, matching a top-down scan.
/// As in git, no later negation pattern re-includes a file inside an excluded directory.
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

    /// macOS treats composed and decomposed Unicode forms as the same name, so a pattern can use a
    /// different form than the name on disk.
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

    #[cfg(windows)]
    #[test]
    fn apply_to_paths_with_the_separator_of_windows() {
        let patterns = parse("a/b\nc/*.log\n").unwrap();
        assert!(patterns.leaves_out_entry(r"a\b".as_ref(), false));
        assert!(patterns.leaves_out_entry(r"c\d.log".as_ref(), false));
    }

    #[cfg(unix)]
    #[test]
    fn apply_to_names_that_are_not_valid_unicode() {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

        let patterns = parse("*.log\na?b\nd/[!a]\n").unwrap();
        let leaves_out = |path| patterns.leaves_out_entry(OsStr::from_bytes(path).as_ref(), false);

        for path in [&b"x/\xff.log"[..], b"a\xffb", b"d/\xff"] {
            assert!(leaves_out(path), "{path:?}");
        }
        assert!(!leaves_out(b"a\xff\xffb"));
    }

    #[test]
    fn can_come_from_a_windows_editor() {
        expect("\u{feff}first\r\nsecond\r\n", "first", "third");
        expect("\u{feff}first\r\nsecond\r\n", "second", "third");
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

    /// A symlink `.yonderignore` could come from someone else and point to an endless device.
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
        assert!(error.contains("`b-a`"), "{error}");
    }

    #[test]
    fn can_have_very_many_names() {
        let names: String = (0..80_000).map(|name| format!("{name}\n")).collect();
        let patterns = parse(names).unwrap();
        assert!(leaves_out(&patterns, "a/79999", false));
        assert!(!leaves_out(&patterns, "a/80000", false));
    }

    /// `.yonderignore` can come from someone else, and each wildcard adds matching work for every path.
    #[test]
    fn cannot_have_very_many_wildcards() {
        assert!(parse("?".repeat(10_000)).is_ok());

        let error = parse("?".repeat(10_001)).err().unwrap();
        assert!(
            matches!(error, IgnoreFileError::TooManyWildcards),
            "{error}"
        );
    }

    #[test]
    fn cannot_have_patterns_that_need_too_much_memory() {
        let error = parse(format!("*{}", "a".repeat(1_000_000))).err().unwrap();
        assert!(matches!(error, IgnoreFileError::TooLong), "{error}");
    }

    /// Git accepts these patterns silently, even though part or all of the pattern matches nothing.
    #[test]
    fn cannot_have_a_pattern_that_misses_what_it_means() {
        use PatternError::*;

        for (pattern, expected) in [
            ("[a", Unclosed),
            ("[]", Unclosed),
            ("[ab/\u{e9}", Unclosed),
            ("[[:alpha:", Unclosed),
            ("[a\\]", Unclosed),
            ("caf[\u{e9}e]", NotAscii),
            ("[e\u{301}]", NotAscii),
            ("[!\u{e9}]", NotAscii),
            ("[a-\u{e9}]", NotAscii),
            // The NFC form of the Kelvin sign is an ordinary ASCII `K`.
            ("[\u{212a}]", NotAscii),
            ("[z-a]", EmptyRange(b'z', b'a')),
            ("[[:letter:]]", UnknownGroup("letter".to_owned())),
            ("a\\", Backslash),
            // The slash at the end only says that the pattern is for directories.
            ("a\\/", Backslash),
        ] {
            let error = parse(format!("target\n{pattern}\n")).err().unwrap();
            let IgnoreFileError::Pattern { line: 2, error } = error else {
                panic!("{error}");
            };

            assert_eq!(error, expected, "{pattern}");
        }

        for pattern in ["# [a", "\\[\u{e9}]", "[a]\u{e9}", "\u{e9}?"] {
            assert!(parse(pattern).is_ok(), "{pattern}");
        }
    }

    /// Redirected output of old Windows shells has this encoding.
    #[test]
    fn cannot_be_utf_16() {
        for content in [&b"\xff\xfet\0a\0"[..], b"t\0a\0"] {
            let error = parse(content).err().unwrap();
            assert!(matches!(error, IgnoreFileError::Encoding));
        }
    }
}
