use std::fs;
#[cfg(target_os = "macos")]
use std::{collections::BTreeSet, fs::File, io::Write};

use cap_std::{ambient_authority, fs::Dir};
#[cfg(target_os = "macos")]
use rustix::io::Errno;
#[cfg(target_os = "macos")]
use unicode_normalization::UnicodeNormalization;

use super::*;
#[cfg(target_os = "macos")]
use crate::sync::path::fold;
use crate::test_directory::TestDirectory;

/// Creates a temporary directory containing files `one` and `two`, each holding its own name.
fn place() -> (Dir, TestDirectory) {
    let directory = TestDirectory::new();
    for name in ["one", "two"] {
        fs::write(directory.path().join(name), name).unwrap();
    }
    let handle = Dir::open_ambient_dir(directory.path(), ambient_authority()).unwrap();
    (handle, directory)
}

#[test]
fn a_new_name_does_not_replace_a_file() {
    let (handle, directory) = place();

    let error = rename_new(&handle, "one", &handle, "two").unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    for name in ["one", "two"] {
        assert_eq!(
            fs::read(directory.path().join(name)).unwrap(),
            name.as_bytes()
        );
    }

    rename_new(&handle, "one", &handle, "three").unwrap();
    assert_eq!(fs::read(directory.path().join("three")).unwrap(), b"one");
}

#[test]
fn a_file_is_no_directory() {
    let (handle, _directory) = place();
    let error = open_directory(&handle, "one").unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotADirectory);
}

#[test]
fn a_missing_name_has_no_status() {
    let (handle, _directory) = place();
    assert_eq!(status(&handle, "three").unwrap(), None);
}

#[cfg(has_server)]
mod on_a_server {
    use std::{
        os::unix::fs::{PermissionsExt, symlink},
        path::Path,
    };

    use rustix::fs::{CWD, FileType, Mode, mknodat};
    #[cfg(target_os = "macos")]
    use rustix::process::getgroups;

    use super::*;

    #[test]
    fn a_link_is_neither_opened_as_a_directory_nor_as_a_file() {
        let (handle, directory) = place();
        fs::create_dir(directory.path().join("directory")).unwrap();
        symlink("directory", directory.path().join("to-directory")).unwrap();
        symlink("one", directory.path().join("to-file")).unwrap();

        let error = open_directory(&handle, "to-directory").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotADirectory);

        let error = open_file(&handle, "to-file").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);

        let found = status(&handle, "to-file").unwrap().unwrap();
        assert_eq!(found.kind, Kind::Symlink);
    }

    #[test]
    fn a_new_name_does_not_replace_a_broken_link() {
        let (handle, directory) = place();
        symlink("missing", directory.path().join("link")).unwrap();

        let error = rename_new(&handle, "one", &handle, "link").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    }

    /// The file systems in our tests support the rename flag, so no other test reaches this fallback.
    #[test]
    fn a_new_name_from_a_link_replaces_nothing() {
        let (handle, directory) = place();
        symlink("missing", directory.path().join("link")).unwrap();

        for taken in ["two", "link"] {
            let error = unix::link_new(&handle, "one", &handle, taken).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::AlreadyExists, "{taken}");
        }
        assert_eq!(fs::read(directory.path().join("two")).unwrap(), b"two");

        for (old, new) in [("one", "three"), ("link", "moved")] {
            unix::link_new(&handle, old, &handle, new).unwrap();
            assert_eq!(status(&handle, old).unwrap(), None);
        }
        assert_eq!(fs::read(directory.path().join("three")).unwrap(), b"one");
        let moved = fs::read_link(directory.path().join("moved")).unwrap();
        assert_eq!(moved, Path::new("missing"));
    }

    /// Opening a FIFO for reading normally blocks until a writer opens it.
    #[test]
    fn opening_a_named_pipe_does_not_wait() {
        let (handle, directory) = place();
        let pipe = directory.path().join("pipe");
        mknodat(CWD, &pipe, FileType::Fifo, Mode::RWXU, 0).unwrap();

        let file = open_file(&handle, "pipe").unwrap();
        assert_eq!(status_of_open(&file).unwrap().kind, Kind::Special);
    }

    /// Yonder copies a file's mode to its replacement, which has different content, so setuid and setgid bits
    /// must be stripped.
    #[test]
    fn a_status_leaves_out_the_bits_that_run_a_program_as_another_user() {
        let (handle, directory) = place();
        let permissions = fs::Permissions::from_mode(0o6755);
        fs::set_permissions(directory.path().join("one"), permissions).unwrap();

        assert_eq!(status(&handle, "one").unwrap().unwrap().mode, Some(0o755));
    }

    /// System binaries and config files belong to `root`, testing permission checks for files we do not own.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_status_says_which_files_of_the_system_we_can_run() {
        for (directory, name, expected) in [("/bin", "ls", true), ("/private/etc", "hosts", false)]
        {
            let handle = Dir::open_ambient_dir(directory, ambient_authority()).unwrap();
            let status = status(&handle, name).unwrap().unwrap();
            assert_eq!(status.is_executable, Some(expected), "{name}");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_file_of_another_user_is_executable_for_the_group_or_for_others() {
        let (handle, _directory) = place();
        let ours = getgroups().unwrap()[0].as_raw();
        for (group, mode, expected) in [
            (ours, 0o750, true),
            (ours, 0o745, false),
            (u32::MAX, 0o750, false),
            (u32::MAX, 0o745, true),
        ] {
            let mut raw = macos::read_raw(&handle, "one").unwrap();
            (raw.group, raw.mode) = (group, mode);
            let can_run = macos::can_run(&handle, "one", &raw);
            assert_eq!(can_run, expected, "{group} {mode:o}");
        }
    }
}

#[test]
fn a_file_becomes_executable_for_those_who_may_read_it() {
    use Executable::{No, NotSpecified, Yes};

    for (before, executable, after) in [
        (0o644, Yes, 0o755),
        (0o600, Yes, 0o700),
        (0o664, Yes, 0o775),
        (0o755, No, 0o644),
        (0o710, No, 0o600),
        (0o755, NotSpecified, 0o755),
        (0o644, NotSpecified, 0o644),
        // Leave custom execute bits untouched when user execute already matches the requested state.
        (0o744, Yes, 0o744),
        (0o654, No, 0o654),
    ] {
        let mode = with_executable(before, executable);
        assert_eq!(mode, after, "{before:o} {executable:?} gives {mode:o}");
    }
}

/// `fold` may treat more names as the same than the file system does, but not fewer, because then two
/// names would share a file. The file systems of Linux tell all of these names apart, so only macOS shows
/// anything, and the Macs of the GitHub workflow run this test.
#[cfg(target_os = "macos")]
#[test]
fn names_that_share_a_file_are_equal_when_folded() {
    let has_other_form = |c: &char| {
        let text = c.to_string();
        let is_hangul = ('\u{ac00}'..='\u{d7a3}').contains(c);
        !is_hangul
            && (text.to_lowercase() != text
                || text.to_uppercase() != text
                || !text.nfd().eq(text.chars()))
    };
    let forms = ('\0'..=char::MAX).filter(has_other_form).flat_map(|c| {
        let text = c.to_string();
        let decomposed = text.nfd().collect();
        [text.to_lowercase(), text.to_uppercase(), decomposed, text]
    });

    let directory = TestDirectory::new();
    for form in forms.collect::<BTreeSet<String>>() {
        for name in [format!("_{form}_"), format!("_{form}\u{301}_")] {
            let place = directory.path().join(&name);
            match File::create_new(&place) {
                Ok(mut file) => file.write_all(name.as_bytes()).unwrap(),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    let other = fs::read_to_string(&place).unwrap();
                    assert_eq!(fold(&name), fold(&other), "{name:?} and {other:?}");
                }
                // APFS refuses characters that are newer than its version of Unicode.
                Err(error) if error.raw_os_error() == Some(Errno::ILSEQ.raw_os_error()) => {}
                Err(error) => panic!("{name:?}: {error}"),
            }
        }
    }
}

/// An edit within the same step of the clock gets the same modification time.
#[test]
fn metadata_is_not_settled_while_both_times_are_equal() {
    let (handle, _directory) = place();
    let status = status(&handle, "one").unwrap().unwrap();
    let equal = Status {
        changed: status.modified,
        ..status
    };
    assert!(!equal.is_settled());
}
