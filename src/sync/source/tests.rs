use std::{fs, path::PathBuf};

use super::*;
use crate::sync::index::{ContentId, Entry};
use crate::test_directory::{TestDirectory, link_directory, open};

/// Returns the `Entry` a scan produces for a non-executable regular file.
pub fn plain_file(content: &[u8]) -> Entry {
    Entry::File {
        content: ContentId::of(content),
        executable: if cfg!(unix) {
            Executable::No
        } else {
            Executable::NotSpecified
        },
    }
}

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Opens `file` through `opener` and returns its text content, or `None` if it is missing or not a
/// regular file.
fn content(opener: &mut Opener, file: &str) -> Option<String> {
    match opener.open(&path(file)).unwrap() {
        Opened::File(file, _) => Some(io::read_to_string(file).unwrap()),
        Opened::Gone | Opened::OtherKind => None,
    }
}

/// Returns an opener holding an open handle to directory `a`, after another directory containing `file`
/// and `directory` has replaced `a` on disk.
fn replace_open_directory() -> (TestDirectory, Opener) {
    let place = TestDirectory::new();
    let directory = place.path().join("a");
    fs::create_dir(&directory).unwrap();
    fs::write(directory.join("old"), "").unwrap();

    let mut opener = Opener::new(&open(place.path()));
    opener.open(&path("a/old")).unwrap();

    fs::rename(&directory, place.path().join("moved")).unwrap();
    fs::create_dir_all(directory.join("directory")).unwrap();
    fs::write(directory.join("file"), "").unwrap();

    (place, opener)
}

#[test]
fn opens_a_file_below_a_link_to_the_root() {
    let place = TestDirectory::new();
    let root = place.path().join("my-project");
    fs::create_dir_all(root.join("a/b")).unwrap();
    fs::write(root.join("a/b/file"), "content").unwrap();

    let link = place.path().join("link");
    link_directory(&root, &link);

    assert_eq!(
        content(&mut Opener::new(&open(&link)), "a/b/file").unwrap(),
        "content"
    );
}

#[test]
fn does_not_follow_a_link_far_above_a_file() {
    let place = TestDirectory::new();
    let root = place.path();
    fs::create_dir_all(root.join("a/b/c")).unwrap();
    fs::write(root.join("a/b/c/file"), "content").unwrap();
    link_directory(&root.join("a"), &root.join("link"));

    let opened = Opener::new(&open(root))
        .open(&path("link/b/c/file"))
        .unwrap();
    assert!(matches!(opened, Opened::OtherKind));
}

#[test]
fn finds_nothing_in_a_directory_that_is_gone() {
    let place = TestDirectory::new();
    let opened = Opener::new(&open(place.path()))
        .open(&path("a/file"))
        .unwrap();
    assert!(matches!(opened, Opened::Gone));
}

#[test]
fn opens_the_right_one_of_two_files_with_the_same_name() {
    let place = TestDirectory::new();
    let mut opener = Opener::new(&open(place.path()));
    for directory in ["a", "b"] {
        fs::create_dir(place.path().join(directory)).unwrap();
        fs::write(place.path().join(directory).join("file"), directory).unwrap();

        let content = content(&mut opener, &format!("{directory}/file"));
        assert_eq!(content.unwrap(), directory);
    }
}

/// Otherwise Yonder would mistake files in the replacement directory for deleted and remove them on the
/// servers.
#[test]
fn finds_a_file_in_a_directory_that_replaced_an_open_one() {
    let (_place, mut opener) = replace_open_directory();
    let opened = opener.open(&path("a/file")).unwrap();
    assert!(matches!(opened, Opened::File(..)));
}

#[test]
fn finds_a_directory_in_one_that_replaced_an_open_one() {
    let (_place, mut opener) = replace_open_directory();
    assert!(opener.is_directory(&path("a/directory")).unwrap());
}

/// A process may have only 1,024 open files on many systems, and a scan has many threads.
#[test]
fn keeps_few_directories_open_in_a_deep_tree() {
    let place = TestDirectory::new();
    // Windows allows paths longer than `MAX_PATH` only in canonical (`\\?\`) form.
    let root = fs::canonicalize(place.path()).unwrap();

    let deep = ["d"; 200].join("/");
    let paths = [
        format!("{deep}/file"),
        "d/d/file".to_owned(),
        "file".to_owned(),
    ];
    for file in &paths {
        let on_disk: PathBuf = root
            .iter()
            .chain(file.split('/').map(AsRef::as_ref))
            .collect();
        fs::create_dir_all(on_disk.parent().unwrap()).unwrap();
        fs::write(on_disk, file).unwrap();
    }

    let mut opener = Opener::new(&open(&root));
    for file in paths.iter().chain(&paths) {
        assert_eq!(content(&mut opener, file).unwrap(), *file);
        assert!(opener.open.len() <= MAX_OPEN);
    }
}

#[test]
fn a_target_is_one_line_with_a_relative_path() {
    for content in ["file", "../a name/ä", "missing/"] {
        assert!(is_link_target(content.as_bytes()), "{content:?}");
    }
    for content in [
        &b""[..],
        b"file\n",
        b"one\r\ntwo",
        b"a\0b",
        b"/etc/hosts",
        b"\xff",
    ] {
        assert!(!is_link_target(content), "{content:?}");
    }
}

/// Yonder would mistake the file for deleted if `cap-std` reported a DOS device name as missing.
#[cfg(windows)]
#[test]
fn opens_a_name_that_was_a_device_once() {
    let place = TestDirectory::new();
    // Older versions of Windows allow creating DOS device names only through `\\?\` paths.
    let root = fs::canonicalize(place.path()).unwrap();
    fs::create_dir(root.join("aux")).unwrap();
    for file in ["nul", r"aux\con.txt"] {
        fs::write(root.join(file), file).unwrap();
    }

    let mut opener = Opener::new(&open(&root));
    assert_eq!(content(&mut opener, "nul").unwrap(), "nul");
    assert_eq!(content(&mut opener, "aux/con.txt").unwrap(), r"aux\con.txt");

    link_directory(&root.join("aux"), &root.join("com1"));
    assert_eq!(content(&mut opener, "com1/con.txt"), None);

    opener.close();
    // Deleting DOS device names requires the canonicalised `\\?\` path.
    fs::remove_dir(root.join("com1")).unwrap();
    fs::remove_dir_all(root.join("aux")).unwrap();
    fs::remove_file(root.join("nul")).unwrap();
}

#[cfg(windows)]
#[test]
fn finds_a_directory_whose_name_was_a_device_once() {
    let place = TestDirectory::new();
    let root = fs::canonicalize(place.path()).unwrap();
    for directory in ["aux", "con", "nul.d"] {
        fs::create_dir(root.join(directory)).unwrap();
        assert!(
            Opener::new(&open(&root))
                .is_directory(&path(directory))
                .unwrap(),
            "{directory}"
        );

        let opened = Opener::new(&open(&root)).open(&path(directory)).unwrap();
        assert!(matches!(opened, Opened::OtherKind), "{directory}");

        fs::remove_dir(root.join(directory)).unwrap();
    }
}

/// The file moved to a path with the same trailing components (`d/file`).
#[test]
fn notices_a_file_that_moved_into_a_directory_with_the_same_names() {
    for is_behind_link in [false, true] {
        let directory = TestDirectory::new();
        let real = directory.path().join("real/my-project");
        for name in ["d", "hidden/d"] {
            fs::create_dir_all(real.join(name)).unwrap();
        }
        fs::write(real.join("d/file"), "content").unwrap();

        let link = directory.path().join("link");
        link_directory(&directory.path().join("real"), &link);

        let place = if is_behind_link {
            link.join("my-project")
        } else {
            real.clone()
        };

        let root = open(&place);
        let mut opener = Opener::new(&root);
        let Opened::File(file, _) = opener.open(&path("d/file")).unwrap() else {
            panic!("it is a file");
        };
        assert!(leads_to(&root, &path("d/file"), &file).unwrap());

        fs::rename(real.join("d/file"), real.join("hidden/d/file")).unwrap();
        assert!(!leads_to(&root, &path("d/file"), &file).unwrap());
    }
}

#[test]
fn an_unreachable_drive_does_not_mean_that_an_entry_is_gone() {
    assert!(is_gone(&ErrorKind::NotFound.into()));
    assert!(is_gone(&ErrorKind::NotADirectory.into()));
    assert!(!is_gone(&ErrorKind::PermissionDenied.into()));

    #[cfg(windows)]
    for (name, code, expected) in [
        ("ERROR_FILE_NOT_FOUND", 2, true),
        ("ERROR_PATH_NOT_FOUND", 3, true),
        ("ERROR_DIRECTORY", 267, true),
        ("ERROR_INVALID_DRIVE", 15, false),
        ("ERROR_BAD_NETPATH", 53, false),
        ("ERROR_BAD_NET_NAME", 67, false),
    ] {
        let error = io::Error::from_raw_os_error(code);
        assert_eq!(is_gone(&error), expected, "{name}");
    }
}
