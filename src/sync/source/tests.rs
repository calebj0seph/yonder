use std::fs;

use super::*;
use crate::test_directory::{TestDirectory, link_directory};

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Returns the content of a file, or `None` when the path does not lead to one.
fn content(opener: &mut Opener, file: &str) -> Option<String> {
    match opener.open(&path(file)).unwrap() {
        Opened::File(file, _) => Some(io::read_to_string(file).unwrap()),
        Opened::Gone | Opened::OtherKind => None,
    }
}

/// Returns an opener that has the directory `a` open. Another one with `file` and `directory` in it has
/// taken its place.
fn replace_open_directory() -> (TestDirectory, Opener) {
    let place = TestDirectory::new();
    let directory = place.path().join("a");
    fs::create_dir(&directory).unwrap();
    fs::write(directory.join("old"), "").unwrap();
    let mut opener = Opener::new(place.path());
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
        content(&mut Opener::new(&link), "a/b/file").unwrap(),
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
    let opened = Opener::new(root).open(&path("link/b/c/file")).unwrap();
    assert!(matches!(opened, Opened::OtherKind));
}

#[test]
fn finds_nothing_in_a_directory_that_is_gone() {
    let place = TestDirectory::new();
    let opened = Opener::new(place.path()).open(&path("a/file")).unwrap();
    assert!(matches!(opened, Opened::Gone));
}

#[test]
fn opens_the_right_one_of_two_files_with_the_same_name() {
    let place = TestDirectory::new();
    let mut opener = Opener::new(place.path());
    for directory in ["a", "b"] {
        fs::create_dir(place.path().join(directory)).unwrap();
        fs::write(place.path().join(directory).join("file"), directory).unwrap();
        let content = content(&mut opener, &format!("{directory}/file"));
        assert_eq!(content.unwrap(), directory);
    }
}

/// Yonder would otherwise take what is in the new directory for deleted, and delete it on the servers.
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
    // Windows allows such long paths only in this form.
    let root = fs::canonicalize(place.path()).unwrap();
    let deep = ["d"; 200].join("/");
    let paths = [
        format!("{deep}/file"),
        "d/d/file".to_owned(),
        "file".to_owned(),
    ];
    for file in &paths {
        let place: PathBuf = root
            .iter()
            .chain(file.split('/').map(AsRef::as_ref))
            .collect();
        fs::create_dir_all(place.parent().unwrap()).unwrap();
        fs::write(place, file).unwrap();
    }
    let mut opener = Opener::new(&root);
    for file in paths.iter().chain(&paths) {
        assert_eq!(content(&mut opener, file).unwrap(), *file);
        assert!(opener.open.len() <= MAX_OPEN);
    }
}

/// Yonder would take the file for deleted if `cap-std` reported it as missing.
#[cfg(windows)]
#[test]
fn opens_a_name_that_was_a_device_once() {
    let place = TestDirectory::new();
    // Older versions of Windows create these names only with this form of the path.
    let root = fs::canonicalize(place.path()).unwrap();
    fs::create_dir(root.join("aux")).unwrap();
    for file in ["nul", r"aux\con.txt"] {
        fs::write(root.join(file), file).unwrap();
    }
    let mut opener = Opener::new(&root);
    assert_eq!(content(&mut opener, "nul").unwrap(), "nul");
    assert_eq!(content(&mut opener, "aux/con.txt").unwrap(), r"aux\con.txt");
    link_directory(&root.join("aux"), &root.join("com1"));
    assert_eq!(content(&mut opener, "com1/con.txt"), None);
    opener.close();
    // The standard library cannot delete them through the usual path.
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
            Opener::new(&root).is_directory(&path(directory)).unwrap(),
            "{directory}"
        );
        let opened = Opener::new(&root).open(&path(directory)).unwrap();
        assert!(matches!(opened, Opened::OtherKind), "{directory}");
        fs::remove_dir(root.join(directory)).unwrap();
    }
}
