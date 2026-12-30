use super::*;
use crate::sync::index::ContentId;
use crate::test_directory::TestDirectory;

const KNOWN: Known = Known {
    stat: Stat {
        size: 1,
        // Before 1970, as the zero of a Windows file time is.
        modified: -1,
    },
    entry: Entry::file(ContentId([7; 32])),
};

/// Creates a temporary cache file recording one file, returning the directory and cache path.
fn cache() -> (TestDirectory, PathBuf) {
    let directory = TestDirectory::new();
    let path = directory.path().join("cache");
    Cache::open(&path).save([(file(), KNOWN)].iter());
    (directory, path)
}

fn file() -> WirePath {
    "file".to_owned().try_into().unwrap()
}

fn get(path: &Path) -> Option<Known> {
    Cache::open(path).get(&file(), KNOWN.stat, false)
}

#[test]
fn remembers_a_file() {
    let (_directory, path) = cache();
    assert_eq!(get(&path), Some(KNOWN));
}

#[test]
fn does_not_mistake_a_link_for_a_file() {
    let (_directory, path) = cache();
    let known = Cache::open(&path).get(&file(), KNOWN.stat, true);
    assert_eq!(known, None);
}

#[test]
fn starts_again_after_damage() {
    let (_directory, path) = cache();
    let content = fs::read(&path).unwrap();
    for damaged in [&b"text"[..], &content[..content.len() / 2]] {
        fs::write(&path, damaged).unwrap();
        assert_eq!(get(&path), None);

        Cache::open(&path).save([(file(), KNOWN)].iter());
        assert_eq!(get(&path), Some(KNOWN));
    }
}

#[test]
fn does_without_a_file_that_cannot_be_written() {
    let directory = TestDirectory::new();
    fs::write(directory.path().join("file"), "").unwrap();
    let path = directory.path().join("file/cache");

    Cache::open(&path).save([(file(), KNOWN)].iter());
    assert_eq!(get(&path), None);
}
