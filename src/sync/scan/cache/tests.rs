use super::*;
use crate::sync::index::ContentId;
use crate::test_directory::TestDirectory;

const KNOWN: Known = Known {
    stat: Stat {
        size: 300,
        // Before 1970, as the zero of a Windows file time is.
        modified: -1,
    },
    entry: Entry::file(ContentId([7; 32])),
    is_link_target: true,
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

/// Another version of Yonder can have written the cache.
#[test]
fn stores_a_file_in_a_fixed_encoding() {
    let expected = [&[172, 2, 1, 0, 32][..], &[7; 32], &[2, 1]].concat();
    assert_eq!(
        postcard::to_stdvec(&KNOWN).unwrap(),
        expected,
        "the encoding has changed, so give the table `known_files` a new name, and then adapt this test"
    );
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

/// A verification found an edit that kept the size and the modification time, and the disk is full.
#[test]
fn is_deleted_when_a_scan_cannot_be_saved() {
    const OTHER: TableDefinition<&str, u64> = TableDefinition::new("known_files");

    let (directory, path) = cache();
    // Every write to this database fails, because the table in it has another type.
    let database = Database::create(directory.path().join("other")).unwrap();
    let transaction = database.begin_write().unwrap();
    transaction.open_table(OTHER).unwrap();
    transaction.commit().unwrap();

    let unwritable = Cache {
        path: path.clone(),
        database: Some(database),
        files: HashMap::new(),
    };
    unwritable.save([(file(), KNOWN)].iter());
    assert_eq!(get(&path), None);
}

#[test]
fn is_deleted_when_a_file_cannot_be_forgotten() {
    // Only one process or handle can write at a time.
    let (_directory, path) = cache();
    let open = Cache::open(&path);
    forget_in_cache(&path, &[file()]);
    drop(open);
    assert_eq!(get(&path), None);
}
