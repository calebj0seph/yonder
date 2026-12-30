use std::time::{Duration, Instant};

use proptest::{collection::vec, prelude::*};

use super::*;

/// An entry of an index with its mode, its stage and its path.
pub type RawEntry<'a> = (u32, u16, &'a str);

/// Encodes a version 2 git index, or version 4 when `is_compressed` is true.
pub fn write(entries: &[RawEntry<'_>], is_compressed: bool, hash_length: usize) -> Vec<u8> {
    let mut index = b"DIRC\0\0\0".to_vec();
    index.push(if is_compressed { 4 } else { 2 });
    index.extend((entries.len() as u32).to_be_bytes());

    let mut last = "";
    for (mode, stage, path) in entries {
        let start = index.len();
        index.extend([0; MODE_START]);
        index.extend(mode.to_be_bytes());
        index.resize(start + FIELDS_LENGTH + hash_length, 0x11);
        let length = path.len().min(0xfff) as u16;
        index.extend((stage << 12 | length).to_be_bytes());

        if is_compressed {
            let same = last
                .bytes()
                .zip(path.bytes())
                .take_while(|(a, b)| a == b)
                .count();
            write_number(last.len() - same, &mut index);
            index.extend(&path.as_bytes()[same..]);
            index.push(0);
            last = path;
        } else {
            index.extend(path.as_bytes());
            let entry_length = index.len() - start;
            index.resize(start + (entry_length + 1).next_multiple_of(8), 0);
        }
    }

    index.resize(index.len() + hash_length, 0x22);
    index
}

/// Encodes the count of bytes to strip from the previous path in git index version 4 format.
fn write_number(mut number: usize, index: &mut Vec<u8>) {
    let mut bytes = vec![(number & 0x7f) as u8];
    while number > 0x7f {
        number = (number >> 7) - 1;
        bytes.push((number & 0x7f) as u8 | 0x80);
    }

    index.extend(bytes.iter().rev());
}

fn parse(index: Vec<u8>) -> Result<IndexFile, Unusable> {
    IndexFile::new(index)
}

fn files(index: &IndexFile) -> Vec<(String, bool)> {
    let mut files = Vec::new();
    index.for_each(|path, tracked| {
        files.push((path.to_owned(), tracked == Tracked::File(Executable::Yes)));
    });
    files
}

const FILE: u32 = 0o100_644;
const SCRIPT: u32 = 0o100_755;

/// Adds an extension before the hash at the end, which claims that `data` has this length.
fn with_extension(name: &[u8; 4], length: u32, data: &[u8]) -> Vec<u8> {
    let mut index = write(&[(FILE, 0, "a")], false, 20);
    let hash = index.split_off(index.len() - 20);

    index.extend(name);
    index.extend(length.to_be_bytes());
    index.extend(data);
    index.extend(hash);

    index
}

#[test]
fn an_optional_extension_does_not_matter() {
    for name in [b"TREE", b"XXXX", b"sdir"] {
        assert_eq!(
            files(&parse(with_extension(name, 5, &[7; 5])).unwrap()).len(),
            1
        );
    }
}

#[test]
fn an_extension_that_changes_the_meaning_is_named() {
    let error = |name, length| parse(with_extension(name, length, &[7; 5])).err();

    assert_eq!(error(b"link", 5), Some(Unusable::Split));

    let unknown = Unusable::Unknown("the extension `f\\x1bmn`".to_owned());
    assert_eq!(error(b"f\x1bmn", 5), Some(unknown));

    assert_eq!(error(b"TREE", 6), Some(Unusable::Damaged));
    assert_eq!(error(b"TREE", u32::MAX), Some(Unusable::Damaged));
}

/// Read with the length of a SHA-256 hash, the entry reaches into the data of the `link` extension, where the
/// rest looks like an extension called `zzzz`.
#[test]
fn a_split_index_is_named_when_its_bytes_look_like_an_unknown_extension() {
    let end_of_entry = b"\0\x01b\0\0\0\0\0";
    let extension = b"zzzz\0\0\0\0";
    let data = [&end_of_entry[..], extension, &[0; 12]].concat();

    let index = with_extension(b"link", data.len() as u32, &data);
    assert_eq!(parse(index).err(), Some(Unusable::Split));
}

#[test]
fn an_unknown_version_is_named() {
    let mut index = write(&[], false, 20);
    index[7] = 5;

    let unknown = Unusable::Unknown("version 5".to_owned());
    assert_eq!(parse(index).err(), Some(unknown));
}

#[test]
fn paths_in_the_wrong_order_are_damaged() {
    for entries in [
        [(FILE, 0, "b"), (FILE, 0, "a")],
        [(FILE, 0, "a"), (FILE, 0, "a")],
        [(FILE, 3, "a"), (FILE, 2, "a")],
    ] {
        for is_compressed in [false, true] {
            let index = write(&entries, is_compressed, 20);
            assert_eq!(parse(index).err(), Some(Unusable::Damaged));
        }
    }
}

#[test]
fn a_file_in_a_merge_is_there_once() {
    let entries = [
        (FILE, 1, "both"),
        (SCRIPT, 2, "both"),
        (FILE, 3, "both"),
        (FILE, 1, "gone"),
        (FILE, 1, "theirs"),
        (SCRIPT, 3, "theirs"),
    ];

    let expected = ["both", "theirs"].map(|path| (path.to_owned(), true));
    assert_eq!(files(&parse(write(&entries, false, 20)).unwrap()), expected);
}

/// Parsing time must not grow with the total expanded length of prefix-compressed paths.
#[test]
fn long_paths_in_few_bytes_take_little() {
    let start = "a/".repeat(2000);
    let paths: Vec<_> = (0..5000)
        .map(|number| format!("{start}{number:06}"))
        .collect();
    let entries: Vec<_> = paths.iter().map(|path| (FILE, 0, path.as_str())).collect();
    let index = write(&entries, true, 20);

    let started = Instant::now();
    let mut count = 0;
    parse(index).unwrap().for_each(|_, _| count += 1);

    assert_eq!(count, paths.len());
    assert!(started.elapsed() < Duration::from_secs(20));

    let long = "a".repeat(MAX_PATH_LENGTH + 100);
    let short = &long[..MAX_PATH_LENGTH - 10];
    let index = write(&[(FILE, 0, short), (FILE, 0, &long)], true, 20);
    assert_eq!(parse(index).err(), Some(Unusable::Damaged));
}

fn paths() -> impl Strategy<Value = Vec<(String, bool)>> {
    let files = vec(("[abäß/]{1,6}", any::<bool>()), 0..20);
    files.prop_map(|mut files| {
        files.sort();
        files.dedup_by(|a, b| a.0 == b.0);
        files
    })
}

proptest! {
    #[test]
    fn every_index_gives_its_files(expected in paths(), is_compressed: bool, is_sha256: bool) {
        let entries: Vec<_> = expected
            .iter()
            .map(|(path, is_script)| (if *is_script { SCRIPT } else { FILE }, 0, &**path))
            .collect();
        let hash_length = if is_sha256 { 32 } else { 20 };
        let index = write(&entries, is_compressed, hash_length);

        prop_assert_eq!(files(&parse(index).unwrap()), expected);
    }

    #[test]
    fn no_damage_causes_a_panic(
        files in paths(),
        is_compressed: bool,
        damage in vec((any::<prop::sample::Index>(), any::<u8>()), 1..5),
        end in any::<prop::sample::Index>(),
    ) {
        let entries: Vec<_> = files.iter().map(|(path, _)| (FILE, 0, &**path)).collect();
        let mut index = write(&entries, is_compressed, 20);

        for (place, byte) in damage {
            let place = place.index(index.len());
            index[place] = byte;
        }

        index.truncate(index.len() - end.index(4) * 7 % index.len());

        if let Ok(index) = parse(index) {
            index.for_each(|_, _| {});
        }
    }
}
