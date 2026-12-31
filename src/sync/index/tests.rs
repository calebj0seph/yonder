use super::*;

fn index(entries: &[(&str, Entry)]) -> Index {
    entries
        .iter()
        .map(|&(path, entry)| (path.to_owned().try_into().unwrap(), entry))
        .collect()
}

#[test]
fn the_digest_depends_on_every_part_of_an_entry() {
    let digest = |entries: &[_]| Digest::of(&index(entries));
    let [one, two, three] = [1, 2, 3].map(|content| ContentId([content; 32]));
    let first = ("a", Entry::file(one));
    let original = digest(&[first, ("b", Entry::file(two))]);
    for changed in [
        &[first][..],
        &[first, ("c", Entry::file(two))],
        &[first, ("b", Entry::Symlink(two))],
        &[first, ("b", Entry::Directory)],
        &[first, ("b", Entry::file(three))],
        &[
            first,
            (
                "b",
                Entry::File {
                    content: two,
                    executable: Executable::No,
                },
            ),
        ],
    ] {
        assert_ne!(digest(changed), original, "{changed:?}");
    }
}

#[test]
fn the_digest_depends_on_every_entry_of_a_long_index() {
    let [old, new] = [0, 1].map(|content| Entry::file(ContentId([content; 32])));
    let paths: Vec<_> = (0..5000)
        .map(|number| format!("file-{number:04}"))
        .collect();
    let mut entries: Vec<_> = paths.iter().map(|path| (&**path, old)).collect();
    let original = Digest::of(&index(&entries));

    for changed in [0, 2500, 4999] {
        entries[changed].1 = new;
        assert_ne!(Digest::of(&index(&entries)), original, "{changed}");
        entries[changed].1 = old;
    }
}
