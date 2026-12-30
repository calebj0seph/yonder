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
