use std::collections::HashSet;

use super::*;

/// Returns deterministic pseudo-random bytes for `seed`.
pub fn noise(seed: u64, length: usize) -> Vec<u8> {
    let mut noise = vec![0; length];
    let mut hasher = blake3::Hasher::new();
    hasher.update(&seed.to_le_bytes());
    hasher.finalize_xof().fill(&mut noise);
    noise
}

fn split_all(content: &[u8]) -> Vec<Vec<u8>> {
    split(content).map(Result::unwrap).collect()
}

#[test]
fn chunks_hold_the_whole_file_in_its_order() {
    for length in [0, 1, MIN_LENGTH, MIN_LENGTH + 1, MAX_LENGTH, 1_000_000] {
        let content = noise(1, length);
        assert!(split_all(&content).concat() == content, "{length}");
    }
}

#[test]
fn an_insertion_changes_only_the_chunks_near_it() {
    let old = noise(1, 2_000_000);
    let mut new = old.clone();
    new.insert(1_000_000, 7);

    let old_chunks: HashSet<_> = split_all(&old).into_iter().collect();
    let new_chunks = split_all(&new);
    let changed = new_chunks
        .iter()
        .filter(|chunk| !old_chunks.contains(*chunk));

    assert!(new_chunks.len() > 20);
    assert!(changed.count() <= 2);
}

/// A new version of the chunking crate can move chunk boundaries, which would make a client and server
/// on different versions transfer every chunked file in full without an error. If this test fails after
/// the first release, bump the protocol version.
#[test]
fn the_ends_of_the_chunks_never_move_within_a_protocol_version() {
    let lengths: Vec<_> = split_all(&noise(1, 500_000))
        .into_iter()
        .map(|chunk| chunk.len())
        .collect();
    assert_eq!(lengths, [76660, 159933, 188476, 66903, 8028]);
}
