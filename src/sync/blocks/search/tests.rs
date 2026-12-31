use std::cell::Cell;

use proptest::{collection::vec, prelude::*};

use super::*;
use crate::{
    sync::{
        blocks::tests::{file_with, list_of},
        chunks::tests::noise,
    },
    threads::start_threads,
};

const LENGTH: usize = 8192;

/// Offset, number of removed bytes and number of inserted bytes.
type Edit = (usize, usize, usize);

fn copies(old: &[u8], new: &[u8], pool: Option<&ThreadPool>) -> Vec<CopiedBlocks> {
    let block_length = LENGTH as u64;
    let [old, new_list] = [old, new].map(|content| list_of(content, block_length));
    find_copied_blocks(&file_with(new), &new_list, &old, pool, || Ok(())).unwrap()
}

/// Checks that `copies` only name content that both versions have, and returns the number of blocks they
/// leave out.
fn count_missing(old: &[u8], new: &[u8], copies: &[CopiedBlocks]) -> usize {
    let mut next = 0;
    let mut copied_count = 0;
    for copy in copies {
        assert!(copy.first >= next && copy.count > 0);
        next = copy.first + copy.count;
        copied_count += copy.count as usize;

        let start = copy.first as usize * LENGTH;
        let content = &new[start..new.len().min(next as usize * LENGTH)];
        assert!(old[copy.from as usize..].starts_with(content));
    }
    new.len().div_ceil(LENGTH) - copied_count
}

/// Inserts, removes and overwrites content at each of the offsets.
fn edited(old: &[u8], edits: &[Edit]) -> Vec<u8> {
    let mut new = old.to_vec();
    for (number, &(offset, removed, added)) in edits.iter().enumerate().rev() {
        new.splice(offset..offset + removed, noise(100 + number as u64, added));
    }
    new
}

#[test]
fn only_blocks_near_an_edit_are_missing() {
    let old = noise(1, 1_000_000);
    let cases: [(&[Edit], usize); 7] = [
        (&[], 0),
        (&[(500_000, 1000, 1000)], 1),
        // The end of the file is shorter than a block, so nobody searches for it.
        (&[(500_000, 0, 1000)], 4),
        (&[(500_000, 1000, 0)], 4),
        (&[(300_000, 0, 1000), (700_000, 0, 500)], 6),
        (&[(100_000, 0, 1), (400_000, 70_000, 0), (900_000, 5, 6)], 8),
        (&[(1_000_000, 0, 5000)], 2),
    ];

    let threads = start_threads();
    for (edits, most) in cases {
        let new = edited(&old, edits);
        let found = copies(&old, &new, None);
        let missing = count_missing(&old, &new, &found);
        assert!(missing <= most, "{missing} of {edits:?}");
        assert_eq!(copies(&old, &new, threads.as_ref()), found);
    }
}

#[test]
fn content_that_moved_to_another_place_is_found() {
    let old = noise(1, 1_000_000);
    let new = [&old[600_000..], &old[..600_000]].concat();
    assert!(count_missing(&old, &new, &copies(&old, &new, None)) <= 4);
}

/// The matches at the end of one segment and the start of the next continue each other.
#[test]
fn a_match_across_two_segments_is_one_copy() {
    let old = noise(1, 2 * segment_length(LENGTH as u64) as usize);
    let new = [&[1; 10], &*old].concat();
    let found = copies(&old, &new, None);
    assert_eq!(found.len(), 1);
    assert!(count_missing(&old, &new, &found) <= 2);
}

/// Repeated content also matches at the start of a segment, although the last match of the segment before
/// continues there.
#[test]
fn matches_that_overlap_between_two_segments_are_copied_once() {
    let old = vec![7; 100_000];
    // The last match in the first segment starts shortly before its end.
    let new = [
        &[1; LENGTH - 1],
        &*vec![7; segment_length(LENGTH as u64) as usize + 100_000],
    ]
    .concat();
    count_missing(&old, &new, &copies(&old, &new, None));
}

#[test]
fn versions_with_nothing_in_common_share_no_block() {
    let new = noise(2, 300_000);
    for old in [&noise(1, 300_000)[..], b"", b"short"] {
        assert_eq!(copies(old, &new, None), []);
    }
}

/// Every block of such a file has the same checksum.
#[test]
fn repeated_content_is_found() {
    let old = vec![7; 1_000_000];
    let new = [&[1; 10], &old[..], &old[..500_000]].concat();
    let found = copies(&old, &new, None);
    assert!(count_missing(&old, &new, &found) <= 3);
    // Blocks that follow each other are copied together, although their checksum fits everywhere.
    assert!(found.len() <= 3, "{found:?}");
}

mod blocks_with_the_checksum_of_other_content {
    use super::*;

    /// Returns a list that has the checksum of `content` everywhere, but the hash of something else.
    fn colliding(content: &[u8]) -> BlockList {
        let mut list = list_of(&noise(1, 100_000), LENGTH as u64);
        for block in &mut list.blocks {
            block.checksum = Checksum::of(content).value();
        }
        list
    }

    #[test]
    fn are_hashed_only_for_a_limited_time() {
        // The window has the same checksum at every offset.
        let content = vec![7; 1_000_000];
        let lookup = Lookup::new(&colliding(&content[..LENGTH]));

        let hash_count = Cell::new(0);
        let found = lookup.search(&content, |_, _| {
            hash_count.set(hash_count.get() + 1);
            false
        });
        assert_eq!(found, []);
        assert_eq!(hash_count.get(), content.len() / LENGTH + 1);
    }

    #[test]
    fn are_sent_like_other_content() {
        let new = vec![7; 1_000_000];
        let old = colliding(&new[..LENGTH]);
        let new_list = list_of(&new, LENGTH as u64);
        let found = find_copied_blocks(&file_with(&new), &new_list, &old, None, || Ok(()));
        assert_eq!(found.unwrap(), []);
    }
}

#[test]
fn a_search_stops_when_asked() {
    let [old, new] = [1, 2].map(|seed| noise(seed, 100_000));
    let [old_list, new_list] = [&old, &new].map(|content| list_of(content, LENGTH as u64));
    let on_read = || Err(io::ErrorKind::Interrupted.into());
    let found = find_copied_blocks(&file_with(&new), &new_list, &old_list, None, on_read);
    assert_eq!(found.unwrap_err().kind(), io::ErrorKind::Interrupted);
}

proptest! {
    #[test]
    fn copies_name_only_what_both_versions_have(
        size in 0..200_000_usize,
        is_repetitive: bool,
        edits in vec((0..200_000_usize, 0..20_000_usize, 0..20_000_usize), 0..5),
    ) {
        let old = if is_repetitive { vec![7; size] } else { noise(1, size) };
        let mut new = old.clone();
        for (offset, removed, added) in edits {
            let start = offset.min(new.len());
            let end = (start + removed).min(new.len());
            new.splice(start..end, noise(offset as u64, added));
        }

        count_missing(&old, &new, &copies(&old, &new, None));
    }
}
