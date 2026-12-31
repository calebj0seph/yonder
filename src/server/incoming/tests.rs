use std::{
    cell::RefCell,
    fs,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use proptest::{collection::vec, prelude::*};

use super::*;
use crate::{
    protocol::{
        change::{FailedPath, FailureReason},
        content::{Compressed, MAX_CONTENT_LENGTH},
    },
    server::{
        apply::tests::{Place, Wanted, path},
        index::IndexError,
        staging::ROOM,
    },
    sync::{
        blocks::tests::noise,
        blocks::{
            BlockList, MIN_PARALLEL_SIZE, find_copied_blocks,
            tests::{file_with, list_of},
        },
        index::ContentId,
    },
    threads::ThreadTurn,
};

const LENGTH: usize = 8192;

/// Creates a place where Yonder owns `file` with the content `old`.
fn with_old(old: &[u8]) -> Place {
    let place = Place::with(&[("file", Wanted::File("older"))]);
    fs::write(place.path("file"), old).unwrap();
    place
}

fn start(
    place: &mut Place,
    size: usize,
    copies: &[CopiedBlocks],
) -> Result<Vec<FailedPath>, IndexError> {
    start_with(place, size, block_length(size as u64), copies)
}

fn start_with(
    place: &mut Place,
    size: usize,
    block_length: u64,
    copies: &[CopiedBlocks],
) -> Result<Vec<FailedPath>, IndexError> {
    let announced = Announced {
        path: path("file"),
        size: size as u64,
        block_length,
        copies: copies.to_vec(),
    };
    let directory = place.directory();
    Ok(place.sync.start_file(&directory, announced)?.failed)
}

fn add(place: &mut Place, content: &[u8]) -> Result<Vec<FailedPath>, IndexError> {
    let directory = place.directory();
    let content = Compressed::new(content);
    Ok(place.sync.add_to_file(&directory, &content)?.failed)
}

/// Ends the file as if the client had `content`, and puts it into place.
fn end(place: &mut Place, content: &[u8]) -> Result<Vec<FailedPath>, IndexError> {
    place.end_file(Entry::file(ContentId::of(content)))
}

/// Returns the content of `new` that `copies` leave out.
fn missing(new: &[u8], copies: &[CopiedBlocks]) -> Vec<u8> {
    let mut is_missing = vec![true; new.len().div_ceil(LENGTH)];
    for copy in copies {
        is_missing[copy.first as usize..][..copy.count as usize].fill(false);
    }
    let blocks = new.chunks(LENGTH).zip(is_missing);
    blocks
        .filter(|(_, is_missing)| *is_missing)
        .flat_map(|(block, _)| block.to_vec())
        .collect()
}

/// Sends `new` in parts of `part_length` bytes, without the blocks that `old` has. Returns the number of
/// bytes sent.
fn send(place: &mut Place, old: &[u8], new: &[u8], part_length: usize) -> usize {
    let [old_list, new_list] = [old, new].map(|content| list_of(content, LENGTH as u64));
    let copies =
        find_copied_blocks(&file_with(new), &new_list, &old_list, None, || Ok(())).unwrap();
    let missing = missing(new, &copies);

    assert_eq!(start(place, new.len(), &copies).unwrap(), []);
    for part in missing.chunks(part_length) {
        assert_eq!(add(place, part).unwrap(), []);
    }
    assert_eq!(end(place, new).unwrap(), []);
    missing.len()
}

fn staged_count(place: &Place) -> usize {
    place.sync.staging.directory.entries().unwrap().count()
}

/// Asserts that the only failure is a change that the client can try again.
#[track_caller]
fn expect_failed(failed: &[FailedPath]) {
    let [FailedPath { path, reason }] = failed else {
        panic!("{failed:?}");
    };
    assert_eq!(path.as_str(), "file");
    assert!(matches!(reason, FailureReason::Failed(_)), "{reason:?}");
}

fn blocks(range: Range<u32>, from: u64) -> CopiedBlocks {
    CopiedBlocks {
        first: range.start,
        count: range.end - range.start,
        from,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn a_file_is_what_the_client_has_whatever_the_old_version_was(
        // Several threads copy the blocks of a longer file.
        size in prop_oneof![0..3 * LENGTH, 0..2 * MIN_PARALLEL_SIZE as usize],
        is_sparse: bool,
        edits in vec((any::<usize>(), 0..50_000_usize, 0..50_000_usize), 0..4),
        part_length in prop_oneof![1000..MAX_CONTENT_LENGTH, Just(MAX_CONTENT_LENGTH)],
    ) {
        thread_local! {
            // Reuse one `Place` per thread because creating it is slower than running a single test case.
            static PLACE: RefCell<Place> = RefCell::new(with_old(b""));
        }

        let old = if is_sparse { vec![0; size] } else { noise(1, size) };
        let mut new = old.clone();
        for (offset, removed, added) in edits {
            let start = offset % (new.len() + 1);
            let end = (start + removed).min(new.len());
            new.splice(start..end, noise(offset as u64, added));
        }

        PLACE.with_borrow_mut(|place| {
            fs::write(place.path("file"), &old).unwrap();
            let sent = send(place, &old, &new, part_length);

            assert!(fs::read(place.path("file")).unwrap() == new);
            assert_eq!(staged_count(place), 0);
            if new == old {
                assert_eq!(sent, 0);
            }
        });
    }
}

mod a_file_that_is_all_new {
    use super::*;

    /// Lets the client send `parts` of a file of `size` bytes, and ends it as `content`.
    fn receive(size: usize, parts: &[&[u8]], content: &[u8]) -> Vec<FailedPath> {
        let mut place = with_old(b"old");
        assert_eq!(start(&mut place, size, &[]).unwrap(), []);
        for part in parts {
            assert_eq!(add(&mut place, part).unwrap(), []);
        }

        let failed = end(&mut place, content).unwrap();
        let expected = if failed.is_empty() { content } else { b"old" };
        assert!(fs::read(place.path("file")).unwrap() == expected);
        assert_eq!(staged_count(&place), 0);
        failed
    }

    #[test]
    fn is_accepted_when_it_is_complete() {
        assert_eq!(receive(0, &[], b""), []);
        assert_eq!(receive(7, &[b"con", b"", b"tent"], b"content"), []);
    }

    #[test]
    fn is_refused_when_a_part_is_missing() {
        expect_failed(&receive(8, &[b"content"], b"content"));
        let content = noise(1, 2 * LENGTH);
        expect_failed(&receive(content.len(), &[&content[..LENGTH]], &content));
    }

    #[test]
    fn is_refused_when_the_content_differs() {
        expect_failed(&receive(7, &[b"Content"], b"content"));
    }

    #[test]
    fn cannot_grow_beyond_its_announced_size() {
        let mut place = with_old(b"old");
        start(&mut place, 3, &[]).unwrap();
        add(&mut place, b"content").unwrap_err();
    }
}

/// The client may only learn whether the hash matches for content that it sent itself.
mod blocks_that_the_server_does_not_have {
    use super::*;

    /// Announces a file that copies all of `old`, and expects that nothing happens to it.
    #[track_caller]
    fn expect_refused(place: &mut Place, old: &[u8]) {
        let count = old.len().div_ceil(LENGTH) as u32;
        expect_failed(&start(place, old.len(), &[blocks(0..count, 0)]).unwrap());
        assert_eq!(staged_count(place), 0);

        // The client can have sent the rest before it learns of the refusal.
        assert_eq!(add(place, b"content").unwrap(), []);
        assert_eq!(end(place, old).unwrap(), []);
    }

    #[test]
    fn are_not_copied_from_someone_elses_file() {
        let mut place = Place::new();
        let content = noise(1, 100_000);
        fs::write(place.path("file"), &content).unwrap();

        expect_refused(&mut place, &content);
        assert!(place.sync.index.get(&path("file")).unwrap().is_none());
    }

    #[test]
    fn are_not_copied_without_a_file() {
        let content = noise(1, 100_000);
        let mut place = with_old(&content);
        fs::remove_file(place.path("file")).unwrap();
        expect_refused(&mut place, &content);
    }

    /// Another program can truncate the file at any time.
    #[test]
    fn are_not_copied_from_a_file_that_is_shorter_now() {
        // Several threads copy the blocks of the longer file.
        for size in [100_000, 2 * MIN_PARALLEL_SIZE as usize] {
            let content = noise(1, size);
            let mut place = with_old(&content[..size - 1]);
            expect_refused(&mut place, &content);
            assert!(fs::read(place.path("file")).unwrap() == content[..size - 1]);
        }
    }

    #[test]
    fn show_in_the_hash_when_the_file_has_other_content() {
        let content = noise(1, 100_000);
        let mut other = content.clone();
        other[50_000] ^= 1;
        let mut place = with_old(&other);

        assert_eq!(
            start(&mut place, content.len(), &[blocks(0..13, 0)]).unwrap(),
            []
        );
        expect_failed(&end(&mut place, &content).unwrap());
        assert!(fs::read(place.path("file")).unwrap() == other);
        assert_eq!(staged_count(&place), 0);
    }

    #[cfg(unix)]
    #[test]
    fn are_not_copied_through_a_link() {
        let content = noise(1, 100_000);
        let mut place = with_old(b"old");
        fs::write(place.path("../outside"), &content).unwrap();
        fs::remove_file(place.path("file")).unwrap();
        std::os::unix::fs::symlink("../outside", place.path("file")).unwrap();
        expect_refused(&mut place, &content);
    }
}

mod a_client_that_breaks_the_rules {
    use super::*;

    #[test]
    fn cannot_copy_blocks_that_do_not_fit_the_file() {
        let old = noise(1, 100_000);
        let mut place = with_old(&old);
        let cases: [&[CopiedBlocks]; 7] = [
            &[blocks(0..14, 0)],
            &[blocks(13..14, 0)],
            &[blocks(u32::MAX - 1..u32::MAX, 0)],
            &[CopiedBlocks {
                first: u32::MAX,
                count: u32::MAX,
                from: 0,
            }],
            &[blocks(0..0, 0)],
            &[blocks(2..3, 0), blocks(0..1, 0)],
            &[blocks(0..3, 0), blocks(2..4, 0)],
        ];
        for copies in cases {
            assert!(start(&mut place, old.len(), copies).is_err(), "{copies:?}");
            assert_eq!(staged_count(&place), 0);
        }
        assert!(start(&mut place, 0, &[blocks(0..1, 0)]).is_err());
    }

    #[test]
    fn cannot_copy_from_beyond_the_end_of_the_file() {
        let old = noise(1, 100_000);
        let mut place = with_old(&old);
        for from in [90_000, 100_000, u64::MAX - 10, u64::MAX] {
            let failed = start(&mut place, 1_000_000, &[blocks(0..100, from)]).unwrap();
            expect_failed(&failed);
            assert_eq!(staged_count(&place), 0);
        }
    }

    /// Unwritten regions of the staged file read as zeros.
    #[test]
    fn cannot_leave_a_gap() {
        let mut place = with_old(b"old");
        let content = noise(1, LENGTH);
        start(&mut place, 2 * LENGTH, &[]).unwrap();
        add(&mut place, &content).unwrap();

        let hash_of_the_rest = BlockHash::of(&content, 0, 2 * LENGTH as u64);
        let entry = Entry::file(ContentId(hash_of_the_rest.0));
        expect_failed(&place.end_file(entry).unwrap());
        assert_eq!(place.read("file"), "old");
    }

    /// Many short blocks would take a lot of memory.
    #[test]
    fn cannot_choose_any_block_length() {
        let mut place = with_old(b"old");
        for (size, length) in [
            (3, 0),
            (3, 4096),
            (3, 12_288),
            (1 << 28, 8192),
            (1 << 28, u64::MAX),
        ] {
            let started = start_with(&mut place, size, length, &[]);
            assert!(started.is_err(), "{size}, {length}");
        }
    }

    /// The largest sizes would overflow a computation with offsets.
    #[test]
    fn cannot_announce_a_file_of_any_size() {
        let mut place = with_old(b"old");
        for size in [usize::MAX, usize::MAX - 1, usize::MAX / 2, 1 << 62] {
            for copies in [&[][..], &[blocks(0..1, 0)], &[blocks(8191..8192, 0)]] {
                // A file system can create a sparse file of a large size. Then it only takes too long.
                let is_started = start(&mut place, size, copies).is_ok();
                assert_eq!(is_started, i64::try_from(size).is_ok());
                if is_started {
                    let _ = add(&mut place, b"content");
                    assert!(end(&mut place, b"content").is_ok_and(|failed| failed.len() <= 1));
                }
                assert_eq!(place.read("file"), "old");
            }
        }
    }

    #[test]
    fn cannot_fill_the_disk_with_files_that_do_not_end() {
        let old = noise(1, 100_000);
        let mut place = with_old(&old);
        for _ in 0..10 {
            assert_eq!(start(&mut place, 200_000, &[blocks(0..12, 0)]).unwrap(), []);
            assert_eq!(staged_count(&place), 1);
        }

        place.sync.give_up_files(0);
        assert_eq!(staged_count(&place), 0);
    }
}

/// Another sync could not use several cores otherwise, until this one closes.
#[test]
fn giving_up_a_file_returns_its_threads() {
    let mut place = with_old(b"");
    // Other tests have the turn only for a moment.
    while place.sync.turn.is_none() {
        place.sync.turn = ThreadTurn::take();
    }
    place.sync.give_up_files(0);
    assert!(place.sync.turn.is_none());
}

/// The space was there when the file started, and another upload has taken it.
mod a_disk_that_fills_up_meanwhile {
    use super::*;

    fn set_room(room_file: &Path, room: usize) {
        fs::write(room_file, room.to_string()).unwrap();
    }

    fn room_file(place: &Place) -> PathBuf {
        place.path("../.yonder").join(ROOM)
    }

    /// Starts a file while `on_step` runs before each step in which the server copies blocks.
    fn start_during(
        place: &mut Place,
        size: usize,
        copies: &[CopiedBlocks],
        on_step: impl Fn() + Send + std::marker::Sync + 'static,
    ) -> Vec<FailedPath> {
        let id = PathBuf::from(&place.sync.staging.id);
        test_moments::set(&id, Some(Arc::new(move |_| on_step())));
        let failed = start(place, size, copies);
        test_moments::set(&id, None);
        failed.unwrap()
    }

    #[test]
    fn ends_the_file() {
        let mut place = with_old(b"");
        start(&mut place, 20, &[]).unwrap();
        add(&mut place, b"content").unwrap();
        assert_eq!(staged_count(&place), 1);

        set_room(&room_file(&place), 0);
        let failed = add(&mut place, b"content").unwrap();
        assert!(matches!(failed[0].reason, FailureReason::DiskFull(_)));
        assert_eq!(staged_count(&place), 0);
    }

    #[test]
    fn ends_the_file_while_the_server_copies_blocks() {
        let old = noise(1, 100_000);
        let mut place = with_old(&old);
        let room_file = room_file(&place);
        let fill = move || set_room(&room_file, 0);
        let failed = start_during(&mut place, old.len(), &[blocks(0..13, 0)], fill);
        assert!(matches!(failed[0].reason, FailureReason::DiskFull(_)));
        assert_eq!(staged_count(&place), 0);
    }

    /// The server copies short ranges in several steps, and what it has copied before takes up space.
    #[test]
    fn needs_no_more_room_for_many_copied_ranges_than_for_the_file() {
        let copies: Vec<_> = (0..1024)
            .map(|number| blocks(number..number + 1, 0))
            .collect();
        let size = copies.len() * LENGTH;

        let mut place = with_old(&noise(1, LENGTH));
        set_room(&room_file(&place), size);
        assert_eq!(start(&mut place, size, &copies).unwrap(), []);
    }
}

/// The client times out a request that reports no progress.
#[test]
fn copying_counts_as_progress() {
    let old = noise(1, 3 * READ_LENGTH as usize);
    let mut place = with_old(b"");
    let steps = Steps::default();
    let announced = Announced {
        path: path("file"),
        size: old.len() as u64,
        block_length: LENGTH as u64,
        copies: vec![blocks(0..96, 0)],
    };
    let started = Incoming::start(
        announced,
        false,
        Some(&file_with(&old)),
        &mut place.sync.staging,
        &steps,
        None,
    );
    assert!(started.is_ok());
    assert_eq!(steps.count(), 3);
}

/// A power cut can still take the content of a file that was not flushed, so a later comparison has to read
/// it.
#[cfg(has_server)]
#[test]
fn only_a_large_file_that_replaces_ours_is_trusted_afterwards() {
    use crate::sync::blocks::MIN_COMPARED;

    let is_trusted = |mut place: Place, size: u64| {
        let content = noise(2, size as usize);
        start(&mut place, content.len(), &[]).unwrap();
        for part in content.chunks(MAX_CONTENT_LENGTH) {
            add(&mut place, part).unwrap();
        }
        // Longer than a step of the clock on the file systems where we run the tests.
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(end(&mut place, &content).unwrap(), []);
        let record = place.sync.index.get(&path("file")).unwrap().unwrap();
        record.seen.is_some()
    };

    assert!(is_trusted(with_old(b"old"), MIN_COMPARED));
    assert!(!is_trusted(with_old(b"old"), MIN_COMPARED - 1));
    assert!(!is_trusted(Place::new(), MIN_COMPARED));
}

/// The client compares longer blocks when the old version was much larger, or the file is.
#[test]
fn blocks_can_be_longer_than_a_part_of_the_content() {
    let new = noise(1, 2_500_000);
    let mut place = with_old(&new[..1_048_576]);
    for length in [16_384, 524_288, 1_048_576, 1 << 62] {
        let copied_count = (1_048_576 / length) as u32;
        let copies = [blocks(0..copied_count, 0)];
        let copies = if copied_count > 0 { &copies[..] } else { &[] };
        assert_eq!(
            start_with(&mut place, new.len(), length, copies).unwrap(),
            []
        );

        for part in new[copied_count as usize * length as usize..].chunks(MAX_CONTENT_LENGTH) {
            assert_eq!(add(&mut place, part).unwrap(), []);
        }
        assert_eq!(end(&mut place, &new).unwrap(), []);
        assert!(fs::read(place.path("file")).unwrap() == new);
    }
}

mod listed_blocks {
    use super::*;

    fn list(place: &Place, name: &str, size: u64) -> Option<BlockList> {
        let directory = place.directory();
        place
            .sync
            .list_blocks(&directory, &path(name), size)
            .unwrap()
    }

    #[test]
    fn are_those_of_the_file_that_is_there_now() {
        // Several threads share the longer file.
        for length in [0, 100, 100_000, 1_000_000] {
            let old = noise(1, length);
            let place = with_old(&old);
            assert_eq!(list(&place, "file", 5), Some(list_of(&old, LENGTH as u64)));
        }
    }

    #[test]
    fn are_as_long_as_the_larger_version_needs() {
        let old = noise(1, 100_000);
        let place = with_old(&old);
        for size in [0, 1 << 27, 1 << 30, 1 << 50, u64::MAX] {
            let expected = list_of(&old, block_length(size.max(100_000)));
            assert_eq!(list(&place, "file", size), Some(expected), "{size}");
        }
    }

    /// A client could otherwise find out what other files contain.
    #[test]
    fn of_other_files_stay_secret() {
        let place = Place::with(&[
            ("deleted", Wanted::File("old")),
            ("directory", Wanted::Directory),
            ("replaced", Wanted::File("old")),
        ]);
        place.write("someone's", "secret");
        fs::remove_file(place.path("deleted")).unwrap();
        fs::remove_file(place.path("replaced")).unwrap();
        fs::create_dir(place.path("replaced")).unwrap();

        for name in [
            "someone's",
            "deleted",
            "directory",
            "replaced",
            "no/such/file",
        ] {
            assert_eq!(list(&place, name, 100), None, "{name}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn are_not_read_through_links() {
        use std::os::unix::fs::symlink;

        let place = Place::with(&[
            ("directory", Wanted::Directory),
            ("directory/file", Wanted::File("old")),
            ("file", Wanted::File("old")),
        ]);
        let outside = place.path("../outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("file"), "secret").unwrap();

        fs::remove_file(place.path("file")).unwrap();
        symlink("../outside/file", place.path("file")).unwrap();
        fs::remove_dir_all(place.path("directory")).unwrap();
        symlink("../outside", place.path("directory")).unwrap();

        for name in ["file", "directory/file"] {
            assert_eq!(list(&place, name, 100), None, "{name}");
        }
    }
}

/// Windows reports no change time, so no file is trusted right after its move there.
#[cfg(has_server)]
mod metadata_after_the_move {
    use std::{
        path::Path,
        sync::Arc,
        thread::{self, sleep},
        time::{Duration, SystemTime},
    };

    use super::*;
    use crate::{
        server::{
            check::{Learned, check},
            system::{self, Status},
        },
        sync::blocks::MIN_COMPARED,
        test_moments,
    };

    /// Longer than a step of the clock on the file systems where we run the tests.
    const STEP: Duration = Duration::from_millis(20);

    /// A file is only trusted if it was flushed to disk, which takes this size.
    fn new() -> Vec<u8> {
        noise(1, MIN_COMPARED as usize)
    }

    /// Another content of the same size.
    fn edited() -> Vec<u8> {
        noise(2, MIN_COMPARED as usize)
    }

    /// Returns a place with the staged file for `file` complete, but not moved yet.
    fn with_staged() -> Place {
        let mut place = with_old(b"old content");
        start(&mut place, new().len(), &[]).unwrap();
        add(&mut place, &new()).unwrap();
        place
    }

    /// Replaces `file` with [`new`] content, and calls `before_move` with the staged file.
    fn replaced(before_move: impl FnOnce(&File)) -> Place {
        let mut place = with_staged();
        let staging = &place.sync.staging;
        let [name] = &*staging.names().unwrap().into_iter().collect::<Vec<_>>() else {
            panic!("one file is staged");
        };
        before_move(&system::open_for_writing(&staging.directory, name).unwrap());
        assert_eq!(end(&mut place, &new()).unwrap(), []);
        place
    }

    fn status(place: &Place) -> Status {
        let directory = place.directory().directory;
        system::status(&directory, "file").unwrap().unwrap()
    }

    fn is_trusted(place: &Place) -> bool {
        let record = place.sync.index.get(&path("file")).unwrap().unwrap();
        record.seen.is_some()
    }

    fn system_time(nanoseconds: i128) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_nanos(nanoseconds as u64)
    }

    /// Edits `file` and gives it the modification time `modified`.
    fn edit(place: &Place, modified: SystemTime) {
        fs::write(place.path("file"), edited()).unwrap();
        let file = File::options().write(true).open(place.path("file"));
        file.unwrap().set_modified(modified).unwrap();
    }

    /// Compares `file` with the index as a flush does, and keeps what this has confirmed.
    fn has_drifted(place: &Place) -> bool {
        let mut has_drifted = false;
        let mut learned = Learned::default();
        let index = &place.sync.index;
        check(&place.directory(), index, false, &mut learned, |_| {
            has_drifted = true;
            true
        })
        .unwrap();
        index.set_all(&learned.confirmed).unwrap();
        has_drifted
    }

    #[test]
    fn stays_trusted_after_a_comparison() {
        let place = replaced(|_| sleep(STEP));
        assert!(is_trusted(&place));
        assert!(!has_drifted(&place));
        assert!(is_trusted(&place));
    }

    #[test]
    fn shows_an_edit_in_the_same_step_of_the_clock_as_the_move() {
        let place = replaced(|_| sleep(STEP));
        assert!(is_trusted(&place));

        edit(&place, system_time(status(&place).changed));
        assert!(has_drifted(&place));
    }

    /// The clock can reach that time, and an edit then leaves the modification time as it is.
    #[test]
    fn is_not_trusted_with_a_modification_time_in_the_future() {
        let future = SystemTime::now() + Duration::from_secs(60 * 60);
        let place = replaced(|file| file.set_modified(future).unwrap());
        assert!(!is_trusted(&place));

        edit(&place, future);
        assert!(has_drifted(&place));
    }

    /// Another program can edit the file right after the move, before the server looks at it again.
    #[test]
    fn is_not_trusted_after_an_edit_right_after_the_move() {
        let mut place = with_staged();
        sleep(STEP);

        let file = place.path("file");
        let this_test = thread::current().id();
        let edit = move |_| {
            // Other tests reach this moment as well, and this one also reaches it before the move.
            if thread::current().id() == this_test && fs::read(&file).unwrap() == new() {
                fs::write(&file, edited()).unwrap();
                sleep(STEP);
                // Moves the change time on, so that only the new modification time gives the edit away.
                fs::set_permissions(&file, fs::metadata(&file).unwrap().permissions()).unwrap();
            }
        };
        test_moments::set(Path::new("my-project"), Some(Arc::new(edit)));
        assert_eq!(end(&mut place, &new()).unwrap(), []);
        test_moments::set(Path::new("my-project"), None);

        assert!(status(&place).is_settled());
        assert!(!is_trusted(&place));
        assert!(has_drifted(&place));
    }
}
