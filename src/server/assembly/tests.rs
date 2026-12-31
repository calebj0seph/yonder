use std::{cell::RefCell, fs, ops::Range, sync::Arc};

use proptest::{collection::vec, prelude::*};
use tokio::sync::Semaphore;

use super::*;
use crate::{
    creation_time,
    protocol::{
        content::{Compressed, MAX_CONTENT_LENGTH},
        message::Transfer,
        recipe::MAX_CHUNKS,
    },
    server::{
        apply::tests::{Place, Wanted, path},
        index::IndexError,
        staging::ROOM,
    },
    sync::{
        chunks::{MAX_LENGTH, tests::noise},
        index::ContentId,
    },
};

/// Splits `content` into chunks and builds their recipe the same way the client does.
fn split(content: &[u8]) -> (Vec<Chunk>, Vec<Vec<u8>>) {
    let contents: Vec<_> = chunks::split(content).map(Result::unwrap).collect();
    let recipe = contents.iter().map(|content| Chunk::of(content)).collect();
    (recipe, contents)
}

fn chunk(length: u32) -> Chunk {
    Chunk {
        content: ContentId([0; 32]),
        length,
    }
}

fn room(chunk_count: u32) -> OwnedSemaphorePermit {
    let room = Arc::new(Semaphore::new(MAX_CHUNKS));
    room.try_acquire_many_owned(chunk_count).unwrap()
}

/// Starts a file at the path `file`, and sends its recipe in one message.
fn start(place: &mut Place, size: u64, recipe: &[Chunk]) -> Result<ChunkSet, IndexError> {
    let directory = place.directory();
    let transfer = Transfer::Missing {
        chunk_count: recipe.len() as u32,
    };

    place
        .sync
        .start_file(&directory, path("file"), size, transfer, &place.recipe_room)?;

    let (missing, _) = place.sync.add_to_recipe(&directory, recipe)?;
    Ok(missing)
}

fn add(place: &mut Place, content: &[u8]) -> Result<(), IndexError> {
    let directory = place.directory();
    let content = Compressed::new(content);
    place.sync.add_to_file(&directory, &content).map(drop)
}

/// Finishes `file` with `content`'s hash and saves what this has confirmed, as a worker does. Returns whether
/// the file was placed without per-path failures.
fn end(place: &mut Place, content: &[u8]) -> Result<bool, IndexError> {
    let entry = Entry::file(ContentId::of(content));
    let directory = place.directory();
    let ended = place.sync.end_file(&directory, entry)?;
    place.sync.index.set_all(&ended.confirmed)?;
    Ok(ended.failed.is_empty())
}

/// Transfers `new` to `file` using chunk comparison and returns the total missing bytes sent.
fn send(place: &mut Place, new: &[u8]) -> usize {
    let (recipe, contents) = split(new);
    let missing = start(place, new.len() as u64, &recipe).unwrap();

    let mut sent = 0;
    for (position, content) in contents.iter().enumerate() {
        if missing.contains(position) {
            add(place, content).unwrap();
            sent += content.len();
        }
    }

    assert!(end(place, new).unwrap());
    sent
}

/// Creates a `Place` whose existing `file` on disk holds `old`.
fn with_old(old: &[u8]) -> Place {
    let place = Place::with(&[("file", Wanted::File("older"))]);
    fs::write(place.path("file"), old).unwrap();
    place
}

fn staged_count(place: &Place) -> usize {
    place.sync.staging.directory.entries().unwrap().count()
}

/// Synthetic edit applied to a file buffer, with offsets wrapped to the file's length.
#[derive(Clone, Debug)]
enum Change {
    Overwrite(usize, usize),
    Insert(usize, usize),
    Delete(usize, usize),
    /// Appends a slice of the file to its end.
    Repeat(usize, usize),
}

impl Change {
    fn apply(&self, content: &mut Vec<u8>) {
        let length = content.len();
        let range = |start: usize, count: usize| -> Range<usize> {
            let start = start % (length + 1);
            start..(start + count).min(length)
        };

        match *self {
            Self::Overwrite(start, count) => content[range(start, count)].fill(7),
            Self::Insert(start, count) => {
                let start = range(start, 0).start;
                content.splice(start..start, noise(3, count));
            }
            Self::Delete(start, count) => drop(content.drain(range(start, count))),
            Self::Repeat(start, count) => content.extend_from_within(range(start, count)),
        }
    }
}

fn change() -> impl Strategy<Value = Change> {
    // Bias start positions towards the start and end of the file.
    let start = || prop_oneof![Just(0), Just(usize::MAX), 0..2 * MAX_LENGTH];
    let count = || prop_oneof![Just(1_usize), 0..MAX_LENGTH];

    prop_oneof![
        (start(), count()).prop_map(|(start, count)| Change::Overwrite(start, count)),
        (start(), count()).prop_map(|(start, count)| Change::Insert(start, count)),
        (start(), count()).prop_map(|(start, count)| Change::Delete(start, count)),
        (start(), count()).prop_map(|(start, count)| Change::Repeat(start, count)),
    ]
}

/// Generates file sizes biased towards chunk size boundaries.
fn size() -> impl Strategy<Value = usize> {
    let near = |limit: usize| limit - 2..limit + 3;
    prop_oneof![
        Just(0),
        near(16 * 1024),
        near(64 * 1024),
        near(MAX_LENGTH),
        near(2 * MAX_LENGTH),
        0..2 * MAX_LENGTH,
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn a_file_is_what_the_client_has_whatever_the_old_version_was(
        size in size(),
        is_sparse in any::<bool>(),
        changes in vec(change(), 0..4),
    ) {
        thread_local! {
            // Reuse one `Place` per thread because creating it is slower than running a single test case.
            static PLACE: RefCell<Place> = RefCell::new(with_old(b""));
        }

        let old = if is_sparse { vec![0; size] } else { noise(1, size) };
        let mut new = old.clone();
        for change in &changes {
            change.apply(&mut new);
        }

        prop_assume!(!new.is_empty());

        PLACE.with_borrow_mut(|place| {
            fs::write(place.path("file"), &old).unwrap();
            let sent = send(place, &new);

            assert!(fs::read(place.path("file")).unwrap() == new);
            assert_eq!(staged_count(place), 0);
            if new == old {
                assert_eq!(sent, 0);
            }
        });
    }
}

#[test]
fn only_what_the_old_version_lacks_is_missing() {
    let old = noise(1, 1_000_000);
    let mut new = old.clone();
    new[500_000] ^= 1;
    let mut place = with_old(&old);

    let sent = send(&mut place, &new);
    assert!((1..=MAX_LENGTH).contains(&sent), "{sent}");
}

#[test]
fn a_chunk_that_comes_often_is_missing_once() {
    let mut new = vec![7; 10 * MAX_LENGTH];
    new.extend(noise(1, 1000));
    let mut place = with_old(b"nothing of it");

    assert_eq!(send(&mut place, &new), MAX_LENGTH + 1000);
    assert!(fs::read(place.path("file")).unwrap() == new);
}

#[test]
fn everything_is_missing_without_an_old_version_that_can_be_read() {
    let new = noise(1, 100_000);
    let changes: [fn(&Place); 2] = [
        |place| fs::remove_file(place.path("file")).unwrap(),
        |place| {
            fs::remove_file(place.path("file")).unwrap();
            fs::create_dir(place.path("file")).unwrap();
        },
    ];

    for change in changes {
        let mut place = with_old(&new);
        change(&place);

        assert_eq!(send(&mut place, &new), new.len());
        assert!(fs::read(place.path("file")).unwrap() == new);
    }
}

/// Reusing chunks from an unowned file would let the client learn what is in it.
#[test]
fn someone_elses_file_is_no_old_version() {
    let mut place = Place::new();
    let content = noise(1, 300_000);
    fs::write(place.path("file"), &content).unwrap();
    let created = creation_time::at(&place.path("file")).unwrap();

    assert_eq!(send(&mut place, &content), content.len());

    // The file has the right content, so it stays and becomes ours.
    assert_eq!(creation_time::at(&place.path("file")), Some(created));
    assert!(place.sync.index.get(&path("file")).unwrap().is_some());
}

/// The space was there when the file started, and another upload has taken it.
#[test]
fn a_disk_that_fills_up_meanwhile_ends_the_file() {
    let content = noise(1, 3 * MAX_LENGTH);
    let (recipe, contents) = split(&content);
    let mut place = with_old(b"");

    start(&mut place, content.len() as u64, &recipe).unwrap();
    add(&mut place, &contents[0]).unwrap();
    assert_eq!(staged_count(&place), 1);

    fs::write(place.path("../.yonder").join(ROOM), "0").unwrap();
    add(&mut place, &contents[1]).unwrap();
    assert_eq!(staged_count(&place), 0);
}

/// The client times out a request that reports no progress, and a file can repeat the same chunk a million
/// times.
#[test]
fn each_place_of_a_chunk_counts_as_a_step() {
    let mut place = with_old(b"");
    let steps = Steps::default();
    let mut recipe = Recipe::new(path("file"), 500, room(MAX_CHUNKS as u32));
    recipe.add(&[Chunk::of(b"chunk"); 100]).unwrap();

    let old = Some(io::empty());
    let (mut assembly, _) = Assembly::start(recipe, old, &mut place.sync.staging, &steps).unwrap();

    assembly.add(b"chunk", &place.sync.staging, &steps).unwrap();
    assert_eq!(steps.count(), 100);
}

/// Simulates the old file being truncated or hitting an I/O error partway through reading.
#[test]
fn an_old_version_that_cannot_be_read_to_its_end_gives_what_came_before() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("the disk is broken"))
        }
    }

    let content = noise(1, 3 * MAX_LENGTH);
    let (chunks, _) = split(&content);
    let mut recipe = Recipe::new(path("file"), content.len() as u64, room(MAX_CHUNKS as u32));
    recipe.add(&chunks).unwrap();

    let mut place = with_old(b"");
    let old = Some(content[..2 * MAX_LENGTH].chain(Broken));
    let steps = Steps::default();
    let (_, missing) = Assembly::start(recipe, old, &mut place.sync.staging, &steps).unwrap();

    assert!(!missing.contains(0));
    assert!(missing.contains(chunks.len() - 1));
}

#[test]
fn a_file_that_is_given_up_takes_up_no_space() {
    let mut place = with_old(b"old");
    start(&mut place, 3, &[Chunk::of(b"new")]).unwrap();
    assert_eq!(staged_count(&place), 1);

    place.sync.give_up_file();
    assert_eq!(staged_count(&place), 0);
}

/// The client can have sent the recipe before learning that `StartFile` was blocked.
#[test]
fn a_file_that_is_blocked_can_still_arrive() {
    let mut place = Place::new();
    place.write("file", "someone's");
    let recipe = [Chunk::of(b"new")];

    for _ in 0..2 {
        let missing = start(&mut place, 3, &recipe).unwrap();
        assert_eq!(missing, ChunkSet::default());

        assert!(end(&mut place, b"new").unwrap());
        assert_eq!(place.read("file"), "someone's");
    }
}

mod a_client_that_breaks_the_rules {
    use super::*;

    #[test]
    fn cannot_send_a_recipe_for_another_size() {
        let mut place = with_old(b"old");
        assert!(start(&mut place, 10, &[chunk(11)]).is_err());
        assert!(start(&mut place, 10, &[chunk(u32::MAX), chunk(u32::MAX)]).is_err());

        start(&mut place, 10, &[chunk(9)]).unwrap();
        assert!(add(&mut place, b"content").is_err());

        start(&mut place, 10, &[chunk(9)]).unwrap();
        assert!(end(&mut place, b"content").is_err());

        assert_eq!(place.read("file"), "old");
    }

    #[test]
    fn cannot_announce_more_chunks_than_the_limit() {
        let mut place = with_old(b"old");
        assert!(start(&mut place, 1000, &[chunk(1); MAX_CHUNKS + 1]).is_err());
    }

    #[test]
    fn cannot_send_more_chunks_than_it_announced() {
        let mut place = with_old(b"old");
        let directory = place.directory();
        start(&mut place, 1000, &[chunk(1); 5]).unwrap();

        assert!(place.sync.add_to_recipe(&directory, &[chunk(1)]).is_err());
    }

    #[test]
    fn cannot_change_a_recipe_that_is_complete() {
        let mut place = with_old(b"old");
        start(&mut place, 3, &[Chunk::of(b"new")]).unwrap();

        let directory = place.directory();
        assert!(place.sync.add_to_recipe(&directory, &[]).is_err());
    }

    #[test]
    fn cannot_send_other_lengths_than_those_of_the_recipe() {
        let mut place = with_old(b"old");
        for content in [&b"ne"[..], b"newer"] {
            start(&mut place, 3, &[Chunk::of(b"new")]).unwrap();
            assert!(add(&mut place, content).is_err());
        }
    }

    /// Unwritten regions of a sparse staged file read as zeros, so missing chunks must fail verification.
    #[test]
    fn cannot_leave_a_gap() {
        let mut place = with_old(b"old");
        let new = [noise(1, MAX_LENGTH), b"new".to_vec()].concat();
        let (recipe, _) = split(&new);
        start(&mut place, new.len() as u64, &recipe).unwrap();

        assert!(!end(&mut place, &new).unwrap());
        assert_eq!(place.read("file"), "old");
        assert_eq!(staged_count(&place), 0);
    }

    /// Recipe chunk hashes are untrusted client claims, so the server must verify the assembled file's hash.
    #[test]
    fn cannot_put_other_content_into_the_place() {
        let mut place = with_old(b"old");
        let recipe = [chunk(1), chunk(0), chunk(2), chunk(1)];
        start(&mut place, 4, &recipe).unwrap();
        let _ = add(&mut place, b"n");

        assert!(!end(&mut place, b"new!").unwrap());
        assert_eq!(place.read("file"), "old");
    }

    /// A chunk larger than `MAX_CONTENT_LENGTH` cannot fit in one `FileData` message, so the transfer can
    /// never finish.
    #[test]
    fn cannot_make_the_server_wait_for_a_chunk_of_any_length() {
        let mut place = with_old(b"old");
        let length = MAX_CONTENT_LENGTH as u32 + 1;
        start(&mut place, u64::from(length), &[chunk(length)]).unwrap();

        assert!(add(&mut place, &[0; MAX_CONTENT_LENGTH]).is_err());
    }
}

/// Windows reports no change time, so no file is trusted right after its move there.
#[cfg(has_server)]
mod metadata_after_the_move {
    use std::{
        path::Path,
        thread::{self, sleep},
        time::{Duration, SystemTime},
    };

    use super::*;
    use crate::{
        server::{
            check::{Learned, check},
            system::{self, Status},
        },
        test_moments,
    };

    /// Longer than a step of the clock on the file systems where we run the tests.
    const STEP: Duration = Duration::from_millis(20);

    const NEW: &str = "new content";
    const EDITED: &str = "NEW CONTENT";

    /// Returns a place with the staged file for `file` complete, but not moved yet.
    fn with_staged() -> Place {
        let mut place = with_old(b"old content");
        let (recipe, _) = split(NEW.as_bytes());
        start(&mut place, NEW.len() as u64, &recipe).unwrap();
        add(&mut place, NEW.as_bytes()).unwrap();
        place
    }

    /// Replaces `file` with [`NEW`], and calls `before_move` with the staged file.
    fn replaced(before_move: impl FnOnce(&File)) -> Place {
        let mut place = with_staged();
        let staging = &place.sync.staging;
        let [name] = &*staging.names().unwrap().into_iter().collect::<Vec<_>>() else {
            panic!("one file is staged");
        };
        before_move(&system::open_for_writing(&staging.directory, name).unwrap());
        assert!(end(&mut place, NEW.as_bytes()).unwrap());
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
        fs::write(place.path("file"), EDITED).unwrap();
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
            if thread::current().id() == this_test && fs::read_to_string(&file).unwrap() == NEW {
                fs::write(&file, EDITED).unwrap();
                sleep(STEP);
                // Moves the change time on, so that only the new modification time gives the edit away.
                fs::set_permissions(&file, fs::metadata(&file).unwrap().permissions()).unwrap();
            }
        };
        test_moments::set(Path::new("my-project"), Some(Arc::new(edit)));
        assert!(end(&mut place, NEW.as_bytes()).unwrap());
        test_moments::set(Path::new("my-project"), None);

        assert!(status(&place).is_settled());
        assert!(!is_trusted(&place));
        assert!(has_drifted(&place));
    }

    /// A power cut can still take the content of such a file, so a later comparison has to read it.
    #[test]
    fn is_not_trusted_for_a_file_that_arrived_as_a_whole() {
        let mut place = with_old(b"old content");
        let directory = place.directory();
        let room = Arc::clone(&place.recipe_room);
        let size = NEW.len() as u64;
        let sync = &mut place.sync;
        sync.start_file(&directory, path("file"), size, Transfer::whole(size), &room)
            .unwrap();
        add(&mut place, NEW.as_bytes()).unwrap();
        sleep(STEP);
        assert!(end(&mut place, NEW.as_bytes()).unwrap());
        assert!(status(&place).is_settled());
        assert!(!is_trusted(&place));
    }
}
