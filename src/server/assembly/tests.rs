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
    let recipe = contents.iter().map(|content| Chunk::of(content));
    (recipe.collect(), contents)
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

/// Finishes `file` with `content`'s hash and returns whether it was placed without per-path failures.
fn end(place: &mut Place, content: &[u8]) -> Result<bool, IndexError> {
    let entry = Entry::file(ContentId::of(content));
    let directory = place.directory();
    let ended = place.sync.end_file(&directory, entry, &mut Vec::new())?;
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
    let mut recipe = Recipe::new(path("file"), 500, None, room(MAX_CHUNKS as u32));
    recipe.add(&[Chunk::of(b"chunk"); 100]).unwrap();

    let old = Some(io::empty());
    let started = Assembly::start(recipe, old, &mut place.sync.staging, &steps);
    let (mut assembly, _) = started.unwrap();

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
    let mut recipe = Recipe::new(
        path("file"),
        content.len() as u64,
        None,
        room(MAX_CHUNKS as u32),
    );
    recipe.add(&chunks).unwrap();

    let mut place = with_old(b"");
    let old = Some(content[..2 * MAX_LENGTH].chain(Broken));
    let steps = Steps::default();
    let started = Assembly::start(recipe, old, &mut place.sync.staging, &steps);
    let (_, missing) = started.unwrap();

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

/// Bulk connections write directly to a client-chosen staging filename, so the server must prevent reuse and
/// reject size mismatches.
#[test]
fn a_file_of_other_connections_needs_its_length_and_a_name_of_its_own() {
    let (mut place, name, steps) = (Place::new(), Id::random(), Steps::default());
    let mut start = || {
        let mut recipe = Recipe::new(path("file"), 3, Some(name.clone()), room(1));
        recipe.add(&[Chunk::of(b"new")]).unwrap();
        Assembly::start(recipe, None::<io::Empty>, &mut place.sync.staging, &steps)
    };

    let (assembly, _) = start().unwrap();
    assert!(start().is_err());

    assembly.file.set_len(1024 * 1024).unwrap();
    let entry = Entry::file(ContentId::of(b"new"));
    let checked = assembly.check(&entry, &place.sync.staging, &steps);
    assert!(checked.unwrap().is_err());

    // Size check failed before reading any bytes from the file.
    assert_eq!(steps.count(), 0);
}
