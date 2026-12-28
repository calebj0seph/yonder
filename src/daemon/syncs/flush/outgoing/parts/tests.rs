use crate::daemon::syncs::flush::tests::TIME_LIMIT;
use crate::sync::{index::ContentId, source::Stat};
use std::{fs, thread};

use super::*;
use crate::{
    daemon::syncs::flush::outgoing::{
        Outgoing, Sent, Unread,
        tests::{CHANGED, Place, path},
    },
    sync::chunks::{MAX_LENGTH, tests::noise},
};

/// What a server got.
#[derive(Default)]
struct Received {
    transfers: Vec<Transfer>,
    recipe: Vec<Chunk>,
    /// The number of chunks in each message with a part of the recipe.
    recipe_parts: Vec<usize>,
    /// The content since the last start of the file.
    content: Vec<u8>,
    end: Option<Entry>,
}

/// Sends the file `a` to a server that needs the chunks that `answer` returns. It gets the recipe and the
/// number of the attempt.
fn send(place: &Place, mut answer: impl FnMut(&[Chunk], usize) -> ChunkSet) -> (Sent, Received) {
    let (sender, plan, mut queues) = place.sender(CHANGED, &["a"], true, 1);
    let sending = thread::spawn(move || sender.send(plan).unwrap());
    let mut received = Received::default();
    while let Some(Outgoing { request, step }) = queues.outgoing.blocking_recv() {
        match request {
            Request::StartFile { transfer, .. } => {
                received.transfers.push(transfer);
                received.recipe.clear();
                received.recipe_parts.clear();
                received.content.clear();
            }
            Request::AddToRecipe { chunks, .. } => {
                received.recipe_parts.push(chunks.len());
                received.recipe.extend(chunks);
            }
            Request::FileData { content, .. } => {
                received.content.extend(content.decompress().unwrap());
            }
            Request::EndFile { entry, .. } => received.end = Some(entry),
            request => panic!("{request:?}"),
        }
        if step == Step::EndRecipe {
            let needed = answer(&received.recipe, received.transfers.len());
            queues.missing.blocking_send(needed.into()).unwrap();
        }
    }
    (sending.join().unwrap(), received)
}

fn set(positions: impl IntoIterator<Item = usize>) -> ChunkSet {
    let mut set = ChunkSet::default();
    for position in positions {
        set.insert(position);
    }
    set
}

#[test]
fn only_the_chunks_that_the_server_needs_are_sent() {
    let place = Place::new();
    let content = noise(1, 1_000_000);
    place.write("a", &content);
    let (sent, received) = send(&place, |_, _| set([1, 3, 4]));
    let entry = Entry::file(ContentId::of(&content));
    assert_eq!(received.end, Some(entry));
    assert_eq!(sent.newer, []);
    let chunks: Vec<_> = chunks::split(&*content).map(Result::unwrap).collect();
    let recipe = chunks.iter().map(|chunk| Chunk::of(chunk));
    assert!(received.recipe.into_iter().eq(recipe));
    let expected = [&*chunks[1], &chunks[3], &chunks[4]].concat();
    assert!(received.content == expected);
}

#[test]
fn a_recipe_takes_as_many_messages_as_it_needs() {
    let place = Place::new();
    for (length, expected) in [(700_000, &[2, 2, 2, 2][..]), (500_000, &[2, 2, 1])] {
        place.write("a", &noise(1, length));
        let (_, received) = send(&place, |_, _| ChunkSet::default());
        assert_eq!(received.recipe_parts, expected);
        assert!(received.end.is_some());
    }
}

/// A server can say anything.
#[test]
fn a_set_of_chunks_that_do_not_exist_sends_the_file_once() {
    let place = Place::new();
    let content = noise(1, 300_000);
    place.write("a", &content);
    let (_, received) = send(&place, |_, _| set(0..100_000));
    assert!(received.content == content);
}

/// The server would otherwise get a mixture of two versions.
#[test]
fn a_file_that_changes_after_its_recipe_is_given_up() {
    let place = Place::new();
    place.write("a", &noise(1, 300_000));
    let (sent, received) = send(&place, |recipe, _| {
        // The first message can have less than all chunks before the changed one.
        let mut content = noise(1, 300_000);
        *content.last_mut().unwrap() ^= 1;
        place.write("a", &content);
        set(0..recipe.len())
    });
    assert_eq!(received.transfers.len(), 1);
    assert_eq!(received.end, None);
    assert_eq!(sent.unread, [(path("a"), Unread::Changing)]);
    let has_got_any = !received.content.is_empty();
    assert_eq!(sent.given_up, vec![path("a"); usize::from(has_got_any)]);
}

/// The recipe could be a mixture of two versions.
#[test]
fn a_file_that_is_not_what_the_scan_saw_has_no_recipe() {
    let place = Place::new();
    place.write("a", &noise(1, 300_000));
    let (_, plan, _queues) = place.sender(CHANGED, &["a"], true, 1);
    let read = |content: &[u8]| {
        place.write("a", content);
        let mut file = fs::File::open(place.root().join("a")).unwrap();
        Recipe::read(&plan.puts[0], &mut file, 300_000, || true)
    };
    for changed in [noise(2, 300_000), noise(1, 299_999)] {
        assert!(matches!(read(&changed), Ok(Reading::Changed)));
    }
    let longer = [noise(1, 300_000), noise(2, 1000)].concat();
    assert!(matches!(read(&longer), Ok(Reading::Complete(_))));
}

/// Someone can wait for the end of the thread, for example to stop the sync.
#[test]
fn a_file_that_nobody_wants_any_more_is_not_read_to_its_end() {
    let place = Place::new();
    place.write("a", &noise(1, 1_000_000));
    let (mut sender, plan, queues) = place.sender(CHANGED, &["a"], true, 1);
    drop(queues);
    let mut file = fs::File::open(place.root().join("a")).unwrap();
    let before = Stat::of(&file.metadata().unwrap()).unwrap();
    let sent = sender.send_large_file(&plan.puts[0], file.try_clone().unwrap(), before);
    assert!(matches!(
        sent,
        Err(Failure::Interrupted(Interrupted::Closed))
    ));
    // Both handles have the same position. The first chunk takes one full buffer.
    assert!(file.stream_position().unwrap() <= MAX_LENGTH as u64);
}

#[test]
fn a_file_with_too_many_chunks_is_sent_whole() {
    let place = Place::new();
    let size = (MAX_CHUNKS + 1) * MAX_LENGTH;
    let file = fs::File::create(place.root().join("a")).unwrap();
    file.set_len(size as u64).unwrap();
    let (_, received) = send(&place, |_, _| panic!("the server gets no recipe"));
    assert_eq!(received.transfers, [Transfer::Whole]);
    assert_eq!(received.content.len(), size);
}

/// The answer to the start of the file has the reason.
#[test]
fn a_recipe_ends_early_when_the_server_refuses_the_file() {
    let place = Place::new();
    let content = noise(1, 1_500_000);
    place.write("a", &content);
    let (sender, plan, mut queues) = place.sender(CHANGED, &["a"], true, 1);
    let sending = thread::spawn(move || sender.send(plan).unwrap());
    let mut chunk_count = 0;
    while let Some(Outgoing { request, step }) = queues.outgoing.blocking_recv() {
        if let Request::AddToRecipe { chunks, .. } = request {
            // One more message can wait in the queue, and another for its place there.
            place.refuse(1);
            chunk_count += chunks.len();
        }
        assert!(![Step::EndRecipe, Step::EndFile(1)].contains(&step));
    }
    sending.join().unwrap();
    assert!((2..=6).contains(&chunk_count), "{chunk_count}");
}

#[test]
fn nothing_follows_the_recipe_of_a_refused_file() {
    let place = Place::new();
    place.write("a", &noise(1, 300_000));
    let (_, received) = send(&place, |_, _| {
        place.refuse(1);
        ChunkSet::default()
    });
    assert_eq!(received.end, None);
}

#[test]
fn the_chunks_end_early_when_the_server_refuses_the_file() {
    let place = Place::new();
    place.write("a", &noise(1, 3_000_000));
    let (sender, plan, mut queues) = place.sender(CHANGED, &["a"], true, 1);
    let sending = thread::spawn(move || sender.send(plan).unwrap());
    let (mut chunk_count, mut part_count) = (0, 0);
    while let Some(Outgoing { request, step }) = queues.outgoing.blocking_recv() {
        match request {
            Request::AddToRecipe { chunks, .. } => chunk_count += chunks.len(),
            Request::FileData { .. } => {
                // One more message can wait in the queue, and another for its place there.
                place.refuse(1);
                part_count += 1;
            }
            Request::StartFile { .. } => {}
            request => panic!("{request:?}"),
        }
        if step == Step::EndRecipe {
            queues
                .missing
                .blocking_send(set(0..chunk_count).into())
                .unwrap();
        }
    }
    sending.join().unwrap();
    assert!((1..=3).contains(&part_count), "{part_count}");
}

/// The thread would otherwise keep the file open for ever. A message that arrives while the connection breaks
/// can stay in the queue.
#[test]
fn a_lost_connection_ends_the_wait_for_the_missing_chunks() {
    let place = Place::new();
    place.write("a", &noise(1, 300_000));
    let (sender, plan, queues) = place.sender(CHANGED, &["a"], true, 1000);
    let (ended, end) = std::sync::mpsc::channel();
    thread::spawn(move || ended.send(sender.send(plan)).unwrap());
    drop(queues.missing);
    let sent = end.recv_timeout(TIME_LIMIT).unwrap();
    assert_eq!(sent.unwrap_err(), Interrupted::Closed);
    drop(queues.outgoing);
}
