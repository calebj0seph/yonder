use std::{
    sync::atomic::{AtomicBool, Ordering},
    task::Wake,
};

use tokio::time::advance;

use super::*;

const ONE: ConnectionId = ConnectionId(0);
const OTHER: ConnectionId = ConnectionId(1);
static PIECE: [u8; MAX_PIECE_LENGTH] = [0; MAX_PIECE_LENGTH];

fn two_connections() -> Outgoing {
    let mut outgoing = Outgoing::default();
    for id in [ONE, OTHER] {
        outgoing.add(id, true, Arc::default());
    }
    outgoing
}

/// Writes everything that waits for a connection and returns the numbers of the pieces.
fn write(outgoing: &mut Outgoing, id: ConnectionId) -> Vec<u64> {
    let written = std::iter::from_fn(|| outgoing.next_to_write(id));
    written.map(|(number, _)| number).collect()
}

fn acknowledge(outgoing: &mut Outgoing, id: ConnectionId, received: u64) {
    let acknowledgement = Acknowledgement {
        received,
        delivered: 0,
    };
    outgoing.acknowledge(id, acknowledgement).unwrap();
}

/// A writer that waits for room.
#[derive(Default)]
struct Waiting {
    is_woken: AtomicBool,
}

impl Wake for Waiting {
    fn wake(self: Arc<Self>) {
        self.is_woken.store(true, Ordering::Relaxed);
    }
}

/// Runs `action` while a writer waits for room, and returns whether that wakes the writer.
fn wakes_the_writer(outgoing: &mut Outgoing, action: impl FnOnce(&mut Outgoing)) -> bool {
    let writer = Arc::new(Waiting::default());
    outgoing.writer_waker = Some(Arc::clone(&writer).into());
    action(outgoing);
    writer.is_woken.load(Ordering::Relaxed)
}

#[tokio::test(start_paused = true)]
async fn gives_a_piece_to_the_connection_with_the_most_room() {
    let mut outgoing = two_connections();
    outgoing.push(&[0; 1000]).unwrap();
    outgoing.push(&[0; 10]).unwrap();
    outgoing.push(&[0; 10]).unwrap();

    assert_eq!(write(&mut outgoing, ONE), [0]);
    assert_eq!(write(&mut outgoing, OTHER), [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn lets_a_connection_hold_more_when_it_carries_more() {
    let mut outgoing = two_connections();
    let mut held = Vec::new();
    let mut received = [0, 0];
    for _ in 0..4 {
        while outgoing.push(&PIECE).is_some() {}
        for (id, received) in [ONE, OTHER].into_iter().zip(&mut received) {
            let count = write(&mut outgoing, id).len() as u64;
            *received += count;
            held.push(count);
        }

        advance(Duration::from_millis(100)).await;
        for (id, received) in [ONE, OTHER].into_iter().zip(received) {
            let delivered = outgoing.next;
            let acknowledgement = Acknowledgement {
                received,
                delivered,
            };
            outgoing.acknowledge(id, acknowledgement).unwrap();
        }
    }

    // One piece in 100 ms allows five, which is what the connection then carries in half a second.
    assert_eq!(held[..4], [1, 1, 5, 5]);
    assert!(held.is_sorted(), "{held:?}");
    assert!(held[6] >= 4 * held[0], "{held:?}");
}

#[tokio::test(start_paused = true)]
async fn finds_no_slow_connection_when_all_are_equally_late() {
    let mut outgoing = two_connections();
    while outgoing.push(&PIECE).is_some() {}
    write(&mut outgoing, ONE);
    write(&mut outgoing, OTHER);

    advance(Duration::from_secs(5)).await;
    outgoing.relieve_slow_connections();
    let usable = [ONE, OTHER].map(|id| outgoing.connections[&id].is_usable());
    assert_eq!(usable, [true, true]);
}

#[tokio::test(start_paused = true)]
async fn gives_the_pieces_of_a_lost_connection_to_another_at_once() {
    let mut outgoing = two_connections();
    outgoing.push(b"lost").unwrap();
    assert_eq!(write(&mut outgoing, ONE), [0]);

    outgoing.remove(ONE);
    assert_eq!(write(&mut outgoing, OTHER), [0]);
}

#[tokio::test(start_paused = true)]
async fn wakes_the_writer_when_a_connection_is_added_or_confirmed() {
    let mut outgoing = Outgoing::default();
    outgoing.add(ONE, true, Arc::default());

    let add = |outgoing: &mut Outgoing| outgoing.add(OTHER, false, Arc::default());
    assert!(wakes_the_writer(&mut outgoing, add), "when added");
    let confirm = |outgoing: &mut Outgoing| outgoing.confirm(OTHER);
    assert!(wakes_the_writer(&mut outgoing, confirm), "when confirmed");
}

#[tokio::test(start_paused = true)]
async fn gives_up_a_connection_that_the_other_side_never_reads() {
    let mut outgoing = Outgoing::default();
    outgoing.add(ONE, true, Arc::default());
    outgoing.add(OTHER, false, Arc::default());

    advance(SILENCE_LIMIT - Duration::from_millis(1)).await;
    assert!(outgoing.unusable_for_too_long().is_empty());
    advance(Duration::from_millis(1)).await;
    assert_eq!(outgoing.unusable_for_too_long(), [OTHER]);

    outgoing.confirm(OTHER);
    assert!(outgoing.unusable_for_too_long().is_empty());
}

#[tokio::test(start_paused = true)]
async fn measures_how_long_the_writer_waits_for_room() {
    let mut outgoing = two_connections();
    while outgoing.push(&PIECE).is_some() {}
    advance(Duration::from_secs(1)).await;
    assert_eq!(outgoing.push(&PIECE), None);
    assert_eq!(outgoing.progress().waited, Duration::from_secs(1));

    write(&mut outgoing, ONE);
    acknowledge(&mut outgoing, ONE, 1);
    outgoing.push(b"last").unwrap();
    advance(Duration::from_secs(5)).await;
    assert_eq!(outgoing.progress().waited, Duration::from_secs(1));
}

mod slow_connection {
    use super::*;

    /// Two connections that each hold a piece, of which `ONE` has become slow.
    async fn slow() -> Outgoing {
        let mut outgoing = two_connections();
        outgoing.push(b"slow").unwrap();
        outgoing.push(b"fast").unwrap();
        assert_eq!(write(&mut outgoing, ONE), [0]);
        assert_eq!(write(&mut outgoing, OTHER), [1]);
        advance(Duration::from_millis(100)).await;
        acknowledge(&mut outgoing, OTHER, 1);

        advance(Duration::from_secs(1)).await;
        outgoing.relieve_slow_connections();
        outgoing
    }

    #[tokio::test(start_paused = true)]
    async fn has_its_pieces_sent_again_before_new_ones() {
        let mut outgoing = two_connections();
        outgoing.push(&PIECE).unwrap();
        assert_eq!(write(&mut outgoing, ONE), [0]);
        advance(Duration::from_secs(2)).await;
        outgoing.push(&PIECE).unwrap();
        assert_eq!(write(&mut outgoing, OTHER), [1]);

        outgoing.relieve_slow_connections();
        assert_eq!(outgoing.push(b"new"), None);

        acknowledge(&mut outgoing, OTHER, 1);
        assert_eq!(write(&mut outgoing, OTHER), [0]);
        assert_eq!(outgoing.push(b"new"), None);

        acknowledge(&mut outgoing, OTHER, 2);
        outgoing.push(b"new").unwrap();
        assert_eq!(write(&mut outgoing, OTHER), [2]);
    }

    #[tokio::test(start_paused = true)]
    async fn has_its_pieces_counted_once() {
        let mut outgoing = slow().await;
        assert_eq!(outgoing.progress().arrived, 4);

        assert_eq!(write(&mut outgoing, OTHER), [0]);
        acknowledge(&mut outgoing, OTHER, 2);
        assert_eq!(outgoing.progress().arrived, 8);
        acknowledge(&mut outgoing, ONE, 1);
        assert_eq!(outgoing.progress().arrived, 8);
    }

    #[tokio::test(start_paused = true)]
    async fn is_used_again_when_it_holds_nothing() {
        let mut outgoing = slow().await;
        acknowledge(&mut outgoing, ONE, 1);
        outgoing.push(b"new").unwrap();
        assert_eq!(write(&mut outgoing, ONE), [2]);
        assert!(outgoing.connections[&ONE].is_usable());
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_write_a_piece_that_has_arrived_elsewhere() {
        let mut outgoing = two_connections();
        outgoing.push(b"unwritten").unwrap();
        advance(Duration::from_secs(2)).await;
        outgoing.relieve_slow_connections();
        assert_eq!(write(&mut outgoing, OTHER), [0]);
        acknowledge(&mut outgoing, OTHER, 1);

        let skip = |outgoing: &mut Outgoing| assert!(write(outgoing, ONE).is_empty());
        assert!(wakes_the_writer(&mut outgoing, skip));
        assert!(outgoing.connections[&ONE].is_usable());
    }

    /// Otherwise a line that becomes slow as a whole would have everything sent again.
    #[tokio::test(start_paused = true)]
    async fn is_slower_than_the_connections_usually_are() {
        let mut outgoing = two_connections();
        for (round, milliseconds) in [100, 3000, 3000, 3000, 3000, 3000].into_iter().enumerate() {
            outgoing.push(b"one").unwrap();
            outgoing.push(b"two").unwrap();
            for id in [ONE, OTHER] {
                write(&mut outgoing, id);
            }

            advance(Duration::from_millis(milliseconds)).await;
            for id in [ONE, OTHER] {
                acknowledge(&mut outgoing, id, round as u64 + 1);
            }
        }

        outgoing.push(b"late").unwrap();
        advance(Duration::from_secs(4)).await;
        outgoing.relieve_slow_connections();
        assert!(outgoing.connections[&ONE].is_usable());

        advance(Duration::from_secs(3)).await;
        outgoing.relieve_slow_connections();
        assert!(!outgoing.connections[&ONE].is_usable());
    }

    /// Otherwise, nobody would notice the next pause before the stream counts as silent.
    #[tokio::test(start_paused = true)]
    async fn is_found_as_fast_after_a_long_pause() {
        let mut outgoing = slow().await;
        assert_eq!(write(&mut outgoing, OTHER), [0]);
        acknowledge(&mut outgoing, OTHER, 2);
        advance(Duration::from_secs(8)).await;
        acknowledge(&mut outgoing, ONE, 1);

        outgoing.push(b"next").unwrap();
        assert_eq!(write(&mut outgoing, ONE), [2]);
        advance(Duration::from_secs(3)).await;
        outgoing.relieve_slow_connections();
        assert!(!outgoing.connections[&ONE].is_usable());
    }

    /// After a pause, many pieces arrive within moments. They say no more about the connection than one does.
    #[tokio::test(start_paused = true)]
    async fn is_found_as_fast_when_many_pieces_arrive_after_a_pause() {
        let mut outgoing = two_connections();
        let mut received = 0;
        for _ in 0..5 {
            outgoing.push(b"one").unwrap();
            outgoing.push(b"two").unwrap();
            received += 1;
            for id in [ONE, OTHER] {
                write(&mut outgoing, id);
            }

            advance(Duration::from_millis(100)).await;
            for id in [ONE, OTHER] {
                acknowledge(&mut outgoing, id, received);
            }
        }

        for _ in 0..5 {
            outgoing.push(b"one").unwrap();
            outgoing.push(b"two").unwrap();
        }
        for id in [ONE, OTHER] {
            write(&mut outgoing, id);
        }
        advance(Duration::from_secs(10)).await;
        for _ in 0..5 {
            received += 1;
            for id in [ONE, OTHER] {
                acknowledge(&mut outgoing, id, received);
            }
            advance(Duration::from_millis(1)).await;
        }

        outgoing.push(b"next").unwrap();
        advance(Duration::from_secs(6)).await;
        outgoing.relieve_slow_connections();
        assert!(!outgoing.connections[&ONE].is_usable());
    }

    #[tokio::test(start_paused = true)]
    async fn is_given_up_after_15_seconds() {
        let outgoing = slow().await;
        advance(SILENCE_LIMIT - Duration::from_millis(1)).await;
        assert!(outgoing.unusable_for_too_long().is_empty());

        advance(Duration::from_millis(1)).await;
        assert_eq!(outgoing.unusable_for_too_long(), [ONE]);
    }

    #[tokio::test(start_paused = true)]
    async fn is_kept_when_it_has_recovered() {
        let mut outgoing = slow().await;
        acknowledge(&mut outgoing, ONE, 1);

        advance(SILENCE_LIMIT).await;
        assert!(outgoing.unusable_for_too_long().is_empty());
    }
}
