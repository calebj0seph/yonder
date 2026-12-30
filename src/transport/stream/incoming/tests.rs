use super::*;
use crate::transport::stream::record::MAX_PIECE_LENGTH;

const ONE: ConnectionId = ConnectionId(0);
const OTHER: ConnectionId = ConnectionId(1);

fn two_connections() -> Incoming {
    let mut incoming = Incoming::default();
    for id in [ONE, OTHER] {
        incoming.add(id, Arc::default());
        incoming.acknowledgement(id).unwrap();
    }
    incoming
}

#[test]
fn drops_a_repeated_piece_and_still_acknowledges_it() {
    let mut incoming = two_connections();
    for (id, number) in [(ONE, 1), (OTHER, 1), (ONE, 0)] {
        incoming.receive(id, number, Bytes::from("piece")).unwrap();
    }
    assert_eq!(incoming.waiting_weight, 2 * weight(b"piece"));

    assert!(incoming.take().is_some());
    incoming.receive(OTHER, 0, Bytes::from("piece")).unwrap();
    assert!(incoming.take().is_some());
    assert!(incoming.take().is_none());
    assert_eq!(incoming.waiting_weight, 0);

    let acknowledgement = incoming.acknowledgement(OTHER).unwrap();
    let expected = Acknowledgement {
        received: 2,
        delivered: 2,
    };
    assert_eq!(acknowledgement, expected);
}

/// The connection that brought the last piece can freeze, and the other side may wait for room in its window.
#[test]
fn reports_what_the_reader_took_over_every_connection() {
    let mut incoming = two_connections();
    let piece = Bytes::from(vec![0; MAX_PIECE_LENGTH]);
    let count = DELIVERY_STEP / weight(&piece) as u64 + 1;
    for number in 0..count {
        incoming.receive(ONE, number, piece.clone()).unwrap();
    }

    for _ in 1..count {
        incoming.take().unwrap();
    }
    assert_eq!(incoming.acknowledgement(OTHER), None);

    incoming.take().unwrap();
    let expected = Acknowledgement {
        received: 0,
        delivered: count,
    };
    assert_eq!(incoming.acknowledgement(OTHER), Some(expected));
}
