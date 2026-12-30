use proptest::prelude::*;

use super::*;

fn decode(content: &[u8]) -> Result<Option<Record>, StreamError> {
    let length = u16::try_from(content.len()).unwrap().to_be_bytes();
    RecordDecoder.decode(&mut BytesMut::from(&[&length, content].concat()[..]))
}

proptest! {
    #[test]
    fn returns_every_record_in_order(
        records in prop::collection::vec(
            (any::<u64>(), any::<u64>(), prop::collection::vec(any::<u8>(), 0..300)),
            0..8,
        ),
        read_length in 1..64_usize,
    ) {
        let mut encoded = BytesMut::new();
        let mut expected = Vec::new();
        for (one, other, bytes) in records {
            if bytes.is_empty() {
                let acknowledgement = Acknowledgement { received: one, delivered: other };
                encode_acknowledgement(acknowledgement, &mut encoded);
                expected.push(Record::Acknowledgement(acknowledgement));
            } else {
                encode_piece(one, &bytes, &mut encoded);
                expected.push(Record::Piece { number: one, bytes: bytes.into() });
            }
        }

        let mut buffer = BytesMut::new();
        let mut decoded = Vec::new();
        for part in encoded.chunks(read_length) {
            buffer.extend_from_slice(part);
            while let Some(record) = RecordDecoder.decode(&mut buffer).unwrap() {
                decoded.push(record);
            }
        }
        prop_assert_eq!(decoded, expected);
        prop_assert!(buffer.is_empty());
    }

    #[test]
    fn never_panics(content in prop::collection::vec(any::<u8>(), 0..64)) {
        let _ = decode(&content);
    }
}

#[test]
fn has_room_for_the_longest_piece() {
    let bytes = [7; MAX_PIECE_LENGTH];
    let mut encoded = BytesMut::new();
    encode_piece(u64::MAX, &bytes, &mut encoded);

    let record = RecordDecoder.decode(&mut encoded).unwrap();
    let expected = Record::Piece {
        number: u64::MAX,
        bytes: Bytes::copy_from_slice(&bytes),
    };
    assert!(record == Some(expected));
}

#[test]
fn rejects_content_that_is_no_record() {
    let cases: [(&str, &[u8]); 5] = [
        ("nothing", &[]),
        ("an unknown kind", &[2, 0, 0]),
        ("a piece without bytes", &[0, 7]),
        ("an acknowledgement that is cut off", &[1, 7]),
        ("bytes after an acknowledgement", &[1, 7, 7, 7]),
    ];
    for (case, content) in cases {
        let result = decode(content);
        assert!(matches!(result, Err(StreamError::Record(_))), "{case}");
    }
}
