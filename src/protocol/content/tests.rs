use super::*;

#[test]
fn survives_compression() {
    for content in [vec![], b"text".to_vec(), vec![7; MAX_CONTENT_LENGTH]] {
        assert_eq!(Compressed::new(&content).decompress(), Ok(content));
    }
}

/// 1 GiB of zeros is about 100 KB of compressed data.
#[test]
fn refuses_a_frame_that_expands_beyond_its_declared_length() {
    let huge = zstd::bulk::compress(&vec![0; 64 * MAX_CONTENT_LENGTH], LEVEL).unwrap();
    assert!(huge.len() < 4096);

    for (length, error) in [
        (MAX_CONTENT_LENGTH, ContentError::Damaged),
        (64 * MAX_CONTENT_LENGTH, ContentError::TooLong),
    ] {
        let bomb = Compressed {
            length: length as u32,
            data: huge.clone(),
        };
        assert_eq!(bomb.decompress(), Err(error));
    }
}

#[test]
fn refuses_content_that_is_shorter_than_declared() {
    let mut content = Compressed::new(b"text");
    content.length += 1;
    assert_eq!(content.decompress(), Err(ContentError::Damaged));
}

#[test]
fn refuses_data_that_is_not_compressed() {
    let content = Compressed {
        length: 4,
        data: b"text".to_vec(),
    };
    assert_eq!(content.decompress(), Err(ContentError::Damaged));
}

/// `postcard` only hands out bytes that the message has, so a declared length reserves no memory.
#[test]
fn refuses_a_message_that_is_shorter_than_declared() {
    let mut message = postcard::to_stdvec(&(4_u32, usize::MAX)).unwrap();
    message.extend_from_slice(b"text");
    assert!(postcard::from_bytes::<Compressed>(&message).is_err());
}
