use std::io::ErrorKind;

use futures_util::{SinkExt, StreamExt, TryStreamExt, stream};
use proptest::prelude::*;
use tokio_util::codec::{FramedRead, FramedWrite};

use super::*;

type Message = (String, Vec<u8>);

fn decode(bytes: &[u8]) -> Result<Option<Frame<Message>>, FrameError> {
    FrameCodec::new().decode(&mut BytesMut::from(bytes))
}

mod round_trip {
    use super::*;

    proptest! {
        #[test]
        fn returns_every_frame_in_order(
            messages in prop::collection::vec(any::<(u64, Message)>(), 0..8),
            pipe_size in 1..64_usize,
        ) {
            let frames: Vec<_> = messages
                .into_iter()
                .map(|(request_id, message)| Frame { request_id, message })
                .collect();
            let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
            let received: Vec<Frame<Message>> = runtime.block_on(async {
                let (near, far) = tokio::io::duplex(pipe_size);
                let send = async {
                    let mut writer = FramedWrite::new(near, FrameCodec::new());
                    let mut frames = stream::iter(frames.clone()).map(Ok);
                    writer.send_all(&mut frames).await
                };
                let receive = FramedRead::new(far, FrameCodec::new()).try_collect();
                tokio::try_join!(send, receive).unwrap().1
            });
            prop_assert_eq!(received, frames);
        }
    }
}

mod size_limit {
    use super::*;

    /// The bytes around the data: a request ID, an empty string and a 3-byte data length.
    const OVERHEAD: usize = 5;

    fn frame_with_data(length: usize) -> Frame<Message> {
        Frame {
            request_id: 1,
            message: (String::new(), vec![0; length]),
        }
    }

    #[test]
    fn accepts_a_frame_of_the_maximum_length() {
        let frame = frame_with_data(MAX_FRAME_LENGTH - OVERHEAD);
        let mut buffer = BytesMut::new();
        FrameCodec::new()
            .encode(frame.clone(), &mut buffer)
            .unwrap();
        assert_eq!(buffer.len(), 4 + MAX_FRAME_LENGTH);
        assert_eq!(decode(&buffer).unwrap(), Some(frame));
    }

    #[test]
    fn refuses_to_encode_a_longer_frame() {
        let frame = frame_with_data(MAX_FRAME_LENGTH - OVERHEAD + 1);
        let error = FrameCodec::new()
            .encode(frame, &mut BytesMut::new())
            .unwrap_err();
        assert!(matches!(error, FrameError::Io(e) if e.kind() == ErrorKind::InvalidInput));
    }

    #[test]
    fn rejects_a_longer_frame_before_allocating_memory_for_it() {
        let length = u32::try_from(MAX_FRAME_LENGTH + 1).unwrap();
        let mut buffer = BytesMut::from(&length.to_be_bytes()[..]);
        let error = FrameCodec::<Message>::new()
            .decode(&mut buffer)
            .unwrap_err();
        assert!(matches!(error, FrameError::Io(e) if e.kind() == ErrorKind::InvalidData));
        assert!(buffer.capacity() < MAX_FRAME_LENGTH);
    }
}

mod hostile_input {
    use super::*;

    #[test]
    fn rejects_bytes_after_the_message() {
        // A request ID, an empty string, empty data and one byte too many.
        let error = decode(&[0, 0, 0, 4, 1, 0, 0, 9]).unwrap_err();
        assert!(matches!(error, FrameError::Encoding(_)));
    }

    #[tokio::test]
    async fn reports_a_stream_that_ends_inside_a_frame() {
        let frame = [0, 0, 0, 4, 1, 0, 1, 9];
        for end in 1..frame.len() {
            let mut frames = FramedRead::new(&frame[..end], FrameCodec::<Message>::new());
            let result = frames.next().await;
            assert!(
                matches!(&result, Some(Err(FrameError::Io(e))) if e.kind() == ErrorKind::UnexpectedEof),
                "{end} bytes gave {result:?}"
            );
        }
    }

    proptest! {
        #[test]
        fn never_panics(content in prop::collection::vec(any::<u8>(), 0..64)) {
            let length = u32::try_from(content.len()).unwrap();
            let _ = decode(&content);
            let _ = decode(&[&length.to_be_bytes()[..], &content].concat());
        }
    }
}
