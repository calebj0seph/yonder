#![no_main]

use libfuzzer_sys::fuzz_target;
use serde::de::DeserializeOwned;
use tokio_util::{bytes::BytesMut, codec::Decoder};
use yonder::{
    protocol::{
        frame::FrameCodec,
        message::{Message, Reply, Request},
    },
    sync::path::WirePath,
};

fuzz_target!(|bytes: &[u8]| {
    decode::<(WirePath, Vec<u8>)>(bytes);
    decode::<Message<Request>>(bytes);
    decode::<Message<Reply>>(bytes);
});

fn decode<M: DeserializeOwned>(bytes: &[u8]) {
    let mut codec = FrameCodec::<M>::new();
    let mut buffer = BytesMut::from(bytes);
    while let Ok(Some(_)) = codec.decode(&mut buffer) {}
}
