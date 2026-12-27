#![no_main]

use libfuzzer_sys::fuzz_target;
use tokio_util::{bytes::BytesMut, codec::Decoder};
use yonder::{protocol::frame::FrameCodec, sync::path::WirePath};

fuzz_target!(|bytes: &[u8]| {
    let mut codec = FrameCodec::<(WirePath, Vec<u8>)>::new();
    let mut buffer = BytesMut::from(bytes);
    while let Ok(Some(_)) = codec.decode(&mut buffer) {}
});
