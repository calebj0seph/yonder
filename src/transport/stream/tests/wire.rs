//! Connections in memory whose delay and speed a test sets, and which it can freeze and cut.

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use futures_util::future;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
    sync::{mpsc, watch},
    time::sleep_until,
};
use tokio_util::codec::FramedRead;

use super::*;
use crate::transport::stream::record::RecordDecoder;

/// Chunks on their way at most, which together are the 2 MiB that OpenSSH allows.
const CHUNKS_ON_THE_WAY: usize = 64;
const CHUNK_LENGTH: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Condition {
    /// Bytes arrive after `delay`, and at most `speed` of them in a second.
    Flowing {
        delay: Duration,
        speed: f64,
    },
    /// Nothing moves, and neither side is told.
    Frozen,
    Cut,
}

pub fn delayed(milliseconds: u64) -> Condition {
    Condition::Flowing {
        delay: Duration::from_millis(milliseconds),
        speed: f64::INFINITY,
    }
}

/// The part of a connection between its two sides.
#[derive(Clone)]
pub struct Wire {
    condition: watch::Sender<Condition>,
    carried: Arc<AtomicUsize>,
}

impl Wire {
    pub fn set(&self, condition: Condition) {
        self.condition.send_replace(condition);
    }

    /// Number of bytes that have entered the wire on either side.
    pub fn carried(&self) -> usize {
        self.carried.load(Ordering::Relaxed)
    }
}

/// Returns the two sides of a new connection and the wire between them.
pub fn connect(condition: Condition) -> (Connection, Connection, Wire) {
    let wire = Wire {
        condition: watch::Sender::new(condition),
        carried: Arc::default(),
    };
    let (near_reader, far_writer) = one_way(&wire);
    let (far_reader, near_writer) = one_way(&wire);

    let near = connection(near_reader, near_writer);
    let far = connection(far_reader, far_writer);
    (near, far, wire)
}

pub fn connection(reader: DuplexStream, writer: DuplexStream) -> Connection {
    Connection {
        reader: FramedRead::new(Box::new(reader), RecordDecoder),
        writer: Box::new(writer),
    }
}

fn one_way(wire: &Wire) -> (DuplexStream, DuplexStream) {
    let (writer, entry) = duplex(CHUNK_LENGTH);
    let (exit, reader) = duplex(CHUNK_LENGTH);
    tokio::spawn(carry(wire.clone(), entry, exit));
    (reader, writer)
}

async fn carry(wire: Wire, mut entry: DuplexStream, mut exit: DuplexStream) {
    let (sent, mut on_the_way) = mpsc::channel::<(Instant, Vec<u8>)>(CHUNKS_ON_THE_WAY);
    let mut cut = wire.condition.subscribe();

    let enter = async {
        let mut condition = wire.condition.subscribe();
        let mut chunk = vec![0; CHUNK_LENGTH];
        let mut free_at = Instant::now();
        while let Ok(length @ 1..) = entry.read(&mut chunk).await {
            wire.carried.fetch_add(length, Ordering::Relaxed);
            let (delay, speed) = flowing(&mut condition).await;
            free_at = free_at.max(Instant::now()) + Duration::from_secs_f64(length as f64 / speed);
            if sent
                .send((free_at + delay, chunk[..length].to_vec()))
                .await
                .is_err()
            {
                break;
            }
        }
        drop(sent);
    };

    let leave = async {
        let mut condition = wire.condition.subscribe();
        while let Some((arrival, chunk)) = on_the_way.recv().await {
            sleep_until(arrival).await;
            flowing(&mut condition).await;
            if exit.write_all(&chunk).await.is_err() {
                break;
            }
        }
        drop(exit);
    };

    tokio::select! {
        _ = future::join(enter, leave) => {}
        _ = cut.wait_for(|condition| *condition == Condition::Cut) => {}
    }
}

/// Waits until the wire isn't frozen and returns its delay and speed.
async fn flowing(condition: &mut watch::Receiver<Condition>) -> (Duration, f64) {
    loop {
        if let Condition::Flowing { delay, speed } = *condition.borrow_and_update() {
            return (delay, speed);
        }
        if condition.changed().await.is_err() {
            future::pending::<()>().await;
        }
    }
}
