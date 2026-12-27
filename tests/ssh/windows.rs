//! Tests of Windows' own `ssh.exe`.

use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use yonder::transport::{
    process::{Pipes, SshProcess},
    remote::SshCommand,
};

use super::*;

/// Sends random data to `cat` on the server, checks that the same data comes back, and returns
/// how long that took.
async fn echo(pipes: Pipes, length: usize) -> Duration {
    let client = Client::new();
    let config = client.ssh_config().to_str().unwrap().to_owned();
    let windows = std::env::var("SystemRoot").unwrap();
    let ssh = SshCommand {
        program: format!(r"{windows}\System32\OpenSSH\ssh.exe").into(),
        arguments: ["-F", &config, "-T", "tester@devbox", "cat"]
            .map(str::to_owned)
            .to_vec(),
    };
    let mut process = SshProcess::start(&ssh, pipes).await.unwrap();

    // One byte shows that the login is over, so that the measurement leaves it out.
    process.stdin.write_all(b"x").await.unwrap();
    process.stdin.flush().await.unwrap();
    assert_eq!(process.stdout.read_u8().await.unwrap(), b'x');

    let mut sent = vec![0; length];
    getrandom::fill(&mut sent).unwrap();
    let mut received = vec![0; length];
    let start = Instant::now();
    let (written, read) = tokio::join!(
        async {
            process.stdin.write_all(&sent).await?;
            process.stdin.flush().await
        },
        process.stdout.read_exact(&mut received)
    );
    let elapsed = start.elapsed();
    written.unwrap();
    read.unwrap();
    assert!(sent == received, "the data changed on the way");
    elapsed
}

#[tokio::test]
#[ignore = "needs tests/ssh/run.sh"]
async fn uploads_intact_data_quickly_over_overlapped_pipes() {
    const MIB: usize = 1024 * 1024;
    let elapsed = echo(Pipes::Overlapped, 256 * MIB).await;
    let speed = 256.0 / elapsed.as_secs_f64();
    println!("{speed:.0} MiB/s");
    // Ordinary pipes give about 14 MiB/s.
    assert!(speed > 40.0, "{speed:.0} MiB/s");
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn falls_back_to_ordinary_pipes() {
    let client = Client::new();
    let output = client
        .command(&["server", "add", "devbox", "tester@devbox", "--ssh", WRAPPER])
        .env("YONDER_TEST_REFUSE_OVERLAPPED", "1")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(client.connection_count(), 2);
}
