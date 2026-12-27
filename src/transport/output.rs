//! What `ssh` prints on standard error.

use std::{
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    task::JoinHandle,
    time::timeout,
};

#[cfg(test)]
mod tests;

const MAX_KEPT_BYTES: usize = 8 * 1024;
const MAX_SHOWN_LINES: usize = 5;

/// The longest wait for the end of the output after `ssh` exits. A program that `ssh` started,
/// such as a `ProxyCommand`, can keep the pipe open.
const END_TIME_LIMIT: Duration = Duration::from_secs(1);

/// Reads the output of `ssh` in the background, so that `ssh` never waits for a full pipe, and
/// keeps the end of it.
pub struct OutputReader {
    kept: Arc<Mutex<Vec<u8>>>,
    task: JoinHandle<()>,
}

impl OutputReader {
    pub fn start(mut output: impl AsyncRead + Send + Unpin + 'static) -> Self {
        let kept = Arc::new(Mutex::new(Vec::new()));
        let task = tokio::spawn({
            let kept = Arc::clone(&kept);
            async move {
                let mut buffer = [0; 1024];
                while let Ok(length @ 1..) = output.read(&mut buffer).await {
                    let mut kept = kept.lock().unwrap();
                    kept.extend_from_slice(&buffer[..length]);
                    let excess = kept.len().saturating_sub(MAX_KEPT_BYTES);
                    kept.drain(..excess);
                }
            }
        });
        Self { kept, task }
    }

    /// Returns the end of the output once `ssh` has exited.
    pub async fn finish(self) -> SshOutput {
        // After the time limit, what has arrived so far is still useful.
        let _ = timeout(END_TIME_LIMIT, self.task).await;
        SshOutput(String::from_utf8_lossy(&self.kept.lock().unwrap()).into_owned())
    }
}

/// The end of what `ssh` printed. Displaying it gives the last lines, each indented on a line of
/// its own, with control characters escaped.
#[derive(Debug, Default)]
pub struct SshOutput(pub(super) String);

impl SshOutput {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn contains(&self, text: &str) -> bool {
        self.0.contains(text)
    }
}

impl fmt::Display for SshOutput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let lines: Vec<_> = self
            .0
            .lines()
            .map(str::trim_end)
            .filter(|line| !line.is_empty())
            .collect();
        if lines.is_empty() {
            return formatter.write_str(". `ssh` printed nothing");
        }
        formatter.write_str(". `ssh` printed:")?;
        for line in &lines[lines.len().saturating_sub(MAX_SHOWN_LINES)..] {
            write!(formatter, "\n  {}", escape_controls(line))?;
        }
        Ok(())
    }
}

/// Escapes the characters with which text from a server could control the user's terminal or
/// change the order of what it shows.
pub fn escape_controls(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '"' | '\'' | '\\' => escaped.push(character),
            _ => escaped.extend(character.escape_debug()),
        }
    }
    escaped
}
