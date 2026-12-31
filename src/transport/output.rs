//! Capturing and formatting `ssh` standard error output.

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

/// Maximum time to wait for `ssh` stderr to reach EOF after `ssh` exits. A child process started by `ssh`,
/// such as a `ProxyCommand`, can keep the pipe open.
const END_TIME_LIMIT: Duration = Duration::from_secs(1);

/// Drains `ssh` stderr in the background so `ssh` never blocks on a full pipe, keeping the tail of its
/// output.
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

    /// Waits briefly for remaining stderr after `ssh` has exited and returns the kept output.
    pub async fn finish(self) -> SshOutput {
        // If the pipe stays open past the limit, return whatever arrived so far.
        let _ = timeout(END_TIME_LIMIT, self.task).await;
        SshOutput(String::from_utf8_lossy(&self.kept.lock().unwrap()).into_owned())
    }
}

/// Tail of `ssh` stderr. Its [`Display`](fmt::Display) output formats the last few lines indented on their
/// own lines with control characters escaped.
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

/// Escapes characters with which text from a server could control the user's terminal, reorder the text or
/// hide part of it. All other text stays as it is, because scripts use the paths that we print.
///
/// The result can still contain shell syntax, so a command in a hint may include a value from a server only if
/// the value's type rules that out, as [`SyncName`](crate::sync::name::SyncName) does.
pub fn escape_controls(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            // Text direction marks and invisible characters, except U+200C and U+200D, which join or separate
            // letters in ordinary words.
            '\u{ad}'
            | '\u{34f}'
            | '\u{61c}'
            | '\u{115f}'..='\u{1160}'
            | '\u{17b4}'..='\u{17b5}'
            | '\u{180e}'
            | '\u{200b}'
            | '\u{200e}'
            | '\u{200f}'
            | '\u{2028}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}'
            | '\u{3164}'
            | '\u{feff}'
            | '\u{ffa0}'
            | '\u{fff9}'..='\u{fffb}'
            | '\u{1d173}'..='\u{1d17a}'
            | '\u{e0000}'..='\u{e007f}' => escaped.extend(character.escape_unicode()),

            _ if character.is_control() => escaped.extend(character.escape_default()),
            _ => escaped.push(character),
        }
    }

    escaped
}
