use tokio::io::{AsyncWriteExt, duplex};

use super::*;

mod reading {
    use super::*;

    #[tokio::test]
    async fn keeps_only_the_end() {
        let text = "a".repeat(MAX_KEPT_BYTES) + "end";
        let output = OutputReader::start(std::io::Cursor::new(text.clone()));
        assert_eq!(output.finish().await.0, text[3..]);
    }

    #[tokio::test(start_paused = true)]
    async fn returns_what_arrived_when_the_pipe_stays_open() {
        let (mut ssh, ours) = duplex(64);
        let output = OutputReader::start(ours);
        ssh.write_all(b"text").await.unwrap();
        assert_eq!(output.finish().await.0, "text");
    }
}

mod display {
    use super::*;

    #[test]
    fn shows_the_last_lines_without_blank_ones() {
        let output = SshOutput("1\n2\r\n\n3\n4\n5\n6\n".to_owned());
        assert_eq!(
            output.to_string(),
            ". `ssh` printed:\n  2\n  3\n  4\n  5\n  6"
        );
    }

    #[test]
    fn says_when_there_is_no_output() {
        let output = SshOutput("\r\n".to_owned());
        assert_eq!(output.to_string(), ". `ssh` printed nothing");
    }

    #[test]
    fn escapes_control_characters() {
        let output = SshOutput("it's \"ü\" \x1b[2J\u{202e}\u{9b}".to_owned());
        assert_eq!(
            output.to_string(),
            ". `ssh` printed:\n  it's \"ü\" \\u{1b}[2J\\u{202e}\\u{9b}"
        );
    }
}
