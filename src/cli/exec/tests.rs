use clap::Parser;

use super::*;

/// Writes the parts to a console of Windows, and returns what it gets.
async fn console(parts: &[&[u8]]) -> Vec<u8> {
    let mut output = Output {
        writer: Vec::new(),
        unfinished: Some(Vec::new()),
    };
    for part in parts {
        output.write(part).await.unwrap();
    }
    output.finish().await;
    output.writer
}

#[tokio::test]
async fn joins_a_character_that_arrives_in_parts() {
    let text = "a€😀b".as_bytes();
    for (first, second) in (0..=text.len()).map(|middle| text.split_at(middle)) {
        assert_eq!(console(&[first, second]).await, text, "{first:?}");
    }
}

#[tokio::test]
async fn shows_what_is_not_unicode_on_a_console() {
    assert_eq!(
        console(&[b"a\xff", b"b\xe2\x82", b"c"]).await,
        "a\u{fffd}b\u{fffd}c".as_bytes()
    );
}

#[tokio::test]
async fn shows_that_the_last_character_is_not_complete() {
    assert_eq!(console(&[b"a\xe2\x82"]).await, "a\u{fffd}".as_bytes());
}

#[tokio::test]
async fn changes_nothing_anywhere_else() {
    let mut output = Output::new(Vec::new(), false);
    output.write(b"a\xff\xe2").await.unwrap();
    output.finish().await;
    assert_eq!(output.writer, b"a\xff\xe2");
}

mod command {
    use super::*;

    /// Returns the command from what the user writes before and after `--`.
    fn command(before: &[&str], after: &[&str]) -> Result<ShellCommand, CliError> {
        let words = |words: &[&str]| words.iter().map(|word| word.as_bytes().to_vec()).collect();
        shell_command(words(before), words(after), false)
    }

    #[track_caller]
    fn expect_error(before: &[&str], after: &[&str], expected: &str) {
        let error = command(before, after).unwrap_err();
        assert_eq!(error.exit_code, 2);
        assert!(error.message.contains(expected), "{error:?}");
    }

    #[test]
    fn is_text_when_it_is_one_argument() {
        let text = command(&["\u{feff}cd web\r\n\tmake\r\n"], &[]).unwrap();
        assert_eq!(text, ShellCommand::Text(b"cd web\n\tmake\n".to_vec()));
    }

    #[test]
    fn has_exact_arguments_when_there_are_several() {
        for (typed, expected) in [
            ("make,a b\r\n", "make,a b\r\n"),
            ("--,my program", "my program"),
            ("--,git,add,--,-f", "git,add,--,-f"),
            ("git,add,--,-f", "git,add,--,-f"),
            ("git,stash,--", "git,stash,--"),
        ] {
            let ours = "yonder,exec,my-project,--server,devbox,".to_owned() + typed;
            let cli = crate::cli::Cli::try_parse_from(ours.split(',')).unwrap();
            let crate::cli::Command::Exec(arguments) = cli.command else {
                panic!("another command");
            };
            let request = ExecRequest::try_from(arguments).unwrap();
            let words = expected.split(',').map(|word| word.into()).collect();
            assert_eq!(request.command, ShellCommand::Words(words), "{typed}");
        }
    }

    #[test]
    fn names_the_mistake_when_a_part_of_it_is_taken_for_a_program() {
        expect_error(&["make test", "--stdin"], &[], "before the command");
        expect_error(&["'make", "test'"], &[], "double quotes");
        expect_error(&["--sdtin", "make"], &[], "no such option");
        expect_error(&["-x"], &[], "no such option");
        expect_error(&[], &["-l", "printf"], "`./-l`");
        expect_error(&["m\0a\0"], &[], "zero byte");
    }

    #[test]
    fn is_no_shell_without_a_script() {
        for (text, is_refused) in [
            ("bash", true),
            ("/bin/sh -s ", true),
            ("zsh -l", true),
            ("bash -e -u", true),
            ("bash -euo pipefail", true),
            ("bash -lc make", false),
            ("bash -euo pipefail run.sh", false),
            ("bash -s -- argument", false),
            ("zsh -oPIPE_FAIL run.sh", false),
            ("bash --version", false),
            ("bash -o", false),
            ("sh <run.sh", false),
            ("bash -s; make", false),
            ("echo make | sh", false),
            ("bashful", false),
        ] {
            let words: Vec<_> = text.split_whitespace().collect();
            for result in [command(&[text], &[]), command(&[], &words)] {
                assert_eq!(result.is_err(), is_refused, "{text}");
            }
            shell_command(vec![text.into()], Vec::new(), true).unwrap();
        }
    }

    #[test]
    fn is_never_empty() {
        for (before, after) in [
            (&[" \r\n"][..], &[][..]),
            (&[], &["", "a"]),
            (&["", "a"], &[]),
        ] {
            expect_error(before, after, "is empty");
        }
    }

    #[test]
    fn has_the_length_that_linux_allows() {
        let longest = "a".repeat(127 * 1024 - 1);
        command(&[&longest], &[]).unwrap();
        let expected = "script in the sync's directory";
        expect_error(&[&(longest.clone() + "a")], &[], expected);
        expect_error(&[], &["a", &longest], expected);
    }
}
