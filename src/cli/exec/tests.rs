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
