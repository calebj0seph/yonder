use super::*;

#[test]
fn escapes_control_characters_in_the_reason_for_a_failure() {
    let failure = Failure("no space\x1b[2J".to_owned());
    assert_eq!(
        failure.to_string(),
        r#"The server says: "no space\u{1b}[2J""#
    );
}

#[test]
fn shows_only_the_start_of_a_long_reason() {
    let failure = Failure("x".repeat(100_000));
    assert_eq!(failure.text().len(), MAX_EXPLANATION_LENGTH);
}
