use super::*;

#[test]
fn escapes_control_characters_in_the_reason_for_a_failure() {
    let failure = Failure("no space\x1b[2J".to_owned());
    assert_eq!(failure.to_string(), r"no space\u{1b}[2J");
}
