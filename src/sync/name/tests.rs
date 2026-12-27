use super::*;

fn parse(name: &str) -> Result<SyncName, InvalidSyncName> {
    SyncName::try_from(name.to_owned())
}

#[test]
fn accepts_the_allowed_characters() {
    let longest = "a".repeat(MAX_LENGTH);
    for name in ["my-project", "a", "0.1_x", "_x", "a..b", &longest] {
        assert_eq!(parse(name).unwrap().as_str(), name);
    }
}

#[test]
fn rejects_every_other_name() {
    let too_long = "a".repeat(MAX_LENGTH + 1);
    for name in [
        "",
        ".",
        "..",
        ".yonder",
        "-x",
        "My-project",
        "a/b",
        r"a\b",
        "a b",
        "a\0",
        "é",
        &too_long,
    ] {
        assert_eq!(parse(name), Err(InvalidSyncName), "{name:?}");
    }
}
