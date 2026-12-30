use std::{fs, path::Path};

/// Other advice strings could forget that a user chose `--no-watch`, so only `advice.rs` may mention
/// `sync start {`.
#[test]
fn no_other_text_names_the_command() {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut directories = vec![source.clone()];
    let mut files = Vec::new();
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                directories.push(path);
            } else if fs::read_to_string(&path).unwrap().contains("sync start {") {
                files.push(path);
            }
        }
    }

    files.retain(|file| *file != source.join("advice/tests.rs"));
    assert_eq!(files, [source.join("advice.rs")]);
}
