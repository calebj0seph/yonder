use super::*;
use crate::test_directory::TestDirectory;

/// A sync recorded by one build must match the creation time read by another build.
#[test]
fn is_what_the_standard_library_says() {
    let directory = TestDirectory::new();
    let expected = directory.path().metadata().unwrap().created().ok();
    assert_eq!(at(directory.path()), expected);

    let file = directory.path().join("file");
    let open = File::create(&file).unwrap();
    assert_eq!(of(&open), file.metadata().unwrap().created().ok());
}
