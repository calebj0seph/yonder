use super::*;
use crate::test_directory::TestDirectory;

/// A sync that one build has recorded has to be the same one for another build.
#[test]
fn is_what_the_standard_library_says() {
    let directory = TestDirectory::new();
    let expected = directory.path().metadata().unwrap().created().ok();
    assert_eq!(at(directory.path()), expected);
    let file = directory.path().join("file");
    let open = File::create(&file).unwrap();
    assert_eq!(of(&open), file.metadata().unwrap().created().ok());
}
