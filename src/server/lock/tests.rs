use super::*;

#[tokio::test]
async fn is_free_after_the_drop_although_a_copy_of_the_file_is_still_open() {
    let root = tempfile::tempdir().unwrap();
    let lock = RootLock::take(root.path()).await.unwrap();
    let copy = lock.file.try_clone().unwrap();
    assert!(RootLock::try_take(root.path()).is_err());

    drop(lock);
    RootLock::try_take(root.path()).unwrap();
    drop(copy);
}
