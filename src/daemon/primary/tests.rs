use super::*;
use crate::server::index::tests::many_files;

/// A server could otherwise send them for ever.
#[test]
fn refuses_a_part_without_entries() {
    let added = ReceivedIndex::default().add(Vec::new(), MAX_INDEX_SIZE);
    assert_eq!(added.unwrap_err().code, "server-failed");
}

/// A server could otherwise fill the memory of this machine.
#[test]
fn refuses_an_index_that_never_ends() {
    let mut index = ReceivedIndex::default();
    let part = || many_files(10).into_iter().collect::<Vec<_>>();
    index.add(part(), 20_000).unwrap();
    let error = index.add(part(), 20_000).unwrap_err();
    assert_eq!(error.code, "server-index-too-large");
}
