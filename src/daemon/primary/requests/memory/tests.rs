use super::*;

/// Short paths take up far more memory than their byte lengths because of allocator overhead.
#[test]
fn a_reply_with_short_paths_counts_with_all_its_allocations() {
    let mut paths = Vec::with_capacity(2000);
    paths.resize(1000, "a".to_owned().try_into().unwrap());
    let size = size_of_reply(&Reply::Drifted(paths));

    let list = 2000 * size_of::<WirePath>();
    let smallest_allocation = 32;
    assert!(size >= list + 1000 * smallest_allocation, "{size}");
}
