use super::*;

fn with_removals(count: usize) -> Changes {
    let path = WirePath::try_from("file".to_owned()).unwrap();
    Changes {
        removals: vec![Removal::Remove(path); count],
        puts: Vec::new(),
        contents: Compressed::new(b""),
    }
}

#[test]
fn a_message_can_have_the_largest_number_of_changes() {
    let changes = with_removals(MAX_CHANGES);
    let encoded = postcard::to_stdvec(&changes).unwrap();
    assert_eq!(postcard::from_bytes(&encoded), Ok(changes));
}

#[test]
fn a_message_with_one_change_more_is_refused() {
    let encoded = postcard::to_stdvec(&with_removals(MAX_CHANGES + 1)).unwrap();
    assert!(postcard::from_bytes::<Changes>(&encoded).is_err());
}
