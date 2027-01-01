use super::*;

#[test]
fn a_change_after_the_clock_was_set_back_is_noticed() {
    let listed = SystemTime::now();
    let status = |age: Duration| Status {
        inode: 1,
        changed: nanoseconds(listed - age),
    };
    let [hour, day] = [1, 24].map(|hours| Duration::from_secs(hours * 60 * 60));

    assert!(status(hour).can_have_changed(status(day), listed));
    assert!(!status(day).can_have_changed(status(day), listed));
}
