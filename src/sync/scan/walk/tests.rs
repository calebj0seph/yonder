use std::sync::Mutex;

use super::*;

#[test]
fn visits_each_entry_once_with_one_thread_or_several() {
    for pool in [None, start_threads()] {
        let visited = Mutex::new(Vec::new());
        visit_all(pool.as_ref(), vec![1, 2, 3], |entry, _| {
            visited.lock().unwrap().push(entry);
            if entry < 100 {
                vec![entry * 10, entry * 10 + 1]
            } else {
                Vec::new()
            }
        });

        let mut visited = visited.into_inner().unwrap();
        visited.sort_unstable();
        let expected = [
            1, 2, 3, 10, 11, 20, 21, 30, 31, 100, 101, 110, 111, 200, 201, 210, 211, 300, 301, 310,
            311,
        ];
        assert_eq!(visited, expected);
    }
}
