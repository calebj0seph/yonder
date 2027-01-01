use std::sync::Mutex;

use super::*;

#[test]
fn visits_each_item_once() {
    for pool in [None, start_threads()] {
        let visited = Mutex::new(Vec::new());
        visit_all(pool.as_ref(), vec![1, 2, 3], |item| {
            visited.lock().unwrap().push(item);
            if item < 100 {
                vec![item * 10, item * 10 + 1]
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

#[test]
fn returns_the_results_in_order() {
    for pool in [None, start_threads()] {
        let thread_count = pool.as_ref().map_or(1, ThreadPool::current_num_threads);
        let doubled = map_all(pool.as_ref(), (0..1000).collect(), |number, thread| {
            assert!(thread < thread_count);
            number * 2
        });
        assert!(doubled.into_iter().eq((0..1000).map(|number| number * 2)));
    }
}

#[test]
fn only_one_piece_of_work_has_the_turn() {
    let _turn = TURN.blocking_lock();
    assert!(ThreadTurn::take().is_none());
}
