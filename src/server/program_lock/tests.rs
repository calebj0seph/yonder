use cap_std::ambient_authority;

use super::*;
use crate::test_directory::TestDirectory;

const NO_WAIT: Duration = Duration::ZERO;
const LONG: Duration = Duration::from_secs(10);

fn private() -> (TestDirectory, Dir) {
    let directory = TestDirectory::new();
    let private = Dir::open_ambient_dir(directory.path(), ambient_authority()).unwrap();
    (directory, private)
}

#[test]
fn waits_until_nobody_shares_the_lock() {
    let (_directory, private) = private();
    let id = Id::random();
    let shared = [(); 2].map(|()| ProgramLock::share(&private, &id).unwrap());

    let released = thread::spawn(move || {
        shared.map(|lock| {
            thread::sleep(Duration::from_millis(100));
            // Record the timestamp before dropping, because the waiting thread can acquire the lock before
            // this thread resumes.
            let released_at = Instant::now();
            drop(lock);
            released_at
        })
    });

    assert!(ProgramLock::take(&private, &id, LONG).unwrap().is_some());
    let taken_at = Instant::now();

    let [_, last_released_at] = released.join().unwrap();
    assert!(last_released_at <= taken_at);
}

#[test]
fn gives_up_while_someone_shares_the_lock() {
    let (_directory, private) = private();
    let id = Id::random();
    let _shared = ProgramLock::share(&private, &id).unwrap();

    assert!(ProgramLock::take(&private, &id, NO_WAIT).unwrap().is_none());

    let other = ProgramLock::take(&private, &Id::random(), NO_WAIT).unwrap();
    assert!(other.is_some(), "the lock of another sync");
}

#[test]
fn is_not_shared_during_a_deletion() {
    let (_directory, private) = private();
    let id = Id::random();
    drop(ProgramLock::share(&private, &id).unwrap());
    let _alone = ProgramLock::take(&private, &id, NO_WAIT).unwrap();

    let error = ProgramLock::share(&private, &id).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
}
