use super::*;
use crate::test_directory::TestDirectory;

fn read(log: &LogFile) -> [String; 2] {
    let old = log.path.with_added_extension("old");
    [old, log.path.clone()].map(|path| fs::read_to_string(path).unwrap())
}

#[test]
fn keeps_only_the_latest_messages() {
    let directory = TestDirectory::new();
    let mut log = LogFile::create(directory.path().join("daemon.log"), 20).unwrap();

    for number in 0..5 {
        writeln!(log, "message {number}").unwrap();
    }

    assert_eq!(read(&log), ["message 2\nmessage 3\n", "message 4\n"]);
}

#[test]
fn keeps_the_log_of_the_previous_daemon() {
    let directory = TestDirectory::new();
    let path = directory.path().join("daemon.log");

    let mut previous = LogFile::create(path.clone(), 20).unwrap();
    writeln!(previous, "previous").unwrap();
    drop(previous);

    let log = LogFile::create(path, 20).unwrap();
    assert_eq!(read(&log), ["previous\n", ""]);
}
