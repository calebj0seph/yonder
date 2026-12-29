use std::process::Command;

use super::*;

/// The number of a process is free again after `wait`.
#[test]
fn a_process_that_has_gone_has_no_session() {
    let ours = session_of(rustix::process::getpid());
    assert!(ours.is_some());

    let mut program = Command::new("true").spawn().unwrap();
    let id = Pid::from_child(&program);
    assert_eq!(session_of(id), ours);

    program.wait().unwrap();
    assert_eq!(session_of(id), None);
}
