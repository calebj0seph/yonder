use std::process::Command;

use super::*;

/// The number of a process is free again after `wait`.
#[test]
fn a_process_that_has_gone_has_no_session() {
    let ours = session_of(rustix::process::getpid());
    assert!(ours.is_some());

    let mut program = Command::new("sleep").arg("1000").spawn().unwrap();
    let id = Pid::from_child(&program);
    assert_eq!(session_of(id), ours);

    program.kill().unwrap();
    program.wait().unwrap();
    assert_eq!(session_of(id), None);
}

#[cfg(target_os = "macos")]
#[test]
fn the_list_of_processes_has_this_one_and_its_child() {
    let mut program = Command::new("sleep").arg("1000").spawn().unwrap();
    let ids = process_ids().unwrap();
    program.kill().unwrap();
    program.wait().unwrap();
    assert!(ids.contains(&rustix::process::getpid()));
    assert!(ids.contains(&Pid::from_child(&program)));
}

#[cfg(target_os = "macos")]
#[test]
fn a_start_of_the_system_has_one_id() {
    let id = boot_session().unwrap();
    assert_eq!(id.len(), 36, "{id}");
    assert_eq!(boot_session().unwrap(), id);
}
