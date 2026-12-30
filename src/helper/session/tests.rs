use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
};

use rustix::process::kill_process;

use super::*;

/// Starts a program in a new session. macOS has no `setsid`.
const SETSID: &str = "perl -e 'use POSIX; POSIX::setsid(); exec @ARGV'";

/// Session leader process standing in for the helper.
struct Leader(Child);

impl Leader {
    /// Runs `script` in a new session and returns the leader together with the PIDs printed on its first
    /// line.
    fn start(script: &str) -> (Self, Vec<Pid>) {
        // Redirect `sleep`'s stdout so only the script's own processes keep the pipe open.
        let script = format!("{script}\nexec sleep 1000 >/dev/null");
        let mut leader = Command::new("sh")
            .args(["-c", &format!("exec {SETSID} sh -c \"$0\""), &script])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();

        let mut line = String::new();
        let mut output = BufReader::new(leader.stdout.take().unwrap());
        let leader = Self(leader);
        output.read_line(&mut line).unwrap();
        assert!(!line.is_empty(), "no program printed an ID: {script}");

        let ids = line
            .split_whitespace()
            .map(|id| Pid::from_raw(id.parse().unwrap()).unwrap())
            .collect();
        (leader, ids)
    }

    fn id(&self) -> Pid {
        Pid::from_child(&self.0)
    }
}

impl Drop for Leader {
    fn drop(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

/// Returns whether the process still has a live thread. An exited process can remain in the process table as
/// a zombie when its parent, such as a container's PID 1, never reaps it.
fn is_running(id: Pid) -> bool {
    if cfg!(target_os = "macos") {
        let script = format!("ps -o stat= -p {id} | grep -qv '[EZ]'");
        let found = Command::new("sh").args(["-c", &script]).status();
        return found.unwrap().success();
    }

    let threads = std::fs::read_dir(format!("/proc/{id}/task"));
    threads.into_iter().flatten().flatten().any(|thread| {
        let status = std::fs::read_to_string(thread.path().join("stat"));
        status.is_ok_and(|status| !status.contains(") Z ") && !status.contains(") X "))
    })
}

#[tokio::test]
async fn ends_processes_in_other_groups() {
    let script = r#"perl -e 'setpgrp; $| = 1; print "$$\n"; exec @ARGV' sleep 1000 &"#;
    let (mut leader, ids) = Leader::start(script);

    end(leader.id()).await;
    assert!(!is_running(ids[0]));
    assert!(leader.0.try_wait().unwrap().is_none(), "the leader ended");
}

/// Linux reports a process whose main thread has exited as if the whole process had ended.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn ends_a_process_whose_main_thread_has_ended() {
    let directory = tempfile::tempdir().unwrap();
    let program = directory.path().join("program");
    let source = program.with_extension("c");
    let code = "#include <pthread.h>
        #include <stdio.h>
        #include <unistd.h>
        static pthread_t main_thread;
        static void *run(void *argument) {
            pthread_join(main_thread, NULL);
            printf(\"%d\\n\", getpid());
            fflush(stdout);
            for (;;) pause();
        }
        int main(void) {
            pthread_t thread;
            main_thread = pthread_self();
            pthread_create(&thread, NULL, run, NULL);
            pthread_exit(NULL);
        }";
    std::fs::write(&source, code).unwrap();

    // `cc` is available wherever Rust itself builds.
    let mut compiler = Command::new("cc");
    compiler.args(["-pthread", "-o"]).args([&program, &source]);
    assert!(compiler.status().unwrap().success());

    let (leader, ids) = Leader::start(&format!("{} &", program.display()));
    assert!(is_running(ids[0]));

    end(leader.id()).await;
    assert!(!is_running(ids[0]));
}

/// The paused clock skips the grace-period wait before `SIGKILL`.
#[tokio::test(start_paused = true)]
async fn kills_a_process_that_ignores_sigterm() {
    let script = r#"sh -c 'trap "" TERM; echo $$; while :; do sleep 1000; done' &"#;
    let (leader, ids) = Leader::start(script);

    let started = Instant::now();
    end(leader.id()).await;
    assert!(!is_running(ids[0]));
    assert!(started.elapsed() >= GRACE_PERIOD);
}

#[tokio::test]
async fn ends_a_process_that_starts_during_the_end() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("id");
    let script = format!(
        r#"sh -c 'trap "sleep 1000 & echo \$! >{}; exit" TERM; echo $$; while :; do sleep 0.01; done' &"#,
        file.display()
    );
    let (leader, _) = Leader::start(&script);

    end(leader.id()).await;
    let printed = std::fs::read_to_string(file).unwrap();
    let id = Pid::from_raw(printed.trim().parse().unwrap()).unwrap();
    assert!(!is_running(id));
}

#[tokio::test]
async fn leaves_a_process_that_started_its_own_session() {
    let (leader, ids) = Leader::start(&format!("{SETSID} sh -c 'echo $$; exec sleep 1000' &"));

    end(leader.id()).await;
    assert!(is_running(ids[0]));

    kill_process(ids[0], Signal::KILL).unwrap();
}

/// Nobody reaps the exited process, so its PID stays in the process table as a zombie.
#[tokio::test]
async fn does_not_wait_for_a_process_that_has_ended() {
    let (leader, _) = Leader::start("true & echo $!");

    tokio::time::timeout(Duration::from_secs(4), end(leader.id()))
        .await
        .expect("it waits for a process without an end");
}
