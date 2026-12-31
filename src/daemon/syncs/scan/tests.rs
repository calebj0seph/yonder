use std::{
    fs,
    sync::{Mutex, mpsc},
};

use tokio::{sync::mpsc::unbounded_channel, time::timeout};

use super::*;
use crate::{
    daemon::syncs::tests::{create, name, network},
    test_moments::{self, Moment},
};

const LIMIT: Duration = Duration::from_secs(30);

/// Windows refuses to rename a directory while any subdirectory inside it is open.
#[tokio::test]
async fn closes_the_directories_of_idle_threads_while_a_cancelled_scan_waits_for_a_read() {
    let network = network(&["devbox"]);
    let syncs = network.syncs();
    create(&network, &syncs, "my-project", &["devbox"])
        .await
        .unwrap();
    let name = name("my-project");
    let sync = syncs.registry.lock().await.syncs()[&name].clone();

    let root = network.path("my-project");
    let directories = ["one", "two"].map(|directory| root.join(directory));
    for directory in &directories {
        fs::create_dir_all(directory.join("nested")).unwrap();
        fs::write(directory.join("nested/file"), "content").unwrap();
    }

    let (report_read, mut reads) = unbounded_channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let resumed = Mutex::new(resumed);
    let wait = move |moment| {
        if moment == Moment::FileRead {
            let _ = report_read.send(());
            // Each `()` from the test resumes one of the reads, and dropping `resume` resumes them all.
            let _ = resumed.lock().unwrap().recv();
        }
    };
    test_moments::set(sync.directory.path(), Some(Arc::new(wait)));

    let scan = syncs.scan(&name, &sync, Reads::Changed);
    let both_read = async {
        reads.recv().await.unwrap();
        reads.recv().await.unwrap();
    };
    select! {
        _ = scan => panic!("the scan ended before the test resumed its reads"),
        reads = timeout(LIMIT, both_read) => reads.expect("only one thread reads files"),
    }
    test_moments::set(sync.directory.path(), None);
    // The first round finds no idle thread, so only a later one can close the directory.
    sleep(CLOSE_INTERVAL * 2).await;
    resume.send(()).unwrap();

    let rename_one = async {
        while !directories
            .iter()
            .any(|directory| fs::rename(directory, root.join("renamed")).is_ok())
        {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(LIMIT, rename_one)
        .await
        .expect("the directory of the idle thread stays open");
}
