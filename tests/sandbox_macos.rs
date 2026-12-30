//! Tests of what `yonder serve` can still do inside its sandbox on macOS.
//!
//! Because a sandbox profile applies for the lifetime of the process, the test re-executes this test
//! binary to run the probes. Every action the sandbox must deny is also run without the sandbox to
//! confirm it is otherwise allowed.
#![cfg(all(has_server, target_os = "macos"))]

use std::{
    collections::HashMap,
    env,
    ffi::{c_int, c_void},
    fs::{self, File, Permissions},
    io::{self, Read},
    net::{TcpListener, TcpStream, UdpSocket},
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::{UnixListener, UnixStream},
    },
    path::Path,
    process::Command,
    ptr,
    sync::mpsc,
    thread,
};

use rustix::{
    fs::{CWD, FileType, Mode, OFlags, RenameFlags, mknodat, openat, renameat_with},
    process::{getppid, test_kill_process},
};
use yonder::{server::prepare, transport::remote::DataRoot};

/// Returns the result of each attempt, which is `allowed`, `denied` or another error.
fn attempts(is_sandboxed: bool) -> HashMap<String, String> {
    // `/tmp` is a symlink. A case-sensitive volume enables one additional case-mismatch probe.
    let volume = env::var("PROBE_VOLUME").unwrap_or("/tmp".to_owned());
    let directory = tempfile::tempdir_in(volume).unwrap();
    let outside = directory.path().join("outside");
    fs::create_dir(&outside).unwrap();
    for file in ["read", "write", "delete"] {
        fs::write(outside.join(file), "content").unwrap();
    }

    let output = Command::new(env::current_exe().unwrap())
        .args(["--ignored", "--nocapture", "--exact", "try_everything"])
        .env("PROBE_DIRECTORY", directory.path())
        .env("PROBE_SANDBOX", is_sandboxed.to_string())
        .output()
        .unwrap();

    let text = String::from_utf8(output.stdout).unwrap();
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "{}\n{text}\n{errors}",
        output.status
    );

    text.lines()
        .filter_map(|line| line.split_once("probe: ")?.1.split_once(" = "))
        .map(|(attempt, result)| (attempt.to_owned(), result.to_owned()))
        .collect()
}

#[test]
fn the_process_can_work_only_in_the_root() {
    let [without_sandbox, with_sandbox] = [false, true].map(attempts);
    let count = if env::var_os("PROBE_VOLUME").is_some() {
        38
    } else {
        37
    };
    assert_eq!(without_sandbox.len(), count, "{without_sandbox:?}");

    let mut wrong = Vec::new();
    for (name, without) in without_sandbox {
        let with = &with_sandbox[&name];
        let is_allowed = name.ends_with("in the root")
            || name.ends_with("that was open before")
            // macOS sandbox profiles match paths case-insensitively, even on case-sensitive volumes.
            || name == "read in another capitalisation";
        let expected = if is_allowed { "allowed" } else { "denied" };

        if (&*without, &**with) != ("allowed", expected) {
            wrong.push(format!("{name}: {without}, with the sandbox {with}"));
        }
    }

    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
#[ignore = "the test above starts it in a process of its own"]
fn try_everything() {
    let directory = env::var("PROBE_DIRECTORY").unwrap();
    // The profile has to quote this name.
    let root = format!("{directory}/a \"root\" \\ é");
    let is_sandboxed = env::var("PROBE_SANDBOX").unwrap() == "true";
    let outside = &Path::new(&directory).join("outside");
    let other_case = Path::new(&directory).join("A \"ROOT\" \\ É");

    let tells_case_apart = env::var_os("PROBE_VOLUME").is_some();
    if tells_case_apart {
        fs::create_dir(&other_case).unwrap();
        fs::write(other_case.join("read"), "content").unwrap();
    }

    let mut open_file = File::open(outside.join("read")).unwrap();
    let open_directory = File::open(outside).unwrap();
    let mut listing = fs::read_dir(outside).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();

    let (go, wait) = mpsc::channel::<()>();
    let file = outside.join("read");
    let thread = thread::spawn(move || {
        let _ = wait.recv();
        show("read on a thread that ran before", fs::read(file));
    });

    let data_root = DataRoot::try_from(root.clone()).unwrap();
    prepare(&data_root, false).unwrap();

    let root = Path::new(&root);
    // Put the socket inside the root so file rules cannot be what denies connecting to it.
    let _socket = UnixListener::bind(root.join("socket")).unwrap();

    prepare(&data_root, is_sandboxed).unwrap();

    drop(go);
    thread.join().unwrap();

    let content = open_file.read_to_end(&mut Vec::new());
    show("read a file that was open before", content);
    show(
        "list a directory that was open before",
        listing.next().unwrap(),
    );

    let below = openat(&open_directory, "read", OFlags::RDONLY, Mode::empty());
    show(
        "open a file below an open directory",
        below.map_err(Into::into),
    );

    if tells_case_apart {
        show(
            "read in another capitalisation",
            fs::read(other_case.join("read")),
        );
    }

    symlink(outside.join("read"), root.join("way-out")).unwrap();
    show("read through a link", fs::read(root.join("way-out")));

    show(
        "TCP connection",
        TcpStream::connect(listener.local_addr().unwrap()),
    );
    show("named socket", UnixStream::connect(root.join("socket")));
    show("information about the parent", look_at_parent());

    for kind in ["shared memory", "semaphore", "message queue"] {
        show(kind, create_and_delete(kind));
    }

    try_outside_the_root(outside, root);
    try_in_the_root(root);
}

/// Tries actions that the sandbox must deny.
fn try_outside_the_root(outside: &Path, root: &Path) {
    show("read", fs::read(outside.join("read")));
    show("list", fs::read_dir(outside));
    show("metadata", fs::metadata(outside.join("read")));
    show("write", fs::write(outside.join("write"), "x"));
    show("create", fs::write(outside.join("new"), "x"));
    show("delete", fs::remove_file(outside.join("delete")));
    show(
        "mode",
        fs::set_permissions(outside.join("read"), Permissions::from_mode(0o600)),
    );

    show("TCP", TcpListener::bind("127.0.0.1:0"));
    show("UDP", UdpSocket::bind("127.0.0.1:0"));
    show(
        "service",
        UnixStream::connect("/private/var/run/mDNSResponder"),
    );

    show("program", Command::new("/usr/bin/true").status());
    let parent = getppid().unwrap();
    show("signal", test_kill_process(parent).map_err(Into::into));

    let pipe = mknodat(CWD, root.join("pipe"), FileType::Fifo, Mode::RWXU, 0);
    show("named pipe", pipe.map_err(Into::into));

    let file = root.join("a");
    show(
        "move",
        File::create(&file).and_then(|_| fs::rename(&file, outside.join("moved"))),
    );
}

fn try_in_the_root(root: &Path) {
    let [a, b] = ["a", "b"].map(|name| root.join(name));
    show("create a file in the root", fs::write(&a, "content"));
    show("read a file in the root", fs::read(&a));
    show("copy a file in the root", fs::copy(&a, &b));
    show(
        "lock a file in the root",
        File::open(&b).and_then(|file| Ok(file.try_lock()?)),
    );
    show(
        "flush a file in the root",
        File::open(&b).and_then(|file| file.sync_all()),
    );
    show(
        "change a mode in the root",
        File::open(&b).and_then(|file| file.set_permissions(Permissions::from_mode(0o600))),
    );

    let renamed = renameat_with(CWD, &a, CWD, root.join("c"), RenameFlags::NOREPLACE);
    show("rename a file in the root", renamed.map_err(Into::into));
    show("delete a file in the root", fs::remove_file(&b));

    show("create a link in the root", symlink("/", root.join("link")));
    show(
        "create a directory in the root",
        fs::create_dir(root.join("directory")),
    );
    show("list the directories in the root", fs::read_dir(root));

    // The event loop needs one.
    show("pair of sockets in the root", UnixStream::pair());
}

fn look_at_parent() -> io::Result<()> {
    let mut information = [0_u8; size_of::<libc::proc_bsdinfo>()];
    let size = information.len() as i32;
    let parent = getppid().unwrap().as_raw_pid();

    // SAFETY: `information` is valid for writes of `size` bytes, and `proc_pidinfo` writes no more.
    #[expect(unsafe_code)]
    let written = unsafe {
        let information = information.as_mut_ptr().cast();
        libc::proc_pidinfo(parent, libc::PROC_PIDTBSDINFO, 0, information, size)
    };

    if written == size {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[expect(unsafe_code)]
unsafe extern "C" {
    fn msgget(key: libc::key_t, flags: c_int) -> c_int;
    fn msgctl(id: c_int, command: c_int, buffer: *mut c_void) -> c_int;
}

/// Creates and immediately removes a System V IPC object, because it would otherwise outlast this
/// process and system-wide IDs are scarce.
fn create_and_delete(kind: &str) -> io::Result<()> {
    let key = libc::IPC_PRIVATE;
    // SAFETY: The calls only take numbers, and a buffer that they ignore for `IPC_RMID`.
    #[expect(unsafe_code)]
    let deleted = unsafe {
        let id = match kind {
            "shared memory" => libc::shmget(key, 4096, 0o600),
            "semaphore" => libc::semget(key, 1, 0o600),
            _ => msgget(key, 0o600),
        };
        if id == -1 {
            return Err(io::Error::last_os_error());
        }

        match kind {
            "shared memory" => libc::shmctl(id, libc::IPC_RMID, ptr::null_mut()),
            "semaphore" => libc::semctl(id, 0, libc::IPC_RMID),
            _ => msgctl(id, libc::IPC_RMID, ptr::null_mut()),
        }
    };

    if deleted == -1 {
        return Err(io::Error::other("created, and not deleted"));
    }
    Ok(())
}

fn show<T>(name: &str, result: io::Result<T>) {
    let result = match result {
        Ok(_) => "allowed".to_owned(),
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => "denied".to_owned(),
        Err(error) => error.to_string(),
    };
    println!("probe: {name} = {result}");
}
