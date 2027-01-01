//! Tests that a scan which relies on the cache finds the same as one that reads everything, after random
//! changes to the directory, to `.yonderignore` and to the cache, also while a scan runs.

use std::{
    collections::VecDeque,
    env, fs,
    sync::atomic::{AtomicBool, Ordering},
};

use proptest::{collection::vec, option, prelude::*};

use super::*;
use crate::sync::ignore::IGNORE_FILE;

/// Paths that are files, directories or symlinks at different times. Some names sort between a directory and
/// what is in it.
const PATHS: [&str; 14] = [
    "a", "a-b", "a0", "b", "c", "a/a", "a/b", "a/b/c", "a/b/c/d", "a/c", "b/a", "b/a/b", "c/b",
    "c/b/a",
];

const PATTERNS: [&str; 6] = [
    "# none\n",
    "a\n",
    "/b/\n",
    "b/*\n!b/a\n",
    "c\n!c/\n",
    "/a/b/c\n",
];

#[derive(Clone, Debug)]
enum Change {
    /// Writes new content to a path, also if a directory is there or a file is in the place of its parent.
    Write {
        path: usize,
        age: Age,
    },
    CreateDirectory(usize),
    Remove(usize),
    /// Moves a file or a whole tree, replacing what is at the other path.
    Rename {
        from: usize,
        to: usize,
    },
    /// Creates a symlink with one of [`PATHS`] as its target.
    Link {
        path: usize,
        target: usize,
    },
    #[cfg(unix)]
    SetExecutable(usize, bool),
    SetPatterns(usize),
    RemovePatterns,
}

/// When a file was last modified. The next scan has to read only a new file again.
#[derive(Clone, Copy, Debug)]
enum Age {
    New,
    /// Long ago, at a time that no other file has.
    Old,
    /// At the same time as many other files, as if they came from an archive.
    Shared,
}

#[derive(Clone, Debug)]
enum CacheChange {
    Delete,
    /// Changes a bit at this share of the length.
    Damage(f64),
    CutOff(f64),
    Forget(usize),
}

/// Changes, and then a scan without any further change.
#[derive(Clone, Debug)]
struct Phase {
    before: Vec<Change>,
    cache: Option<CacheChange>,
    /// Another scan before the last one, during which the directory changes.
    disturbed: Option<Disturbed>,
}

#[derive(Clone, Debug)]
struct Disturbed {
    /// Changes during the scan, each entry specifying how many test moments to wait after the previous one.
    changes: Vec<(usize, Vec<Change>)>,
    /// The number of test moments after which nobody waits for the scan any more.
    cancelled_after: Option<usize>,
}

/// No scan can notice another content with the same time if it `is_during_scan`.
fn change(is_during_scan: bool) -> impl Strategy<Value = Change> {
    // Files often come back to the first paths.
    let path = || prop_oneof![0..2_usize, 0..PATHS.len()];
    let age = prop_oneof![
        3 => Just(Age::New),
        2 => Just(Age::Old),
        5 => Just(if is_during_scan { Age::Old } else { Age::Shared }),
    ];
    let any_change = prop_oneof![
        10 => (path(), age).prop_map(|(path, age)| Change::Write { path, age }),
        1 => path().prop_map(Change::CreateDirectory),
        2 => path().prop_map(Change::Remove),
        4 => (path(), path()).prop_map(|(from, to)| Change::Rename { from, to }),
        1 => (path(), path()).prop_map(|(path, target)| Change::Link { path, target }),
        1 => (0..PATTERNS.len()).prop_map(Change::SetPatterns),
        1 => Just(Change::RemovePatterns),
    ];
    #[cfg(unix)]
    let any_change = prop_oneof![
        16 => any_change,
        1 => (path(), any::<bool>()).prop_map(|(path, is_executable)| {
            Change::SetExecutable(path, is_executable)
        }),
    ];
    any_change
}

fn cache_change() -> impl Strategy<Value = CacheChange> {
    prop_oneof![
        1 => Just(CacheChange::Delete),
        1 => (0.0..1.0).prop_map(CacheChange::Damage),
        1 => (0.0..1.0).prop_map(CacheChange::CutOff),
        2 => (0..PATHS.len()).prop_map(CacheChange::Forget),
    ]
}

fn phase() -> impl Strategy<Value = Phase> {
    let disturbed = (
        vec((0..12_usize, vec(change(true), 1..3)), 0..4),
        option::weighted(0.3, 0..12_usize),
    )
        .prop_map(|(changes, cancelled_after)| Disturbed {
            changes,
            cancelled_after,
        });
    (
        vec(change(false), 0..6),
        option::weighted(0.3, cache_change()),
        option::weighted(0.5, disturbed),
    )
        .prop_map(|(before, cache, disturbed)| Phase {
            before,
            cache,
            disturbed,
        })
}

/// Makes the changes to one directory.
struct Changer {
    root: PathBuf,
    /// Number of files written so far. It makes the content of each file and the time of an old one unique.
    written: Mutex<u64>,
}

/// The content and the modification time of each file.
type Files = HashMap<PathBuf, (Vec<u8>, SystemTime)>;

impl Changer {
    fn files(&self) -> Files {
        let files = PATHS.iter().map(|path| self.root.join(path));
        files
            .filter(|path| path.symlink_metadata().is_ok_and(|found| found.is_file()))
            .map(|path| {
                let modified = path.metadata().unwrap().modified().unwrap();
                let content = fs::read(&path).unwrap();
                (path, (content, modified))
            })
            .collect()
    }

    /// Gives each file another time that has the same one as in `scanned`, but another content, because a scan
    /// cannot notice such a change. Without `scanned`, no file keeps a time that others can get.
    fn make_visible(&self, scanned: Option<&Files>) {
        for (path, (content, modified)) in self.files() {
            let is_hidden = match scanned {
                Some(scanned) => scanned
                    .get(&path)
                    .is_some_and(|(old, time)| *time == modified && *old != content),
                None => modified == SystemTime::UNIX_EPOCH,
            };
            if is_hidden {
                let mut written = self.written.lock().unwrap();
                *written += 1;
                set_modified(&path, old_time(*written)).unwrap();
            }
        }
    }

    /// Makes a change as far as the operating system allows it. Windows refuses some while a scan has a
    /// directory open.
    fn change(&self, change: &Change) -> io::Result<()> {
        match *change {
            Change::Write { path, age } => {
                let path = self.make_way(path)?;
                let mut written = self.written.lock().unwrap();
                *written += 1;
                // All contents have the same length.
                fs::write(&path, format!("{:06}", *written))?;
                match age {
                    Age::New => {}
                    Age::Old => set_modified(&path, old_time(*written))?,
                    Age::Shared => set_modified(&path, SystemTime::UNIX_EPOCH)?,
                }
            }
            Change::CreateDirectory(path) => fs::create_dir(self.make_way(path)?)?,
            Change::Remove(path) => remove(&self.root.join(PATHS[path]))?,
            Change::Rename { from, to } => {
                let is_inside = |inner: &str, outer: &str| Path::new(inner).starts_with(outer);
                let [from, to] = [from, to].map(|path| PATHS[path]);
                let from_path = self.root.join(from);
                if !is_inside(from, to)
                    && !is_inside(to, from)
                    && from_path.symlink_metadata().is_ok()
                {
                    let to = PATHS.iter().position(|path| *path == to).unwrap();
                    fs::rename(from_path, self.make_way(to)?)?;
                }
            }
            Change::Link { path, target } => {
                symlink(PATHS[target], &self.make_way(path)?);
            }
            #[cfg(unix)]
            Change::SetExecutable(path, is_executable) => {
                use std::os::unix::fs::PermissionsExt;

                let path = self.root.join(PATHS[path]);
                if path.symlink_metadata()?.is_file() {
                    let mode = if is_executable { 0o755 } else { 0o644 };
                    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
                }
            }
            Change::SetPatterns(patterns) => {
                fs::write(self.root.join(IGNORE_FILE), PATTERNS[patterns])?;
            }
            Change::RemovePatterns => fs::remove_file(self.root.join(IGNORE_FILE))?,
        }
        Ok(())
    }

    /// Returns the path to one of [`PATHS`] after removing what is there or in the place of a parent.
    fn make_way(&self, path: usize) -> io::Result<PathBuf> {
        let mut parent = self.root.clone();
        let relative = Path::new(PATHS[path]);
        for name in relative.parent().into_iter().flatten() {
            parent.push(name);
            if !parent.symlink_metadata().is_ok_and(|found| found.is_dir()) {
                let _ = remove(&parent);
                fs::create_dir(&parent)?;
            }
        }

        let path = self.root.join(relative);
        let _ = remove(&path);
        Ok(path)
    }
}

fn old_time(number: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000 + number)
}

fn set_modified(path: &Path, time: SystemTime) -> io::Result<()> {
    File::options().write(true).open(path)?.set_modified(time)
}

/// Removes a file, a link or a whole tree.
fn remove(path: &Path) -> io::Result<()> {
    if path.symlink_metadata()?.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path).or_else(|_| fs::remove_dir(path))
    }
}

fn change_cache(place: &Place, change: &CacheChange) {
    let path = place.cache();
    let Ok(mut content) = fs::read(&path) else {
        return;
    };

    let share_of = |content: &[u8], share: f64| (content.len() as f64 * share) as usize;
    match change {
        CacheChange::Delete => return fs::remove_file(path).unwrap(),
        CacheChange::Damage(share) => {
            let position = share_of(&content, *share);
            content[position] ^= 1;
        }
        CacheChange::CutOff(share) => content.truncate(share_of(&content, *share)),
        CacheChange::Forget(file) => {
            return forget_in_cache(&path, &[super::path(PATHS[*file])]).unwrap();
        }
    }
    fs::write(path, content).unwrap();
}

/// Everything that a scan returns, in a form that can be compared.
#[derive(Debug, PartialEq)]
struct Result {
    index: Index,
    size: u64,
    large: HashMap<WirePath, Stat>,
    link_targets: HashSet<ContentId>,
    left_out: Vec<LeftOut>,
}

impl From<Scan> for Result {
    fn from(scan: Scan) -> Self {
        Self {
            index: Index::clone(&scan.index),
            size: scan.size,
            large: HashMap::clone(&scan.large),
            link_targets: scan.link_targets,
            left_out: scan.left_out,
        }
    }
}

/// Reads every file with a cache of its own.
fn scan_everything(place: &Place) -> Scan {
    let cache = place.0.path().join("other-cache");
    let stop = CancellationToken::new();
    let scan = scan_directory(&place.root(), &cache, Reads::All, Threads::Many, &stop).unwrap();
    fs::remove_file(cache).unwrap();
    scan
}

/// Scans `place` while `disturbed` changes it, with a thread or several. Also returns whether the scan was
/// still going on after the last change.
fn scan_disturbed(
    place: &Place,
    changer: &Arc<Changer>,
    disturbed: Disturbed,
    threads: Threads,
) -> (std::result::Result<Scan, ScanError>, bool) {
    let stop = CancellationToken::new();
    let was_last_moment = Arc::new(AtomicBool::new(false));
    let act = {
        let (changer, stop) = (Arc::clone(changer), stop.clone());
        let was_last_moment = Arc::clone(&was_last_moment);
        let left = Mutex::new((VecDeque::from(disturbed.changes), disturbed.cancelled_after));
        move |_| {
            let mut left = left.lock().unwrap();
            let (changes, cancelled_after) = &mut *left;
            was_last_moment.store(false, Ordering::Relaxed);
            match cancelled_after {
                Some(0) => stop.cancel(),
                Some(moments) => *moments -= 1,
                None => {}
            }

            while let Some((moments, _)) = changes.front_mut() {
                if *moments > 0 {
                    *moments -= 1;
                    break;
                }
                for change in changes.pop_front().unwrap().1 {
                    let _ = changer.change(&change);
                }
                was_last_moment.store(true, Ordering::Relaxed);
            }
        }
    };

    test_moments::set(&place.root(), Some(Arc::new(act)));
    let scan = scan_directory(
        &place.root(),
        &place.cache(),
        Reads::Changed,
        threads,
        &stop,
    );
    test_moments::set(&place.root(), None);
    (scan, !was_last_moment.load(Ordering::Relaxed))
}

/// Checks that `scan` has a file wherever there is one after the scan that existed the whole time, also if it
/// moved there meanwhile. Otherwise a flush would delete the file on the servers. A scan that could not read
/// everything says so, and the flush keeps what is on the servers. Each content belongs to one file only.
///
/// Windows does not tell when a directory has changed, so a scan can miss a file there that moves.
#[cfg(unix)]
fn check_disturbed(
    scan: &Scan,
    before: &Scan,
    after: &Scan,
) -> std::result::Result<(), TestCaseError> {
    if scan.left_out.iter().any(|one| one.reason.is_unread()) {
        return Ok(());
    }

    let contents_before: Vec<_> = before.index.values().collect();
    for (path, entry) in after.index.iter() {
        let existed = contents_before.iter().any(|old| old.has_content_of(entry));
        if matches!(entry, Entry::File { .. }) && existed {
            let found = scan.index.get(path);
            prop_assert!(
                found.is_some_and(|found| *found != Entry::Directory),
                "the scan has missed `{}`",
                path.as_str()
            );
        }
    }
    Ok(())
}

fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 24;
    }
    config
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn a_scan_with_a_cache_finds_the_same_as_one_that_reads_everything(
        phases in vec(phase(), 1..10),
        is_automatic in any::<bool>(),
    ) {
        let threads = if is_automatic { Threads::One } else { Threads::Many };
        let place = Place::new(&[]);
        for number in 0..100 {
            // Nothing changes these files, so the cache always has much more than the changes.
            place.write(&format!("kept/{number}"), "");
            let kept = place.root().join(format!("kept/{number}"));
            set_modified(&kept, old_time(0)).unwrap();
        }
        let changer = Arc::new(Changer { root: place.root(), written: Mutex::default() });

        let mut scanned = Files::new();
        for phase in phases {
            for change in &phase.before {
                let _ = changer.change(change);
            }
            if let Some(change) = &phase.cache {
                change_cache(&place, change);
            }
            changer.make_visible(Some(&scanned));

            if let Some(disturbed) = phase.disturbed {
                changer.make_visible(None);
                #[cfg(unix)]
                let before = scan_everything(&place);
                let is_cancelled = disturbed.cancelled_after.is_some();
                match scan_disturbed(&place, &changer, disturbed, threads) {
                    #[cfg(unix)]
                    (Ok(scan), true) => {
                        check_disturbed(&scan, &before, &scan_everything(&place))?;
                    }
                    (Ok(_), _) => {}
                    (Err(ScanError::Stopped), _) => prop_assert!(is_cancelled),
                    (Err(ScanError::IgnoreFile(IgnoreFileError::Changing)), _) => {}
                    (Err(error), _) => panic!("{error}"),
                }
            }

            let stop = CancellationToken::new();
            let root = place.root();
            let scan = scan_directory(&root, &place.cache(), Reads::Changed, threads, &stop).unwrap();
            prop_assert_eq!(Result::from(scan), Result::from(scan_everything(&place)));
            scanned = changer.files();
        }
    }
}
