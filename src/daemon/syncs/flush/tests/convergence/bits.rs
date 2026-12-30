//! Executable bits on the client and server. On Unix, files store them in the file system (on the server
//! too when this build includes the server). On Windows, only the client has them, in the git index of a
//! repository containing the synced directory.

use std::{collections::BTreeMap, path::Path};

use super::{Node, read_tree};
use crate::sync::{ignore::IGNORE_FILE, index::Executable, path::WirePath};

fn files(root: &Path) -> Vec<WirePath> {
    let mut files = read_tree(root);
    files.retain(|_, node| matches!(node, Node::File(_)));
    files.into_keys().collect()
}

/// Sets the executable bit of the file selected by `number`, or untracks it from git on Windows when
/// `is_executable` is `None`.
pub fn set(root: &Path, number: usize, is_executable: Option<bool>) {
    if let Some(file) = find(root, number) {
        system::set(root, &file, is_executable);
    }
}

/// Returns the file at `number` (wrapping around), skipping `.yonderignore`. Changing `.yonderignore`'s mode
/// during each attempt of a scan makes a flush fail, because another program could also have changed the
/// patterns and undone that change.
pub fn find(root: &Path, number: usize) -> Option<WirePath> {
    let mut files = files(root);
    files.retain(|file| file.as_str() != IGNORE_FILE);
    let index = number.checked_rem(files.len())?;
    Some(files[index].clone())
}

/// Returns the executable bit of each file on the client.
pub fn on_client(root: &Path) -> BTreeMap<WirePath, Executable> {
    let bit = system::reader(root);
    files(root)
        .into_iter()
        .map(|path| (path.clone(), bit(&path)))
        .collect()
}

pub use system::{on_server, prepare};

#[cfg(unix)]
mod system {
    use std::{fs, os::unix::fs::PermissionsExt};

    use super::*;

    pub fn prepare(_root: &Path) {}

    pub fn set(root: &Path, path: &WirePath, is_executable: Option<bool>) {
        if let Some(is_executable) = is_executable {
            let mode = if is_executable { 0o755 } else { 0o644 };
            let permissions = fs::Permissions::from_mode(mode);
            fs::set_permissions(root.join(path.as_str()), permissions).unwrap();
        }
    }

    fn is_executable(root: &Path, path: &WirePath) -> bool {
        let found = fs::metadata(root.join(path.as_str())).unwrap();
        found.permissions().mode() & 0o100 != 0
    }

    pub fn reader(root: &Path) -> impl Fn(&WirePath) -> Executable {
        move |path| {
            if is_executable(root, path) {
                Executable::Yes
            } else {
                Executable::No
            }
        }
    }

    pub fn on_server(root: &Path) -> BTreeMap<WirePath, bool> {
        if !cfg!(has_server) {
            // Only a real server sets the bits.
            return BTreeMap::new();
        }

        files(root)
            .into_iter()
            .map(|path| (path.clone(), is_executable(root, &path)))
            .collect()
    }
}

#[cfg(windows)]
mod system {
    use std::{fs, path::PathBuf};

    use super::*;
    use crate::sync::git::index_file::tests::write;

    fn repository(root: &Path) -> PathBuf {
        root.with_file_name(".git")
    }

    pub fn prepare(root: &Path) {
        fs::create_dir(repository(root)).unwrap();
        fs::write(repository(root).join("HEAD"), "").unwrap();
        save(root, &BTreeMap::new());
    }

    /// Loads the tracked files, keyed by their lower-case paths relative to the repository root.
    fn load(root: &Path) -> BTreeMap<String, (String, bool)> {
        let text = fs::read_to_string(repository(root).join("tracked")).unwrap();
        text.lines()
            .map(|line| {
                let (bit, path) = line.split_at(1);
                (path.to_lowercase(), (path.to_owned(), bit == "x"))
            })
            .collect()
    }

    /// Replaces the git index as git does, so no reader sees a partial index.
    fn save(root: &Path, tracked: &BTreeMap<String, (String, bool)>) {
        let mut files: Vec<_> = tracked.values().collect();
        files.sort();

        let entries: Vec<_> = files
            .iter()
            .map(|(path, is_executable)| {
                let mode = if *is_executable { 0o100_755 } else { 0o100_644 };
                (mode, 0, path.as_str())
            })
            .collect();
        let index = write(&entries, true, 20);

        let repository = repository(root);
        fs::write(repository.join("index.lock"), index).unwrap();
        fs::rename(repository.join("index.lock"), repository.join("index")).unwrap();

        let lines: String = files
            .iter()
            .map(|(path, is_executable)| {
                let bit = if *is_executable { "x" } else { "-" };
                format!("{bit}{path}\n")
            })
            .collect();
        fs::write(repository.join("tracked"), lines).unwrap();
    }

    pub fn set(root: &Path, path: &WirePath, is_executable: Option<bool>) {
        if !repository(root).exists() {
            // The server copy has no git repository on Windows.
            return;
        }

        let path = format!("my-project/{}", path.as_str());
        let mut tracked = load(root);
        tracked.remove(&path.to_lowercase());
        if let Some(is_executable) = is_executable {
            tracked.insert(path.to_lowercase(), (path, is_executable));
        }

        save(root, &tracked);
    }

    pub fn reader(root: &Path) -> impl Fn(&WirePath) -> Executable {
        let tracked = load(root);
        move |path| match tracked.get(&format!("my-project/{}", path.as_str()).to_lowercase()) {
            Some((_, true)) => Executable::Yes,
            Some((_, false)) => Executable::No,
            None => Executable::NotSpecified,
        }
    }

    pub fn on_server(_root: &Path) -> BTreeMap<WirePath, bool> {
        BTreeMap::new()
    }
}
