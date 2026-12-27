//! Names each version of the source code, because development builds share one version number.

use std::{
    env, fs,
    hash::{DefaultHasher, Hash, Hasher},
    path::Path,
};

fn main() {
    let mut hasher = DefaultHasher::new();
    for path in ["Cargo.toml", "Cargo.lock", "src"] {
        println!("cargo::rerun-if-changed={path}");
        hash(Path::new(path), &mut hasher);
    }
    let version = env::var("CARGO_PKG_VERSION").unwrap();
    println!(
        "cargo::rustc-env=YONDER_BUILD={version}+{:016x}",
        hasher.finish()
    );
}

fn hash(path: &Path, hasher: &mut DefaultHasher) {
    path.hash(hasher);
    if path.is_dir() {
        let entries = fs::read_dir(path).unwrap();
        let mut paths: Vec<_> = entries.map(|entry| entry.unwrap().path()).collect();
        paths.sort();
        for path in paths {
            hash(&path, hasher);
        }
    } else {
        fs::read(path).unwrap().hash(hasher);
    }
}
