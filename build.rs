//! Computes a build identifier from the source code, because development builds share one package
//! version, and enables `has_server` on platforms where `yonder serve` can run.

use std::{
    env, fs,
    hash::{DefaultHasher, Hash, Hasher},
    path::Path,
};

fn main() {
    // On Linux, the sandbox names the system calls for these architectures. The server is not tested on
    // Intel Macs.
    let target = ["OS", "ARCH"].map(|part| env::var(format!("CARGO_CFG_TARGET_{part}")).unwrap());
    println!("cargo::rustc-check-cfg=cfg(has_server)");
    if let ["linux", "x86_64" | "aarch64"] | ["macos", "aarch64"] =
        target.each_ref().map(String::as_str)
    {
        println!("cargo::rustc-cfg=has_server");
    }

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
