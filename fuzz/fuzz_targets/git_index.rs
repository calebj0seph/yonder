//! Fuzzes parsing of git index files, which can come from someone else.
#![no_main]

use libfuzzer_sys::fuzz_target;
use yonder::sync::git::index_file::IndexFile;

fuzz_target!(|content: &[u8]| {
    if let Ok(index) = IndexFile::new(content.to_owned()) {
        index.for_each(|path, _| assert!(path.len() <= content.len()));
    }
});
