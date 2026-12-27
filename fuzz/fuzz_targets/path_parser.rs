#![no_main]

use std::path::{Component, Path};

use libfuzzer_sys::fuzz_target;
use yonder::sync::path::WirePath;

fuzz_target!(|path: String| {
    if let Ok(parsed) = WirePath::try_from(path.clone()) {
        assert_eq!(parsed.as_str(), path);
        assert!(!path.contains('\0'));

        // The standard library drops a `.` or empty component, so a path that has one
        // does not survive being rebuilt from its normal components.
        let normal: Vec<_> = Path::new(&path)
            .components()
            .map(|component| match component {
                Component::Normal(name) => name.to_str().unwrap(),
                other => panic!("{path:?} has the component {other:?}"),
            })
            .collect();
        assert_eq!(normal.join("/"), path);
    }
});
