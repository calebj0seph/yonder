use std::fs::File;

/// Fails, so that no server runs without a sandbox unless its administrator has turned that off.
pub fn confine(_root: &File) -> Result<(), &'static str> {
    Err("Yonder has no sandbox for macOS yet")
}
