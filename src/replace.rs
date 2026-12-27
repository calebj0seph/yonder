//! Replacing a file in one step.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
};

/// Replaces the content of a file in one step, so that an interruption leaves either the old or
/// the new content. A new file keeps the old one's permissions, and a symlink keeps its place.
pub fn replace(path: &Path, content: &[u8]) -> io::Result<()> {
    let target = match fs::canonicalize(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
            path.to_owned()
        }
        target => target?,
    };
    let directory = target.parent().expect("a file has a parent directory");
    let mut temporary =
        tempfile::Builder::new().make_in(directory, |path| File::create_new(path))?;
    if let Ok(metadata) = fs::metadata(&target) {
        temporary
            .as_file()
            .set_permissions(metadata.permissions())?;
    }
    temporary.write_all(content)?;
    temporary.as_file().sync_all()?;
    move_over(&temporary.into_temp_path(), &target)?;
    // Without this, a power cut could bring the old file back. Windows cannot do it.
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    Ok(())
}

/// Moves a file to the place of another file, which may be open in another program.
fn move_over(new: &Path, old: &Path) -> io::Result<()> {
    // Unlike `rename`, `ReplaceFile` keeps the old file's access rules. It fails when there is no
    // old file, and it can fail after it has removed the old file. Only then is `rename` safe.
    #[cfg(windows)]
    {
        let replaced = match (new.to_str(), old.to_str()) {
            (Some(new), Some(old)) => {
                winsafe::ReplaceFile(old, new, None, winsafe::co::REPLACEFILE::default())
                    .map_err(|error| io::Error::from_raw_os_error(error.raw().cast_signed()))
            }
            _ => Err(io::Error::other("the path is not valid Unicode")),
        };
        match replaced {
            Ok(()) => return Ok(()),
            Err(error) if old.try_exists()? => return Err(error),
            Err(_) => {}
        }
    }
    fs::rename(new, old)
}
