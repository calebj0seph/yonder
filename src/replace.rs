//! Replacing the content of a file.

use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
};

/// Replaces a file's content by writing a temporary file and renaming it into place, so an interruption
/// leaves either the old or the new content. If `path` is a symlink, the symlink stays in place and its
/// target is replaced. On Windows, the new file inherits its directory's default access rules, and
/// another program can briefly find no file at `path`.
pub fn replace(path: &Path, content: &[u8]) -> io::Result<()> {
    replace_with(path, content, |new, old| fs::rename(new, old))
}

/// Like [`replace`], but preserves the existing file's access rules on Windows as well. On Windows, an
/// interruption during replacement can leave no file at `path`.
pub fn replace_and_keep_access(path: &Path, content: &[u8]) -> io::Result<()> {
    replace_with(path, content, move_over)
}

fn replace_with(
    path: &Path,
    content: &[u8],
    move_into_place: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> io::Result<()> {
    let target = match fs::canonicalize(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
            path.to_owned()
        }
        resolved => resolved?,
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
    move_into_place(&temporary.into_temp_path(), &target)?;

    // Without syncing the directory, a power cut could bring the old file back. Windows does not support
    // syncing directories.
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    Ok(())
}

/// Moves `new` into `old`'s place, where `old` may be open in another program, while preserving `old`'s
/// access rules.
fn move_over(new: &Path, old: &Path) -> io::Result<()> {
    // Unlike `rename`, `ReplaceFile` preserves `old`'s access rules. It fails when `old` does not exist,
    // and it can also fail after removing `old`. Falling back to `rename` is safe only when `old` is gone.
    #[cfg(windows)]
    {
        let replaced = match (new.to_str(), old.to_str()) {
            (Some(new), Some(old)) => {
                winsafe::ReplaceFile(old, new, None, winsafe::co::REPLACEFILE::default())
                    .map_err(crate::windows::os_error)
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
