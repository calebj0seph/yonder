//! Lists of paths in the text output.

use crate::{ipc::sync::LocalFiles, sync::scan::LeftOut, transport::escape_controls};

/// Maximum number of paths of each kind shown by [`shorten`] and [`path_lines`] in text output.
const MAX_PATHS: usize = 10;

pub fn is_directory(path: &str) -> bool {
    path.ends_with('/')
}

/// Formats up to [`MAX_PATHS`] paths for each labelled group, with aligned labels. Files are listed
/// before directories, because files are more informative and many directories exist only to hold them.
pub fn path_lines<const N: usize>(kinds: [(&str, &[String]); N]) -> Vec<String> {
    let width = kinds.iter().map(|(kind, _)| kind.len()).max().unwrap_or(0);

    kinds
        .into_iter()
        .flat_map(|(kind, paths)| {
            shorten(&files_first(paths), |path| escape_controls(path))
                .into_iter()
                .map(move |line| format!("  {kind:width$}  {line}"))
        })
        .collect()
}

pub fn files_first(paths: &[String]) -> Vec<&String> {
    let mut paths: Vec<_> = paths.iter().collect();
    paths.sort_by_key(|path| is_directory(path));
    paths
}

/// Formats the section listing paths skipped on `place`, or returns an empty string when none were
/// skipped.
pub fn left_out_text(place: &str, left_out: &[LeftOut]) -> String {
    if left_out.is_empty() {
        return String::new();
    }

    let lines = shorten(left_out, |one| {
        let path = escape_controls(&one.path);
        format!("{path}: {}", escape_controls(&one.message))
    });
    format!("\n\nSkipped {place}:\n  {}", lines.join("\n  "))
}

/// Formats the notice explaining why executable bits could not be determined, or returns an empty
/// string when there was no problem.
pub fn executable_problem_text(files: &LocalFiles) -> String {
    let Some(problem) = &files.executable_problem else {
        return String::new();
    };

    let hint_line = problem
        .hint
        .as_ref()
        .map(|hint| format!("\n  {hint}"))
        .unwrap_or_default();
    format!(
        "\n\nYonder cannot determine which files are executable and which are symlinks, so it \
         keeps the executable bits and symlinks from the last copy:\n  {}{hint_line}",
        problem.message
    )
}

/// Formats up to [`MAX_PATHS`] items with `line`, adding a trailing count line if more items remain.
pub fn shorten<T>(items: &[T], line: impl Fn(&T) -> String) -> Vec<String> {
    let mut lines: Vec<_> = items.iter().take(MAX_PATHS).map(line).collect();
    if items.len() > MAX_PATHS {
        let count = items.len() - MAX_PATHS;
        lines.push(format!("({count} more, shown with --json)"));
    }
    lines
}
