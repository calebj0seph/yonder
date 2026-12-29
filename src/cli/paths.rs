//! Lists of paths in the text output.

use crate::{ipc::sync::LocalFiles, sync::scan::LeftOut, transport::escape_controls};

/// The number of paths of each kind that the text names.
const MAX_PATHS: usize = 10;

pub fn is_directory(path: &str) -> bool {
    path.ends_with('/')
}

/// Returns a line for each of the first paths of some kinds, with the kind before it. The files come
/// first, because they say more, and many directories exist only because of them.
pub fn path_lines<const N: usize>(kinds: [(&str, &[String]); N]) -> Vec<String> {
    let widths = kinds.iter().map(|(kind, _)| kind.len());
    let width = widths.max().unwrap_or(0);
    let lines = kinds.into_iter().flat_map(|(kind, paths)| {
        let lines = shorten(&files_first(paths), |path| escape_controls(path));
        lines
            .into_iter()
            .map(move |line| format!("  {kind:width$}  {line}"))
    });
    lines.collect()
}

pub fn files_first(paths: &[String]) -> Vec<&String> {
    let mut paths: Vec<_> = paths.iter().collect();
    paths.sort_by_key(|path| is_directory(path));
    paths
}

/// Returns the text about what was left out in a place, or nothing when there is nothing like that.
pub fn left_out_text(place: &str, left_out: &[LeftOut]) -> String {
    if left_out.is_empty() {
        return String::new();
    }
    let lines = shorten(left_out, |one| {
        let path = escape_controls(&one.path);
        format!("{path}: {}", escape_controls(&one.message))
    });
    format!("\n\nLeft out on {place}:\n  {}", lines.join("\n  "))
}

/// Returns the reason that Yonder could not find out which files are executable, or nothing when it could.
pub fn executable_problem_text(files: &LocalFiles) -> String {
    let Some(problem) = &files.executable_problem else {
        return String::new();
    };
    let hint = problem.hint.iter().map(|hint| format!("\n  {hint}"));
    format!(
        "\n\nYonder does not know whether some files are executable, and keeps the executable bits \
         that it copied last. The reason is:\n  {}{}",
        problem.message,
        hint.collect::<String>()
    )
}

/// Returns the lines of the first items, and one that counts the others.
pub fn shorten<T>(items: &[T], line: impl Fn(&T) -> String) -> Vec<String> {
    let mut lines: Vec<_> = items.iter().take(MAX_PATHS).map(line).collect();
    if items.len() > MAX_PATHS {
        let count = items.len() - MAX_PATHS;
        lines.push(format!("({count} more, which --json lists)"));
    }
    lines
}
