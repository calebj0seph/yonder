//! The text of `yonder sync status`.

use super::state_text;
use crate::{
    cli::table::table,
    ipc::sync::{DifferentPaths, LocalFiles, SyncReport},
    transport::escape_controls,
};

#[cfg(test)]
mod tests;

/// The number of paths of each kind that the text names.
const MAX_PATHS: usize = 10;

pub fn status_text(sync: &SyncReport) -> String {
    let directory = sync.directory.as_deref().unwrap_or("-");
    let mut text = format!(
        "{}\n  directory    {}",
        sync.name,
        escape_controls(directory)
    );
    if let Some(files) = &sync.local_files {
        let ignore_file = if files.has_ignore_file {
            ".yonderignore"
        } else {
            "none"
        };
        text += &format!(
            "\n  files        {} ({})\n  ignore file  {ignore_file}",
            files.count,
            size_text(files.size)
        );
    }

    let rows: Vec<_> = sync
        .servers
        .iter()
        .map(|server| {
            let differences = server.differences.as_ref();
            [
                server.server.to_string(),
                state_text(server.state),
                differences.map_or("-".to_owned(), difference_text),
                escape_controls(server.path.as_deref().unwrap_or("-")),
            ]
        })
        .collect();
    let header = ["SERVER", "STATE", "DIFFERENT", "PATH"];
    text += &format!("\n\n{}", table(header, &rows));

    for server in &sync.servers {
        let differences = server.differences.as_ref();
        let lines = differences.map(difference_lines).unwrap_or_default();
        if !lines.is_empty() {
            text += &format!("\n\nOn {}:\n{}", server.server, lines.join("\n"));
        }
    }
    let mut compared = sync.servers.iter().filter_map(|on| on.differences.as_ref());
    if compared.any(|differences| difference_count(differences) != (0, 0)) {
        text += "\n\nThis version of Yonder does not copy files yet.";
    }
    if let Some(files) = &sync.local_files
        && !files.left_out.is_empty()
    {
        text += &format!(
            "\n\nLeft out on this machine:\n{}",
            left_out_lines(files).join("\n")
        );
    }
    text
}

/// Counts the files and the directories that copying would create, change or remove.
fn difference_count(differences: &DifferentPaths) -> (usize, usize) {
    let DifferentPaths {
        create,
        change,
        remove,
        keep: _,
    } = differences;
    let paths = [create, change, remove].into_iter().flatten();
    let (directories, files): (Vec<_>, Vec<_>) = paths.partition(|path| is_directory(path));
    (files.len(), directories.len())
}

fn difference_text(differences: &DifferentPaths) -> String {
    let (files, directories) = difference_count(differences);
    let files = format!("{files} file{}", if files == 1 { "" } else { "s" });
    match directories {
        0 => files,
        1 => format!("{files}, 1 directory"),
        count => format!("{files}, {count} directories"),
    }
}

fn is_directory(path: &str) -> bool {
    path.ends_with('/')
}

fn difference_lines(differences: &DifferentPaths) -> Vec<String> {
    let DifferentPaths {
        create,
        change,
        remove,
        keep,
    } = differences;
    let kinds = [
        ("create", create),
        ("change", change),
        ("remove", remove),
        ("keep", keep),
    ];
    let lines = kinds.into_iter().flat_map(|(kind, paths)| {
        // The files say more, and many directories exist only because of them.
        let mut paths: Vec<_> = paths.iter().collect();
        paths.sort_by_key(|path| is_directory(path));
        let lines = shorten(&paths, |path| escape_controls(path));
        lines
            .into_iter()
            .map(move |line| format!("  {kind:6}  {line}"))
    });
    lines.collect()
}

fn left_out_lines(files: &LocalFiles) -> Vec<String> {
    let lines = shorten(&files.left_out, |one| {
        let path = escape_controls(&one.path);
        format!("{path}: {}", escape_controls(&one.message))
    });
    lines.into_iter().map(|line| format!("  {line}")).collect()
}

/// Returns the lines of the first items, and one that counts the others.
fn shorten<T>(items: &[T], line: impl Fn(&T) -> String) -> Vec<String> {
    let mut lines: Vec<_> = items.iter().take(MAX_PATHS).map(line).collect();
    if items.len() > MAX_PATHS {
        let count = items.len() - MAX_PATHS;
        lines.push(format!("({count} more, which --json lists)"));
    }
    lines
}

fn size_text(bytes: u64) -> String {
    let units = [(1_000_000_000, "GB"), (1_000_000, "MB"), (1_000, "kB")];
    match units.into_iter().find(|&(unit, _)| bytes >= unit) {
        Some((unit, name)) => format!("{:.1} {name}", bytes as f64 / unit as f64),
        None => format!("{bytes} bytes"),
    }
}
