//! The text of `yonder sync status`.

use super::{
    state_text,
    watching::{automatic_text, watched_text},
};
use crate::{
    cli::{
        paths::{executable_problem_text, is_directory, left_out_text, path_lines},
        table::table,
    },
    error::how_to_start,
    ipc::sync::{DifferentPaths, State, SyncReport},
    transport::escape_controls,
};

#[cfg(test)]
mod tests;

pub fn status_text(sync: &SyncReport) -> String {
    let directory = sync.directory.as_deref().unwrap_or("-");
    let mut text = format!(
        "{}\n  directory    {}\n  watched      {}",
        sync.name,
        escape_controls(directory),
        watched_text(sync.watching.as_ref()),
    );

    if let Some(keeps_remote) = sync.keeps_remote {
        let answer = if keeps_remote { "yes" } else { "no" };
        text += &format!("\n  keep remote  {answer}");
    }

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

    text += &flush_advice(sync);
    text += &automatic_text(sync);

    if let Some(files) = &sync.local_files {
        text += &left_out_text("in the local directory", &files.left_out);
        text += &executable_problem_text(files);
    }

    text
}

/// Formats advice on bringing the servers up to date, or returns an empty string when the comparison found no
/// differences.
fn flush_advice(sync: &SyncReport) -> String {
    let has_differences = sync
        .servers
        .iter()
        .filter_map(|on| on.differences.as_ref())
        .any(|differences| difference_count(differences) != (0, 0));
    if !has_differences {
        return String::new();
    }

    let name = &sync.name;
    let is_stopped = sync.servers.iter().any(|on| on.state == State::Stopped);
    if is_stopped {
        format!(
            "\n\nThe sync is stopped. {}, then run `yonder flush {name}` to bring the remote copies up to \
             date.",
            how_to_start(name)
        )
    } else {
        format!("\n\nRun `yonder flush {name}` to bring the remote copies up to date.")
    }
}

/// Counts the files and directories that a flush would create, change or remove.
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
    let (file_count, directory_count) = difference_count(differences);
    let files = format!(
        "{file_count} file{}",
        if file_count == 1 { "" } else { "s" }
    );
    match directory_count {
        0 => files,
        1 => format!("{files}, 1 directory"),
        count => format!("{files}, {count} directories"),
    }
}

fn difference_lines(differences: &DifferentPaths) -> Vec<String> {
    let DifferentPaths {
        create,
        change,
        remove,
        keep,
    } = differences;

    path_lines([
        ("create", create),
        ("change", change),
        ("remove", remove),
        ("keep", keep),
    ])
}

pub fn size_text(bytes: u64) -> String {
    let units = [(1_000_000_000, "GB"), (1_000_000, "MB"), (1_000, "kB")];
    match units.into_iter().find(|&(unit, _)| bytes >= unit) {
        Some((unit, name)) => format!("{:.1} {name}", bytes as f64 / unit as f64),
        None => format!("{bytes} bytes"),
    }
}
