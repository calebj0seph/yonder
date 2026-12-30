//! Tables in the text output.

/// Lays out rows in columns that are as wide as their widest cell.
pub fn table<const N: usize>(header: [&str; N], rows: &[[String; N]]) -> String {
    let header = header.map(str::to_owned);
    let widths: [usize; N] = std::array::from_fn(|column| {
        let cells = rows.iter().chain([&header]);
        let widths = cells.map(|row| row[column].chars().count());
        widths.max().unwrap_or(0)
    });

    let line = |row: &[String; N]| {
        let cells = row.iter().zip(widths);
        let cells: Vec<_> = cells
            .map(|(cell, width)| format!("{cell:width$}"))
            .collect();
        cells.join("  ").trim_end().to_owned()
    };

    let lines: Vec<_> = [&header].into_iter().chain(rows).map(line).collect();
    lines.join("\n")
}
