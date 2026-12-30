//! Translates a `.yonderignore` line into a regular expression matching the same paths as git.

use regex_syntax::hir::{Class, ClassBytes, ClassBytesRange, Hir, Look, Repetition};
use unicode_normalization::UnicodeNormalization;

/// Effect of a single `.yonderignore` line on paths it matches.
#[derive(Debug)]
pub struct Rule {
    pub line: usize,
    /// Whether the line starts with `!`, re-including paths excluded by an earlier line.
    pub is_negative: bool,
    pub is_for_directories: bool,
}

/// Path matcher produced from one `.yonderignore` line.
#[derive(Debug)]
pub enum Paths {
    /// Any entry with this exact file name, at any depth.
    Named(Vec<u8>),
    /// Only this exact path relative to the root.
    One(Vec<u8>),
    /// Regex matched against a full path relative to the root, with `/` separators.
    Matching(Hir),
}

/// Reason a pattern is malformed and would not match what the author intended. Git silently ignores such
/// mistakes, which in Yonder would cause excluded files to be copied.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PatternError {
    #[error("unclosed `[` without a matching `]`. Write `\\[` for a literal `[`")]
    Unclosed,
    #[error(
        "non-ASCII characters such as `é` are not supported inside `[...]`. Write a separate \
         pattern for each character"
    )]
    NotAscii,
    #[error("the range `{}-{}` inside `[...]` is empty. Put the lower character first", .0.escape_ascii(), .1.escape_ascii())]
    EmptyRange(u8, u8),
    #[error("`[:{0}:]` is not a known character class")]
    UnknownGroup(String),
    #[error("dangling `\\` with nothing after it. Write `\\\\` for a literal `\\`")]
    Backslash,
}

/// Normalises `text` to Unicode NFC, combining accents with their base letters where Unicode has a composed
/// form.
pub fn compose(text: &str) -> String {
    text.nfc().collect()
}

/// Parses one non-comment line with its line ending stripped. Returns `None` when the line contains no
/// pattern.
pub fn parse(line: usize, text: &str) -> Result<Option<(Rule, Paths)>, PatternError> {
    let text = without_spaces_at_end(text);
    let positive = text.strip_prefix('!');
    let text = positive.unwrap_or(text);
    let directory = text.strip_suffix('/');
    let text = directory.unwrap_or(text);
    if text.is_empty() {
        return Ok(None);
    }

    let rule = Rule {
        line,
        is_negative: positive.is_some(),
        is_for_directories: directory.is_some(),
    };

    // `a` matches at every depth, but `/a` and `a/b` only from the root.
    let is_from_root = text.contains('/');
    let (mut parts, end) = translate(text.strip_prefix('/').unwrap_or(text))?;
    let paths = match (parts.is_empty(), is_from_root) {
        (true, true) => Paths::One(end),
        (true, false) => Paths::Named(end),
        (false, _) => {
            if !is_from_root {
                parts.insert(0, directories());
            }
            parts.insert(0, Hir::look(Look::Start));
            parts.extend([Hir::literal(end), Hir::look(Look::End)]);
            Paths::Matching(Hir::concat(parts))
        }
    };

    Ok(Some((rule, paths)))
}

/// Strips trailing unescaped spaces, keeping one preceded by a backslash (for example, `a\  ` means `a`
/// with one space).
fn without_spaces_at_end(line: &str) -> &str {
    let mut end = 0;
    let mut chars = line.char_indices();
    while let Some((_, char)) = chars.next() {
        if char == '\\' {
            chars.next();
        }
        if char != ' ' {
            end = chars.offset();
        }
    }

    &line[..end]
}

/// Splits a pattern into regex parts up to the last wildcard and the trailing literal bytes after it.
fn translate(pattern: &str) -> Result<(Vec<Hir>, Vec<u8>), PatternError> {
    let mut parts = Vec::new();
    // Compose each literal run as a whole, because a combining accent can be preceded by a backslash.
    let mut literal = String::new();
    let mut rest = pattern;
    while let Some(first) = take(&mut rest) {
        let part = match first {
            '?' => one_of(not_slash()),

            '*' => {
                let before = &pattern[..pattern.len() - rest.len() - 1];
                let after_stars = rest.trim_start_matches('*');
                // Two or more `*` cross directories only as a full path component: `a**b` means `a*b`.
                let is_double =
                    after_stars.len() < rest.len() && (before.is_empty() || before.ends_with('/'));
                rest = after_stars;

                match rest.strip_prefix('/') {
                    // `**/a` also matches `a` at the root, so the slash is optional along with the leading
                    // directories.
                    Some(after_slash) if is_double => {
                        rest = after_slash;
                        directories()
                    }
                    // Unlike `**/a`, git requires at least one directory for `**\/a`, so leave the escaped
                    // slash literal.
                    _ if is_double && (rest.is_empty() || rest.starts_with(r"\/")) => any(),
                    _ => repeat(None, one_of(not_slash())),
                }
            }

            '[' => one_of(class(&mut rest)?),
            '\\' => {
                literal.push(take(&mut rest).ok_or(PatternError::Backslash)?);
                continue;
            }
            _ => {
                literal.push(first);
                continue;
            }
        };

        parts.push(Hir::literal(compose(&literal).into_bytes()));
        parts.push(part);
        literal.clear();
    }

    Ok((parts, compose(&literal).into_bytes()))
}

/// Parses a character class such as `[a-c_]` after its opening `[`. Matches one byte and never `/`.
fn class(rest: &mut &str) -> Result<ClassBytes, PatternError> {
    let negated = rest.strip_prefix(['!', '^']);
    *rest = negated.unwrap_or(rest);

    let mut class = ClassBytes::empty();
    // Previous byte that `-` can start a range from. After a range or group, `-` is literal, as in `[0-9-_]`.
    let mut start = None;
    let mut is_first = true;
    // A `]` at the start is an ordinary character.
    while is_first || !rest.starts_with(']') {
        is_first = false;

        if let Some(after) = rest.strip_prefix("[:") {
            let (name, after) = after.split_once(']').ok_or(PatternError::Unclosed)?;
            // Without a colon before the `]`, the `[` and the `:` are ordinary characters.
            if let Some(name) = name.strip_suffix(':') {
                class.union(&group(name)?);
                *rest = after;
                start = None;
                continue;
            }
        }

        if let Some(from) = start
            && let Some(after) = rest.strip_prefix('-')
            && !after.starts_with(']')
        {
            *rest = after;
            let to = member(rest)?;
            if from > to {
                return Err(PatternError::EmptyRange(from, to));
            }
            class.push(ClassBytesRange::new(from, to));
            start = None;
            continue;
        }

        let byte = member(rest)?;
        class.push(ClassBytesRange::new(byte, byte));
        start = Some(byte);
    }

    take(rest);
    if negated.is_some() {
        class.negate();
    }

    class.intersect(&not_slash());
    Ok(class)
}

/// Consumes one ASCII character from a character class, unescaping a leading backslash.
fn member(rest: &mut &str) -> Result<u8, PatternError> {
    let mut char = take(rest);
    if char == Some('\\') {
        char = take(rest);
    }

    match char {
        Some(char) if char.is_ascii() => Ok(char as u8),
        Some(_) if rest.contains(']') => Err(PatternError::NotAscii),
        _ => Err(PatternError::Unclosed),
    }
}

/// Returns the ASCII bytes in a POSIX character class such as `[:digit:]`.
fn group(name: &str) -> Result<ClassBytes, PatternError> {
    let is_member: fn(&u8) -> bool = match name {
        "alnum" => u8::is_ascii_alphanumeric,
        "alpha" => u8::is_ascii_alphabetic,
        "blank" => |byte| matches!(byte, b' ' | b'\t'),
        "cntrl" => u8::is_ascii_control,
        "digit" => u8::is_ascii_digit,
        "graph" => u8::is_ascii_graphic,
        "lower" => u8::is_ascii_lowercase,
        "print" => |byte| matches!(byte, b' '..=b'~'),
        "punct" => u8::is_ascii_punctuation,
        // Git does not count a vertical tab or a form feed.
        "space" => |byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r'),
        "upper" => u8::is_ascii_uppercase,
        "xdigit" => u8::is_ascii_hexdigit,
        _ => return Err(PatternError::UnknownGroup(name.to_owned())),
    };

    let members = (0..=u8::MAX).filter(is_member);
    Ok(ClassBytes::new(
        members.map(|byte| ClassBytesRange::new(byte, byte)),
    ))
}

fn take(rest: &mut &str) -> Option<char> {
    let mut chars = rest.chars();
    let first = chars.next();
    *rest = chars.as_str();
    first
}

fn not_slash() -> ClassBytes {
    let mut class = ClassBytes::new([ClassBytesRange::new(b'/', b'/')]);
    class.negate();
    class
}

fn one_of(class: ClassBytes) -> Hir {
    Hir::class(Class::Bytes(class))
}

fn repeat(max: Option<u32>, sub: Hir) -> Hir {
    Hir::repetition(Repetition {
        min: 0,
        max,
        greedy: true,
        sub: Box::new(sub),
    })
}

/// Matches any byte sequence, including `/`.
fn any() -> Hir {
    repeat(
        None,
        one_of(ClassBytes::new([ClassBytesRange::new(0, u8::MAX)])),
    )
}

/// Matches zero or more directory prefixes, each ending with `/`.
fn directories() -> Hir {
    repeat(Some(1), Hir::concat(vec![any(), Hir::literal(*b"/")]))
}
