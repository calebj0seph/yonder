//! Translates a line of a `.yonderignore` into a regular expression that matches the same paths as git does.

use regex_syntax::hir::{Class, ClassBytes, ClassBytesRange, Hir, Look, Repetition};
use unicode_normalization::UnicodeNormalization;

/// What one line says about the paths that it matches.
#[derive(Debug)]
pub struct Rule {
    pub line: usize,
    /// Whether the line starts with `!`, which brings back what an earlier line leaves out.
    pub is_negative: bool,
    pub is_for_directories: bool,
}

/// The paths that a line matches.
#[derive(Debug)]
pub enum Paths {
    /// Everything with this name, at every depth.
    Named(Vec<u8>),
    /// Only this path.
    One(Vec<u8>),
    /// What the expression matches. It gets a whole path relative to the root, with `/` between names.
    Matching(Hir),
}

/// The reason that a pattern can never match what its author means. Git ignores such a mistake, but Yonder would
/// then copy a file that the user wants to leave out.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PatternError {
    #[error("a `[` has no `]` after it. Write `\\[` for the character itself")]
    Unclosed,
    #[error(
        "Yonder cannot read a character outside of ASCII, such as `é`, inside `[...]`. Write one pattern for \
         each letter"
    )]
    NotAscii,
    #[error("the range `{}-{}` inside `[...]` is empty. Put the lower end first", .0.escape_ascii(), .1.escape_ascii())]
    EmptyRange(u8, u8),
    #[error("`[:{0}:]` is not the name of a group of characters")]
    UnknownGroup(String),
    #[error("a `\\` has nothing after it. Write `\\\\` for the character itself")]
    Backslash,
}

/// Makes each accent a part of its letter where Unicode has such a letter (the form NFC).
pub fn compose(text: &str) -> String {
    text.nfc().collect()
}

/// Reads one line without its end, which is no comment. Returns `None` for a line that says nothing.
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

/// Removes the spaces at the end, except for one after a backslash: `a\  ` means `a` with one space.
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

/// Returns the expressions up to the last wildcard, and the text after it.
fn translate(pattern: &str) -> Result<(Vec<Hir>, Vec<u8>), PatternError> {
    let mut parts = Vec::new();
    // We compose this text as a whole, because an accent can have a backslash before it.
    let mut literal = String::new();
    let mut rest = pattern;
    while let Some(first) = take(&mut rest) {
        let part = match first {
            '?' => one_of(not_slash()),
            '*' => {
                let before = &pattern[..pattern.len() - rest.len() - 1];
                let after = rest.trim_start_matches('*');
                // Two or more stars cross directories only as a whole name: `a**b` means `a*b`.
                let is_double =
                    after.len() < rest.len() && (before.is_empty() || before.ends_with('/'));
                rest = after;
                match rest.strip_prefix('/') {
                    // `**/a` matches `a` too, so the slash belongs to the directories.
                    Some(after) if is_double => {
                        rest = after;
                        directories()
                    }
                    // With `**\/a`, git wants at least one directory.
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

/// Reads a class such as `[a-c_]` after its `[`. It matches one byte, and never a slash.
fn class(rest: &mut &str) -> Result<ClassBytes, PatternError> {
    let negated = rest.strip_prefix(['!', '^']);
    *rest = negated.unwrap_or(rest);
    let mut class = ClassBytes::empty();
    // What a `-` makes a range of. After a range or a group, a `-` is an ordinary character, as in `[0-9-_]`.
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

/// Takes one character of a class, which can have a backslash before it.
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

/// Returns the characters of a group such as `[:digit:]`.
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

/// Matches any text, with slashes too.
fn any() -> Hir {
    repeat(
        None,
        one_of(ClassBytes::new([ClassBytesRange::new(0, u8::MAX)])),
    )
}

/// Matches any number of directories with the slash after each one, or nothing.
fn directories() -> Hir {
    repeat(Some(1), Hir::concat(vec![any(), Hir::literal(*b"/")]))
}
