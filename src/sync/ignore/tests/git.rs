//! Compares our `.yonderignore` pattern matching against `git check-ignore`.

use std::{
    collections::{BTreeSet, HashSet},
    io::Write,
    process::{Child, Stdio},
};

use proptest::{array::uniform4, collection::vec, prelude::*, sample::select};

use super::*;
use crate::test_git;

/// Ignore file content paired with paths to test. Directory paths end with `/`.
const CASES: &[(&str, &[&str])] = &[
    ("*.{js,ts}", &["a.js", "a.ts", "a.{js,ts}"]),
    (
        ".env.*\n!.env.{prod,stage}",
        &[".env.prod", ".env.{prod,stage}"],
    ),
    ("{a}\nb}\n{c", &["a", "{a}", "b", "b}", "c", "{c"]),
    ("\\{a\\}", &["a", "{a}"]),
    ("[{]a[}]", &["a", "{a}"]),
    ("[!!]{b,c}[d]", &["abd", "a{b,c}d"]),
    ("[a]{b,c}", &["ab", "ac", "a{b,c}"]),
    ("a", &["a", "b", "x/a", "a/x"]),
    ("/a", &["a", "x/a"]),
    ("a/", &["a", "x/a/", "y/a/z"]),
    ("a/b", &["a/b", "x/a/b"]),
    ("*", &["a", ".a", "x/a"]),
    ("*\n!*/\n!*.rs", &["a", "a.rs", "x/a.rs", "x/b"]),
    ("a/*\n!a/b", &["a/b", "a/c"]),
    ("a\n!a/b", &["a/b", "b"]),
    ("**/a", &["a", "x/a", "x/y/a"]),
    ("a/**", &["a/", "x/a/b"]),
    ("/a/**", &["a/b", "a/c/d", "x/a/b"]),
    ("a/**/b", &["a/b", "a/x/b", "a/x/y/b", "ab"]),
    ("a**b", &["ab", "axb", "a/b"]),
    ("a*b", &["ab", "axb", "a/b"]),
    ("a?b", &["ab", "axb", "a/b"]),
    ("/a[!b]c", &["axc", "a/c"]),
    ("[a-c]x", &["ax", "dx"]),
    ("[!a-c]x\n[^d]y", &["ax", "dx", "cy", "dy"]),
    ("[[:digit:]]", &["1", "a"]),
    ("# a\n\\#b\n\\!c", &["# a", "a", "#b", "!c"]),
    ("a  \n b\r\nc\\ ", &["a", " b", "b", "c", "c "]),
    ("A", &["a", "b"]),
    ("cache[0-9-_]*", &["cache1", "cache-", "cache_", "cacheA"]),
    ("**\\/a", &["a", "x/a", "x/y/a"]),
    ("***/build.log", &["build.log", "a/b/build.log"]),
    ("a\r", &["a", "a\r"]),
];

/// Versions of git before 2.52 wrongly match `a/bc` here.
const CASE_SINCE_GIT_2_52: (&str, &[&str]) = ("a/b**/c", &["a/bx/c", "a/bc", "a/bx/y/c"]);

/// Ignore file content paired with paths to check.
type Case = (String, Vec<String>);

/// A repository in which each case has a directory with its own ignore file.
struct Git {
    directory: TestDirectory,
    is_since_2_52: bool,
}

impl Git {
    /// Returns `None` if `git` is unavailable.
    fn new() -> Option<Self> {
        let directory = TestDirectory::new();

        let output = test_git::command(directory.path(), &["--version"])
            .output()
            .ok()?;
        let version = String::from_utf8(output.stdout).unwrap();
        let mut numbers = version
            .split([' ', '.'])
            .filter_map(|part| part.parse::<u32>().ok());
        let is_since_2_52 = (numbers.next().unwrap(), numbers.next().unwrap()) >= (2, 52);

        test_git::run(directory.path(), &["init", "-q"]);
        Some(Self {
            directory,
            is_since_2_52,
        })
    }

    /// Starts `git check-ignore` reading NUL-separated paths from stdin and printing excluded paths.
    fn check(&self) -> Child {
        let settings = ["-c", "core.ignoreCase=false", "-c", "core.excludesFile="];
        let arguments = ["check-ignore", "--no-index", "-z", "--stdin"];

        test_git::command(self.directory.path(), &[&settings[..], &arguments].concat())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Returns every `(content, path, in_git)` triple where our matcher disagrees with `git`. Because
    /// `git` compares raw bytes, both the ignore files and paths are passed in composed Unicode form.
    fn differences(&self, cases: &[Case]) -> Vec<(String, String, bool)> {
        let mut input = Vec::new();
        for (number, (content, paths)) in cases.iter().enumerate() {
            let root = self.directory.path().join(number.to_string());
            fs::create_dir_all(&root).unwrap();
            fs::write(root.join(".gitignore"), compose(content)).unwrap();
            for path in paths {
                // Git looks at the disk to find out what is a directory.
                if path.ends_with('/') {
                    fs::create_dir_all(root.join(path)).unwrap();
                }

                let path = compose(path.trim_end_matches('/'));
                input.extend(format!("{number}/{path}\0").bytes());
            }
        }

        let mut check = self.check();
        let mut stdin = check.stdin.take().unwrap();
        let written = std::thread::spawn(move || stdin.write_all(&input));
        let output = check.wait_with_output().unwrap();
        written.join().unwrap().unwrap();

        // The status is 1 when git leaves out nothing.
        assert!(
            output.status.code().is_some_and(|code| code < 2),
            "{output:?}"
        );

        let listed = String::from_utf8(output.stdout).unwrap();
        let left_out: HashSet<_> = listed.split_terminator('\0').collect();

        let mut differences = Vec::new();
        for (number, (content, paths)) in cases.iter().enumerate() {
            let patterns = parse(content).unwrap();
            for path in paths {
                let name = path.trim_end_matches('/');
                let in_git = left_out.contains(&*format!("{number}/{}", compose(name)));
                if leaves_out(&patterns, name, path.ends_with('/')) != in_git {
                    differences.push((content.clone(), path.clone(), in_git));
                }
            }
        }
        differences
    }
}

/// Literal characters and strings used in generated patterns and paths.
const TEXTS: &[&str] = &[
    "a", "b", "ab", "1", "-", "_", ".", "{", "}", ",", "!", "#", "^", "]", ":", " ", "A", "\u{e9}",
    "e\u{301}",
];

/// Fragments used inside generated `[...]` character classes.
const MEMBERS: &[&str] = &[
    "a",
    "b",
    "1",
    "-",
    "-",
    "_",
    "!",
    "^",
    "]",
    "[",
    ":",
    "[:",
    ":]",
    "\\",
    "\\]",
    "\\-",
    "\\\\",
    "/",
    " ",
    "{",
    "a-c",
    "0-9",
    "A-Z",
    "!-~",
    "[:digit:]",
    "[:alpha:]",
    "[:punct:]",
    "[:x:]",
    "0-9-",
    "a-c-",
    "\u{e9}",
];

/// Path fragments generated to test wildcard matching.
const COVERED: &[&str] = &[
    "", "a", "b", "1", "-", "_", "[", "]", ":", "\u{e9}", "/", "a/", "/b", "a/b/1",
];

/// Generates one pattern fragment along with fragments for four candidate paths.
fn part() -> impl Strategy<Value = (String, [String; 4])> {
    let same = |text: &str| std::array::from_fn(|_| text.to_owned());
    let covered = || uniform4(select(COVERED).prop_map(str::to_owned));
    let one = || uniform4(select([TEXTS, &["[", "\\", "/"]].concat()).prop_map(str::to_owned));
    let class = (select(&["", "", "!", "^"][..]), vec(select(MEMBERS), 1..5));

    prop_oneof![
        5 => select(TEXTS).prop_map(move |text| (text.to_owned(), same(text))),
        2 => Just(("/".to_owned(), same("/"))),
        2 => (select(&["*", "**", "***", "****"][..]), covered()).prop_map(|(stars, names)| (stars.to_owned(), names)),
        2 => (select(&["**/", "/**", "/**/", "***/"][..]), covered()).prop_map(|(stars, names)| {
            (stars.to_owned(), names.map(|name| stars.replace('*', "").replacen('/', &format!("/{name}/"), 1)))
        }),
        1 => one().prop_map(|names| ("?".to_owned(), names)),
        2 => select([TEXTS, &["*", "?", "[", "\\", "/"]].concat())
            .prop_map(move |text| (format!("\\{text}"), same(text))),
        4 => (class, one()).prop_map(|((negation, members), names)| {
            (format!("[{negation}{}]", members.concat()), names)
        }),
    ]
}

/// Generates one ignore-file line along with candidate paths.
fn line() -> impl Strategy<Value = (String, Vec<String>)> {
    let start = select(&["", "", "", "!", "!", "/", "!/"][..]);
    let end = select(&["", "", "", "", "/", "  ", "\\ ", "\\", "\r"][..]);

    (start, vec(part(), 1..5), end).prop_map(|(start, parts, end)| {
        let pattern: String = parts.iter().map(|(pattern, _)| &**pattern).collect();
        let end_of_name = if end == "\\ " { " " } else { "" };
        let name = |index: usize| {
            let names = parts.iter().map(|(_, names)| &*names[index]);
            names.chain([end_of_name]).collect()
        };

        (format!("{start}{pattern}{end}"), (0..4).map(name).collect())
    })
}

/// Generates a valid ignore file by discarding lines our parser rejects. The first line often excludes
/// broadly so later negation lines can re-include paths.
fn case() -> impl Strategy<Value = Case> {
    let first = select(&["", "*", "a", "a*/", "/*"][..]);
    (first, vec(line(), 1..4)).prop_map(|(first, lines)| {
        let mut content = first.to_owned();
        let mut paths = BTreeSet::new();
        for (line, names) in lines {
            if parse(&line).is_ok() {
                content = format!("{content}\n{line}");
            }

            for name in names {
                let mut parts = name.split('/').filter(|part| !part.is_empty()).peekable();
                // On Windows, git treats a backslash as a path separator, and names of only dots or spaces
                // are invalid or refer to another directory.
                let is_name = |part: &str| {
                    !part.trim_matches(['.', ' ']).is_empty()
                        && !(cfg!(windows) && part.contains('\\'))
                };

                if parts.peek().is_some() && parts.clone().all(is_name) {
                    let path = parts.collect::<Vec<_>>().join("/");
                    paths.extend([format!("{path}/1"), format!("a/{path}"), path]);
                }
            }
        }

        (content, paths.into_iter().collect())
    })
}

/// Runs 7 cases (about 1,600 paths each) by default, or respects `PROPTEST_CASES` for longer runs.
fn config() -> ProptestConfig {
    let mut config = ProptestConfig::default();
    if std::env::var_os("PROPTEST_CASES").is_none() {
        config.cases = 7;
    }
    config
}

#[test]
fn leaves_out_the_same_paths() {
    let Some(git) = Git::new() else { return };

    let paths = |paths: &[&str]| paths.iter().map(|path| (*path).to_owned()).collect();
    let cases: Vec<_> = CASES
        .iter()
        .chain(git.is_since_2_52.then_some(&CASE_SINCE_GIT_2_52))
        .map(|(content, names)| ((*content).to_owned(), paths(names)))
        .collect();
    assert_eq!(git.differences(&cases), []);
}

#[test]
fn has_the_same_groups_of_characters() {
    let Some(git) = Git::new() else { return };

    let groups =
        "alnum alpha blank cntrl digit graph lower print punct space upper xdigit".split(' ');
    let characters = ('\u{1}'..='\u{7f}').filter(|char| !['/', '\\'].contains(char));
    let paths: Vec<_> = characters.map(|char| format!("a{char}b")).collect();
    let cases: Vec<_> = groups
        .map(|group| (format!("a[[:{group}:]]b"), paths.clone()))
        .collect();
    assert_eq!(git.differences(&cases), []);
}

#[test]
fn leaves_out_the_same_random_paths() {
    // The random patterns contain ones that earlier versions match differently.
    let Some(git) = Git::new().filter(|git| git.is_since_2_52) else {
        return;
    };
    proptest!(config(), |(cases in vec(case(), 100))| {
        prop_assert_eq!(git.differences(&cases), []);
    });
}
