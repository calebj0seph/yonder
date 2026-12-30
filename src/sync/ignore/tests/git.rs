//! Compares our patterns with the ones of the real git.

use std::{
    collections::{BTreeSet, HashSet},
    io::Write,
    process::{Child, Stdio},
};

use proptest::{array::uniform4, collection::vec, prelude::*, sample::select};

use super::*;
use crate::test_git;

/// The content of an ignore file, and paths of which some are left out. Those of directories end
/// with `/`.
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
    ("a/b**/c", &["a/bx/c", "a/bc", "a/bx/y/c"]),
];

/// The content of an ignore file, and paths to ask about.
type Case = (String, Vec<String>);

/// A repository in which each case has a directory with its own ignore file.
struct Git(TestDirectory);

impl Git {
    /// Returns `None` without git, or with one before 2.52, where `a/b**/c` wrongly matches `a/bc`.
    fn new() -> Option<Self> {
        let directory = TestDirectory::new();
        let output = test_git::command(directory.path(), &["--version"])
            .output()
            .ok()?;
        let version = String::from_utf8(output.stdout).unwrap();
        let mut numbers = version
            .split([' ', '.'])
            .filter_map(|part| part.parse::<u32>().ok());
        if (numbers.next().unwrap(), numbers.next().unwrap()) < (2, 52) {
            return None;
        }
        test_git::run(directory.path(), &["init", "-q"]);
        Some(Self(directory))
    }

    /// Starts the command that reads paths from its input and prints the ones that are left out.
    fn check(&self) -> Child {
        let settings = ["-c", "core.ignoreCase=false", "-c", "core.excludesFile="];
        let arguments = ["check-ignore", "--no-index", "-z", "--stdin"];
        let mut command = test_git::command(self.0.path(), &[&settings[..], &arguments].concat());
        command.stdin(Stdio::piped()).stdout(Stdio::piped());
        command.spawn().unwrap()
    }

    /// Returns the cases and paths about which we and git differ, and what git says. Git compares bytes, so it
    /// gets the composed form of everything.
    fn differences(&self, cases: &[Case]) -> Vec<(String, String, bool)> {
        let mut input = Vec::new();
        for (number, (content, paths)) in cases.iter().enumerate() {
            let root = self.0.path().join(number.to_string());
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
        let output = String::from_utf8(output.stdout).unwrap();
        let left_out: HashSet<_> = output.split_terminator('\0').collect();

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

/// What stands for itself, in a pattern and in a name.
const TEXTS: &[&str] = &[
    "a", "b", "ab", "1", "-", "_", ".", "{", "}", ",", "!", "#", "^", "]", ":", " ", "A", "\u{e9}",
    "e\u{301}",
];

/// What can be inside a class.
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

/// What a wildcard can stand for.
const COVERED: &[&str] = &[
    "", "a", "b", "1", "-", "_", "[", "]", ":", "\u{e9}", "/", "a/", "/b", "a/b/1",
];

/// Makes a part of a pattern, and a part of each of four names that it can match.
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

/// Makes a line, and names that it can match.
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

/// Makes an ignore file without the lines that we refuse. The first line often leaves out much, so that a later
/// one can bring something back.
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
                // On Windows, git takes a backslash for a slash. A name of dots or spaces can be another directory.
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

/// `PROPTEST_CASES` sets another number of cases, for a long run. Each one asks about some 1,600 paths.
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
    let cases = CASES
        .iter()
        .map(|(content, names)| ((*content).to_owned(), paths(names)));
    assert_eq!(git.differences(&cases.collect::<Vec<_>>()), []);
}

#[test]
fn has_the_same_groups_of_characters() {
    let Some(git) = Git::new() else { return };
    let groups =
        "alnum alpha blank cntrl digit graph lower print punct space upper xdigit".split(' ');
    let characters = ('\u{1}'..='\u{7f}').filter(|char| !['/', '\\'].contains(char));
    let paths: Vec<_> = characters.map(|char| format!("a{char}b")).collect();
    let cases = groups.map(|group| (format!("a[[:{group}:]]b"), paths.clone()));
    assert_eq!(git.differences(&cases.collect::<Vec<_>>()), []);
}

#[test]
fn leaves_out_the_same_random_paths() {
    let Some(git) = Git::new() else { return };
    proptest!(config(), |(cases in vec(case(), 100))| {
        prop_assert_eq!(git.differences(&cases), []);
    });
}
