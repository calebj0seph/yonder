use clap::Parser;

use super::Cli;

const PAGES: [&str; 4] = [
    include_str!("../../README.md"),
    include_str!("../../CONTRIBUTING.md"),
    include_str!("../../docs/guide.md"),
    include_str!("../../skills/yonder/SKILL.md"),
];

/// Splits a command as a shell does, up to the first operator such as `<`.
fn arguments(line: &str) -> Vec<String> {
    let mut arguments = Vec::new();
    for (index, part) in line.split('"').enumerate() {
        if index % 2 == 1 {
            arguments.push(part.to_owned());
            continue;
        }

        let words = part.split_whitespace().take_while(|word| *word != "<");
        arguments.extend(words.map(str::to_owned));
    }

    arguments
}

mod documentation {
    use super::*;

    #[test]
    fn names_only_commands_that_exist() {
        let commands: Vec<_> = PAGES
            .into_iter()
            .flat_map(str::lines)
            .map(str::trim)
            .filter(|line| line.starts_with("yonder "))
            .collect();
        assert!(commands.len() > 20, "{commands:?}");

        for command in commands {
            if let Err(error) = Cli::try_parse_from(arguments(command)) {
                panic!("{command}\n{error}");
            }
        }
    }
}
