use super::*;

fn parse(destination: &str) -> Result<Destination, InvalidDestination> {
    Destination::try_from(destination.to_owned())
}

#[test]
fn accepts_the_forms_that_ssh_accepts() {
    for destination in [
        "devbox",
        "user@devbox.example.com",
        "first.last+tag@203.0.113.5",
        "user@company@devbox",
        "ssh://user@devbox:2222",
        "ssh://[2001:db8::1]:22",
        "fe80::1%eth0",
    ] {
        assert_eq!(parse(destination).unwrap().as_str(), destination);
    }
}

#[test]
fn rejects_an_option() {
    for destination in ["-V", "user@-V", "-V@host", "ssh://-V", "ssh://user@-V"] {
        let result = parse(destination);
        assert_eq!(
            result,
            Err(InvalidDestination::LeadingDash),
            "{destination}"
        );
    }
}

#[test]
fn rejects_characters_with_a_meaning_in_a_shell() {
    for character in " \t\n'\"`$\\;&<>|(){}*?!#~=,\0é".chars() {
        let result = parse(&format!("user@dev{character}box"));
        assert_eq!(result, Err(InvalidDestination::Character(character)));
    }
}

#[test]
fn rejects_characters_that_ssh_decodes_in_a_uri() {
    for character in ['%', '+'] {
        let result = parse(&format!("ssh://dev{character}20team@devbox"));
        assert_eq!(result, Err(InvalidDestination::Character(character)));
    }
}

#[test]
fn rejects_an_empty_part() {
    for destination in ["", "@host", "user@", "ssh://"] {
        let result = parse(destination);
        assert_eq!(result, Err(InvalidDestination::Empty), "{destination:?}");
    }
}
