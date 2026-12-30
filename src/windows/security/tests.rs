use std::{fs, process::Command};

use super::*;
use crate::{test_directory::TestDirectory, windows::current_user};

pub fn icacls(path: &Path, arguments: &[&str]) {
    let output = Command::new("icacls")
        .arg(path)
        .args(arguments)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
}

/// Returns the access rules of a file or pipe as text, with `USER` in place of the current user.
pub fn rules(path: &Path) -> String {
    let directory = TestDirectory::new();
    let saved = directory.path().join("rules");
    icacls(path, &["/save", saved.to_str().unwrap()]);

    let bytes = fs::read(saved).unwrap();
    let units: Vec<_> = bytes
        .as_chunks()
        .0
        .iter()
        .map(|unit| u16::from_le_bytes(*unit))
        .collect();
    let text = String::from_utf16(&units).unwrap();

    // The first line is the name.
    let rules = text.lines().nth(1).unwrap();
    let user = current_user().unwrap();
    let rules = rules.replace(&user, "USER");

    // Windows writes the built-in administrator, whose SID ends in 500, as `LA`.
    if user.ends_with("-500") {
        rules.replace(";LA)", ";USER)")
    } else {
        rules
    }
}

fn descriptor(text: &str) -> SecurityDescriptor {
    convert_string_security_descriptor_to_security_descriptor(text).unwrap()
}

/// Windows truncates UTF-16 strings at a NUL character and would ignore any rules after it.
#[test]
fn refuses_a_text_that_is_no_descriptor() {
    for text in ["D:(A", "D:(A;;FA;;;nobody)", "D:(A;;FA;;;OW)\0(A;;FA;;;SY)"] {
        let read = convert_string_security_descriptor_to_security_descriptor(text);
        assert!(read.is_err(), "{text:?}");
    }
}

/// `D:NO_ACCESS_CONTROL` produces a NULL DACL, which grants unrestricted access.
#[test]
fn refuses_a_descriptor_without_access_rules() {
    for text in ["", "O:SY", "D:NO_ACCESS_CONTROL"] {
        let error = get_security_descriptor_dacl(&descriptor(text)).err();
        assert_eq!(error.unwrap().kind(), io::ErrorKind::InvalidInput, "{text}");
    }
}

#[test]
fn fails_for_a_path_that_it_cannot_open() {
    let directory = TestDirectory::new();
    let descriptor = descriptor("D:(A;;FA;;;OW)");
    let dacl = get_security_descriptor_dacl(&descriptor).unwrap();
    for (name, kind) in [
        ("missing", io::ErrorKind::NotFound),
        ("with\0zero", io::ErrorKind::InvalidInput),
    ] {
        let error = set_security_info(&directory.path().join(name), &dacl).unwrap_err();
        assert_eq!(error.kind(), kind, "{name:?}");
    }
}

mod first_pipe_instance {
    use super::*;

    fn create(name: &str, rules: &str) -> io::Result<NamedPipeServer> {
        create_first_pipe_instance(ServerOptions::new(), name, &descriptor(rules))
    }

    fn name() -> String {
        format!(r"\\.\pipe\yonder-{}", crate::ipc::random_hex().unwrap())
    }

    #[tokio::test]
    async fn is_refused_for_a_pipe_that_exists() {
        let name = name();
        let _pipe = ServerOptions::new().create(&name).unwrap();
        assert!(create(&name, "D:(A;;GA;;;OW)").is_err());
    }

    #[tokio::test]
    async fn is_refused_without_access_rules() {
        for rules in ["O:SY", "D:NO_ACCESS_CONTROL"] {
            let error = create(&name(), rules).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{rules}");
        }
    }
}
