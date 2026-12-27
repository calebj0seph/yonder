use super::*;

fn parse(program: &str) -> Result<SshProgram, InvalidSshProgram> {
    SshProgram::try_from(program.to_owned())
}

#[test]
fn accepts_a_program_name() {
    for program in ["ssh", "ssh.exe"] {
        assert_eq!(parse(program).unwrap().as_path(), Path::new(program));
    }
}

#[test]
fn accepts_an_absolute_path() {
    let program = if cfg!(windows) {
        r"C:\Program Files\Git\usr\bin\ssh.exe"
    } else {
        "/usr/bin/ssh"
    };
    assert_eq!(parse(program).unwrap().as_path(), Path::new(program));
}

#[test]
fn rejects_a_relative_path() {
    for program in ["", ".", "..", "./ssh", "../ssh", "tools/ssh", "ssh/"] {
        assert_eq!(parse(program), Err(InvalidSshProgram), "{program:?}");
    }
}

/// Windows resolves each of these against a current directory or a current drive.
#[cfg(windows)]
#[test]
fn rejects_a_path_that_windows_completes() {
    for program in [r".\ssh", r"\ssh", "C:ssh", r"tools\ssh"] {
        assert_eq!(parse(program), Err(InvalidSshProgram), "{program:?}");
    }
}
