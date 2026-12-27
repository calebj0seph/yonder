use super::*;

#[test]
fn sets_the_handle_types_only_for_old_versions_of_windows_ssh() {
    for (version, is_old) in [
        ("OpenSSH_for_Windows_9.5p2, LibreSSL 3.8.2", true),
        (
            "OpenSSH_for_Windows_9.8p1 Win32-OpenSSH-GitHub, LibreSSL 3.9.2",
            true,
        ),
        (
            "OpenSSH_for_Windows_9.8p2 Win32-OpenSSH-GitHub, LibreSSL 4.0.0",
            false,
        ),
        (
            "OpenSSH_for_Windows_10.0p2 Win32-OpenSSH-GitHub, LibreSSL 4.2.0",
            false,
        ),
        ("OpenSSH_9.5p1, OpenSSL 3.1.4", false),
        ("", false),
    ] {
        assert_eq!(needs_handle_types(version), is_old, "{version}");
    }
}
