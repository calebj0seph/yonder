use proptest::prelude::*;

use super::*;

fn parse(path: &str) -> Result<WirePath, InvalidPath> {
    WirePath::try_from(path.to_owned())
}

mod parsing {
    use super::*;

    #[test]
    fn accepts_names_that_only_look_special() {
        for path in [
            "file",
            "src/main.rs",
            ".hidden/..data/...",
            "name with spaces/ü/\n",
            "C:/back\\slash",
        ] {
            assert_eq!(parse(path).unwrap().as_str(), path);
        }
    }

    #[test]
    fn rejects_an_empty_path() {
        assert_eq!(parse(""), Err(InvalidPath::Empty));
    }

    #[test]
    fn rejects_an_absolute_path() {
        for path in ["/", "/etc/passwd", "//server/share"] {
            assert_eq!(parse(path), Err(InvalidPath::Absolute), "{path:?}");
        }
    }

    #[test]
    fn rejects_a_nul_byte() {
        assert_eq!(parse("src/a\0b"), Err(InvalidPath::Nul));
    }

    #[test]
    fn rejects_an_empty_component() {
        for path in ["src//main.rs", "src/"] {
            assert_eq!(parse(path), Err(InvalidPath::EmptyComponent), "{path:?}");
        }
    }

    #[test]
    fn rejects_a_dot_component() {
        for path in ["..", "../a", "a/../b", "a/..", ".", "./a", "a/./b", "a/."] {
            assert_eq!(parse(path), Err(InvalidPath::DotComponent), "{path:?}");
        }
    }

    #[test]
    fn rejects_a_name_that_linux_cannot_store() {
        assert!(parse(&"n".repeat(255)).is_ok());
        assert_eq!(parse(&"n".repeat(256)), Err(InvalidPath::TooLong));
    }

    #[test]
    fn rejects_a_path_that_linux_cannot_open() {
        let path = "name/".repeat(819);
        assert_eq!(path.len(), 4095);
        assert!(parse(&format!("{}n", &path[1..])).is_ok());
        assert_eq!(parse(&format!("{path}n")), Err(InvalidPath::TooLong));
    }
}

mod decoding {
    use super::*;

    #[test]
    fn rejects_invalid_utf8() {
        let encoded = postcard::to_stdvec(b"a\xff".as_slice()).unwrap();
        assert!(postcard::from_bytes::<WirePath>(&encoded).is_err());
    }

    proptest! {
        #[test]
        fn returns_the_encoded_path(path in "[^/\0]{3,8}(/[^/\0]{3,8}){0,4}") {
            let path = parse(&path).unwrap();
            let encoded = postcard::to_stdvec(&path).unwrap();
            prop_assert_eq!(postcard::from_bytes::<WirePath>(&encoded).unwrap(), path);
        }

        #[test]
        fn accepts_only_paths_that_parse(path in "[a./\0]{0,8}") {
            let encoded = postcard::to_stdvec(&path).unwrap();
            prop_assert_eq!(postcard::from_bytes(&encoded).ok(), parse(&path).ok());
        }
    }
}

#[test]
fn names_that_differ_only_in_capitals_or_accents_are_equal_when_folded() {
    for [one, other] in [
        ["Src/x", "src/X"],
        ["\u{c9}", "e\u{301}"],
        ["\u{3c3}", "\u{3c2}"],
        ["\u{df}", "\u{1e9e}"],
        // APFS treats these as the same too.
        ["\u{df}", "ss"],
        ["\u{212a}", "k"],
        ["\u{3aa}\u{301}", "\u{3ca}\u{301}"],
        // The accents of the first one are in another order.
        ["\u{3b1}\u{345}\u{301}", "\u{1fb4}"],
    ] {
        assert_eq!(fold(one), fold(other));
    }
    assert_ne!(fold("e"), fold("\u{e9}"));
}
