//! Tests of the digest's spelling and of the form of a kept path.

use super::{check_relative_path, source_digest};

#[test]
fn source_digest_is_the_sha_256_in_hex_after_its_label() {
    assert_eq!(
        source_digest(b"abc"),
        "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn relative_paths_with_slashes_between_their_parts_are_in_form() {
    for path in [
        "migrations/0001_init.sql",
        "src/lib.rs",
        "Cargo.toml",
        "a/b.c/d",
    ] {
        assert!(check_relative_path(path).is_ok(), "{path:?} is in form");
    }
}

#[test]
fn every_other_spelling_is_refused() {
    for path in [
        "",
        "/etc/passwd",
        "migrations/",
        "migrations//0001_init.sql",
        "./migrations/0001_init.sql",
        "migrations/./0001_init.sql",
        "../outside.sql",
        "migrations/../0001_init.sql",
        "migrations\\0001_init.sql",
        "C:/migrations/0001_init.sql",
        "C:migrations",
    ] {
        let Err(error) = check_relative_path(path) else {
            panic!("{path:?} is refused");
        };

        assert_eq!(error.path, path);
    }
}
