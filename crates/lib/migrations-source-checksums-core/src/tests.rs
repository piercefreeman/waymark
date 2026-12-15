//! Tests of the digest's spelling and of crate-relative paths.

use super::{CrateRelativePath, source_digest};

#[test]
fn source_digest_is_the_sha_256_in_hex_after_its_label() {
    assert_eq!(
        source_digest(b"abc"),
        "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn relative_paths_with_slashes_between_their_parts_are_crate_relative() {
    for path in [
        "migrations/0001_init.sql",
        "src/lib.rs",
        "Cargo.toml",
        "a/b.c/d",
    ] {
        let crate_relative = CrateRelativePath::new(path).expect("a crate-relative path");

        assert_eq!(crate_relative.as_str(), path);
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
        let Err(error) = CrateRelativePath::new(path) else {
            panic!("{path:?} is refused");
        };

        assert_eq!(error.path, path);
    }
}

#[test]
fn crate_relative_paths_are_text_to_serde() {
    let path = CrateRelativePath::new("src/lib.rs").expect("a crate-relative path");

    assert_eq!(
        serde_json::to_string(&path).expect("serialize"),
        r#""src/lib.rs""#
    );
    let read: CrateRelativePath = serde_json::from_str(r#""src/lib.rs""#).expect("deserialize");
    assert_eq!(read, path);
}

#[test]
fn text_that_is_not_a_crate_relative_path_does_not_deserialize() {
    let read = serde_json::from_str::<CrateRelativePath>(r#""../outside.sql""#);

    let Err(error) = read else {
        panic!("the path leaves the manifest's directory");
    };
    assert!(
        error
            .to_string()
            .starts_with(r#""../outside.sql" is not a crate-relative path"#),
        "{error}"
    );
}
