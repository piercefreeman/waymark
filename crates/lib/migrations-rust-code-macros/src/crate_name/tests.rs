//! Tests of reading the identifier of a Rust-code migration's crate.

use super::{ParseError, parse};

/// The crate prefix of the tests.
const PREFIX: &str = "waymark-backend-postgres-migration-";

#[test]
fn version_and_description_are_read_after_the_prefix() {
    let parsed = parse(
        "waymark-backend-postgres-migration-0027-id-map-tables",
        PREFIX,
    )
    .expect("the crate identifier parses");

    assert_eq!(parsed.version, 27);
    assert_eq!(parsed.description, "id map tables");
}

#[test]
fn description_may_hold_any_word_the_prefix_does() {
    let parsed = parse(
        "waymark-backend-postgres-migration-0031-drop-legacy-migration-table",
        PREFIX,
    )
    .expect("the crate identifier parses");

    assert_eq!(parsed.version, 31);
    assert_eq!(parsed.description, "drop legacy migration table");
}

#[test]
fn crate_identifier_without_the_prefix_is_refused() {
    let Err(error @ ParseError::NoPrefix { .. }) =
        parse("waymark-observability-migration-0001-init", PREFIX)
    else {
        panic!("the identifier does not begin with the prefix");
    };

    assert_eq!(
        error.to_string(),
        "the crate identifier does not begin with the crate prefix \
         \"waymark-backend-postgres-migration-\""
    );
}

#[test]
fn crate_identifier_without_a_description_is_refused() {
    assert!(matches!(
        parse("waymark-backend-postgres-migration-0027", PREFIX),
        Err(ParseError::NoSeparator)
    ));
    assert!(matches!(
        parse("waymark-backend-postgres-migration-0027-", PREFIX),
        Err(ParseError::EmptyDescription)
    ));
}

#[test]
fn description_with_an_empty_word_is_refused() {
    for crate_name in [
        "waymark-backend-postgres-migration-0027--",
        "waymark-backend-postgres-migration-0027-id--map",
        "waymark-backend-postgres-migration-0027--id",
        "waymark-backend-postgres-migration-0027-id-",
    ] {
        assert!(
            matches!(parse(crate_name, PREFIX), Err(ParseError::EmptyWord { .. })),
            "{crate_name}"
        );
    }

    let Err(error) = parse("waymark-backend-postgres-migration-0027-id--map", PREFIX) else {
        panic!("the description has an empty word");
    };
    assert_eq!(
        error.to_string(),
        "the description has an empty word: `id--map`; separate its words with one `-`"
    );
}

#[test]
fn version_that_is_not_digits_is_refused() {
    let Err(ParseError::VersionNotDigits { version }) = parse(
        "waymark-backend-postgres-migration-v27-id-map-tables",
        PREFIX,
    ) else {
        panic!("the version is refused");
    };
    assert_eq!(version, "v27");

    assert!(matches!(
        parse("waymark-backend-postgres-migration--id-map-tables", PREFIX),
        Err(ParseError::VersionNotDigits { .. })
    ));
}

#[test]
fn version_out_of_range_is_refused() {
    assert!(matches!(
        parse(
            "waymark-backend-postgres-migration-99999999999-id-map-tables",
            PREFIX
        ),
        Err(ParseError::VersionOutOfRange { .. })
    ));
}
