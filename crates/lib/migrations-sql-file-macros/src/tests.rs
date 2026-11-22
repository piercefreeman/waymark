//! Tests of what the macro builds a file that differs from the checksums
//! with, and of what the compiler says when it does not build.

use waymark_migrations_source_checksums_proc_macro_helpers::BuildFlags;

use super::{built_revision, checksums_test, mismatch_message, source_checksums::Difference};

/// The crate the tests' file is in.
const CRATE: &str = "waymark-backend-postgres-migrations";

/// The path the tests' file has in the checksums.
const PATH: &str = "migrations/0001_init.sql";

/// The build flags with `allow_mismatch` and `update` as given.
fn flags(allow_mismatch: bool, update: bool) -> BuildFlags {
    BuildFlags {
        allow_mismatch,
        update,
    }
}

/// A difference of each kind there is that is not a crate without
/// checksums.
fn mismatches() -> [Difference; 3] {
    [
        Difference::UnreadableChecksums {
            error: "not json".to_owned(),
        },
        Difference::NotListed {
            path: PATH.to_owned(),
        },
        Difference::Changed {
            expected: "sha256:aa".to_owned(),
            actual: "sha256:bb".to_owned(),
        },
    ]
}

/// Assert that a file with `difference` builds under `flags` with
/// `revision`.
fn assert_builds(difference: Option<&Difference>, flags: &BuildFlags, revision: &str) {
    let built =
        built_revision(CRATE, PATH, "1".to_owned(), difference, flags).expect("the file builds");

    assert_eq!(built, revision);
}

/// Assert that a file with `difference` is refused under `flags`, with the
/// message of the mismatch.
fn assert_refused(difference: &Difference, flags: &BuildFlags) {
    let Err(error) = built_revision(CRATE, PATH, "1".to_owned(), Some(difference), flags) else {
        panic!("the file is refused");
    };

    assert_eq!(error.to_string(), mismatch_message(CRATE, PATH, difference));
}

#[test]
fn checksums_test_gives_the_update_command_for_out_of_date_checksums_alone() {
    let sql_file_crate: syn::Path = syn::parse_quote!(::waymark_migrations_sql_file);
    let migrations_dir: syn::LitStr = syn::parse_quote!("migrations");
    let update = quote::quote! { false };

    let test =
        checksums_test(&sql_file_crate, &migrations_dir, &update, "UPDATE-COMMAND").to_string();

    // One arm matches `OutOfDate` and gives the command; every other error
    // is told as it is.
    let out_of_date = test
        .find("CheckOrUpdateError :: OutOfDate")
        .expect("an arm for checksums that are out of date");
    let command = test.find("\"UPDATE-COMMAND\"").expect("the command");
    let other_errors = test
        .find("panic ! (\"{error}\")")
        .expect("an arm for every other error");
    assert!(out_of_date < command && command < other_errors, "{test}");
    assert_eq!(test.matches("UPDATE-COMMAND").count(), 1, "{test}");
}

#[test]
fn file_that_matches_builds_with_its_revision_under_any_flags() {
    for (allow_mismatch, update) in [(false, false), (true, false), (false, true)] {
        assert_builds(None, &flags(allow_mismatch, update), "1");
    }
}

#[test]
fn file_that_differs_without_a_flag_is_refused_with_the_message() {
    for difference in mismatches().iter().chain([&Difference::NoChecksums]) {
        assert_refused(difference, &flags(false, false));
    }
}

#[test]
fn file_that_differs_builds_with_the_mismatch_revision_under_either_flag() {
    for difference in mismatches() {
        for (allow_mismatch, update) in [(true, false), (false, true)] {
            assert_builds(
                Some(&difference),
                &flags(allow_mismatch, update),
                "1 (source checksums mismatch)",
            );
        }
    }
}

#[test]
fn crate_without_checksums_builds_under_the_update_flag_only() {
    let difference = Difference::NoChecksums;

    assert_refused(&difference, &flags(true, false));
    assert_builds(
        Some(&difference),
        &flags(false, true),
        "1 (source checksums mismatch)",
    );
}

#[test]
fn mismatch_message_has_the_file_the_difference_and_the_help() {
    let difference = Difference::Changed {
        expected: "sha256:aa".to_owned(),
        actual: "sha256:bb".to_owned(),
    };

    assert_eq!(
        mismatch_message(CRATE, PATH, &difference),
        "SQL file migrations/0001_init.sql does not match the SQL files checksums of its crate\n    \
         expected sha256:aa, got sha256:bb\n\nto build it anyway while developing:\n    \
         WAYMARK_MIGRATIONS_ALLOW_SOURCE_CHECKSUMS_MISMATCH=true\n\nto approve the source as it \
         is, after verifying the migration:\n    \
         WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS=true cargo test -p \
         waymark-backend-postgres-migrations\n"
    );
}

#[test]
fn mismatch_message_of_a_crate_without_checksums_says_the_checksums_test_writes_them() {
    assert_eq!(
        mismatch_message(CRATE, PATH, &Difference::NoChecksums),
        "SQL file migrations/0001_init.sql does not match the SQL files checksums of its crate\n    \
         the crate has no migrations-engine-sql-files-checksums.json\n\nthe SQL-file migrations' \
         checksums are written by the crate's checksums test: add that test to the crate first \
         (generated for you by the tests macro), then, after verifying the migrations, run:\n    \
         WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS=true cargo test -p \
         waymark-backend-postgres-migrations\n"
    );
}
