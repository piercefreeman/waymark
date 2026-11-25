//! Tests of the macros' arguments, of what a migration whose source
//! differs from its capture is built with, and of what the compiler says
//! when it is not built.

use quote::quote;
use waymark_migrations_source_checksums_proc_macro_helpers::BuildFlags;

use super::{
    MetadataInput, MigrationInput, built_revision, capture_test, mismatch_message,
    source_checksums::Difference,
};

/// The crate the tests' migration is.
const CRATE: &str = "waymark-backend-postgres-migration-0027-id-map-tables";

/// The message `syn` gives for the arguments `tokens` of `migration!`.
fn migration_error(tokens: proc_macro2::TokenStream) -> String {
    let Err(error) = syn::parse2::<MigrationInput>(tokens) else {
        panic!("the arguments are refused");
    };

    error.to_string()
}

/// The message `syn` gives for the arguments `tokens` of
/// `migration_metadata!`.
fn metadata_error(tokens: proc_macro2::TokenStream) -> String {
    let Err(error) = syn::parse2::<MetadataInput>(tokens) else {
        panic!("the arguments are refused");
    };

    error.to_string()
}

#[test]
fn capture_test_gives_the_update_command_for_an_out_of_date_capture_alone() {
    let rust_code_crate: syn::Path = syn::parse_quote!(::waymark_migrations_rust_code);
    let update = quote! { false };

    let test = capture_test(&rust_code_crate, &update, "UPDATE-COMMAND").to_string();

    // One arm matches `OutOfDate` and gives the command; every other error
    // is told as it is.
    let out_of_date = test
        .find("CheckOrUpdateError :: OutOfDate")
        .expect("an arm for a capture that is out of date");
    let command = test.find("\"UPDATE-COMMAND\"").expect("the command");
    let other_errors = test
        .find("panic ! (\"{error}\")")
        .expect("an arm for every other error");
    assert!(out_of_date < command && command < other_errors, "{test}");
    assert_eq!(test.matches("UPDATE-COMMAND").count(), 1, "{test}");
}

#[test]
fn migration_arguments_are_read_after_the_crate_path() {
    let input = syn::parse2::<MigrationInput>(quote! {
        ::waymark_migrations_rust_code,
        revision: "id-map-tables-1",
        connection_type: sqlx::PgConnection,
        transaction_support: Unsupported,
        migration_type: IdMapTables,
    })
    .expect("the arguments parse");

    assert_eq!(
        input
            .rust_code_crate
            .segments
            .last()
            .map(|segment| segment.ident.to_string()),
        Some("waymark_migrations_rust_code".to_owned())
    );
    assert_eq!(input.revision.value(), "id-map-tables-1");
    assert_eq!(input.transaction_support, "Unsupported");
    assert!(
        input
            .migration_type
            .is_some_and(|ident| ident == "IdMapTables")
    );
}

#[test]
fn migration_arguments_without_a_required_key_are_refused() {
    assert_eq!(
        migration_error(quote! {
            krate,
            connection_type: sqlx::PgConnection,
            transaction_support: Supported,
        }),
        "unexpected end of input, `revision` is missing"
    );
    assert_eq!(
        migration_error(quote! {
            krate,
            revision: "r",
            transaction_support: Supported,
        }),
        "unexpected end of input, `connection_type` is missing"
    );
    assert_eq!(
        migration_error(quote! {
            krate,
            revision: "r",
            connection_type: sqlx::PgConnection,
        }),
        "unexpected end of input, `transaction_support` is missing"
    );
}

#[test]
fn migration_arguments_with_a_key_twice_or_an_unknown_key_are_refused() {
    let message = "expected `revision`, `connection_type`, `transaction_support` or \
                   `migration_type`, each once";

    assert_eq!(
        migration_error(quote! {
            krate,
            revision: "r",
            revision: "s",
        }),
        message
    );
    assert_eq!(
        migration_error(quote! {
            krate,
            version: 27,
        }),
        message
    );
}

#[test]
fn transaction_support_other_than_the_two_variants_is_refused() {
    for transaction_support in [
        quote! { Maybe },
        quote! { MigrationTransactionSupport::Supported },
    ] {
        let tokens = quote! {
            krate,
            revision: "r",
            connection_type: sqlx::PgConnection,
            transaction_support: #transaction_support,
        };

        assert!(syn::parse2::<MigrationInput>(tokens).is_err());
    }

    assert_eq!(
        migration_error(quote! {
            krate,
            revision: "r",
            connection_type: sqlx::PgConnection,
            transaction_support: Maybe,
        }),
        "expected `Supported` or `Unsupported`"
    );
}

#[test]
fn empty_revision_is_refused_by_both_macros() {
    assert_eq!(
        migration_error(quote! {
            krate,
            revision: "",
            connection_type: sqlx::PgConnection,
            transaction_support: Supported,
        }),
        "the revision is empty"
    );
    assert_eq!(
        metadata_error(quote! {
            krate,
            migration_type: Migration,
            revision: "",
        }),
        "the revision is empty"
    );
}

#[test]
fn metadata_arguments_are_read_after_the_crate_path() {
    let input = syn::parse2::<MetadataInput>(quote! {
        krate,
        revision: "id-map-tables-1",
        migration_type: IdMapTables,
    })
    .expect("the arguments parse");

    assert_eq!(input.revision.value(), "id-map-tables-1");
}

#[test]
fn metadata_arguments_without_a_key_with_a_key_twice_or_an_unknown_key_are_refused() {
    assert_eq!(
        metadata_error(quote! {
            krate,
            revision: "r",
        }),
        "unexpected end of input, `migration_type` is missing"
    );
    assert_eq!(
        metadata_error(quote! {
            krate,
            migration_type: Migration,
        }),
        "unexpected end of input, `revision` is missing"
    );
    assert_eq!(
        metadata_error(quote! {
            krate,
            revision: "r",
            revision: "s",
        }),
        "expected `migration_type` or `revision`, each once"
    );
}

#[test]
fn arguments_without_the_crate_path_first_are_refused() {
    assert!(
        syn::parse2::<MetadataInput>(quote! {
            migration_type: Migration,
            revision: "r",
        })
        .is_err()
    );
}

/// The build flags with `allow_mismatch` and `update` as given.
fn flags(allow_mismatch: bool, update: bool) -> BuildFlags {
    BuildFlags {
        allow_mismatch,
        update,
    }
}

/// A source that differs from its capture in one file.
fn changed() -> Vec<Difference> {
    vec![Difference::Changed {
        path: "src/lib.rs".to_owned(),
        expected: "sha256:aa".to_owned(),
        actual: "sha256:bb".to_owned(),
    }]
}

#[test]
fn source_that_matches_builds_with_its_revision() {
    let built = built_revision(CRATE, 27, "r".to_owned(), &[], &flags(false, false))
        .expect("the source builds");

    assert_eq!(built, "r");
}

#[test]
fn source_that_differs_without_a_flag_is_refused_with_the_message() {
    for differences in [changed(), vec![Difference::NoCapture]] {
        let Err(error) = built_revision(
            CRATE,
            27,
            "r".to_owned(),
            &differences,
            &flags(false, false),
        ) else {
            panic!("the source is refused");
        };

        assert_eq!(error.to_string(), mismatch_message(CRATE, 27, &differences));
    }
}

#[test]
fn source_that_differs_builds_with_the_mismatch_revision_under_either_flag() {
    for (allow_mismatch, update) in [(true, false), (false, true)] {
        let built = built_revision(
            CRATE,
            27,
            "r".to_owned(),
            &changed(),
            &flags(allow_mismatch, update),
        )
        .expect("the source builds");

        assert_eq!(built, "r (source checksums mismatch)");
    }
}

#[test]
fn crate_without_a_capture_builds_under_the_update_flag_only() {
    let differences = [Difference::NoCapture];

    assert!(built_revision(CRATE, 27, "r".to_owned(), &differences, &flags(true, false)).is_err());

    let built = built_revision(CRATE, 27, "r".to_owned(), &differences, &flags(false, true))
        .expect("the source builds");
    assert_eq!(built, "r (source checksums mismatch)");
}

#[test]
fn mismatch_message_has_the_version_each_difference_and_the_help() {
    assert_eq!(
        mismatch_message(CRATE, 27, &changed()),
        "the source of migration 27 does not match its crate capture\n    src/lib.rs: expected \
         sha256:aa, got sha256:bb\n\nto build it anyway while developing:\n    \
         WAYMARK_MIGRATIONS_ALLOW_SOURCE_CHECKSUMS_MISMATCH=true\n\nto approve the source as it \
         is, after verifying the migration:\n    WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS=true \
         cargo test -p waymark-backend-postgres-migration-0027-id-map-tables\n"
    );
}

#[test]
fn mismatch_message_of_a_crate_without_a_capture_helps_with_the_update_only() {
    assert_eq!(
        mismatch_message(CRATE, 27, &[Difference::NoCapture]),
        "the source of migration 27 does not match its crate capture\n    the crate has no \
         migrations-engine-crate-capture.json\n\nto write the capture, after verifying the \
         migration:\n    WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS=true cargo test -p \
         waymark-backend-postgres-migration-0027-id-map-tables\n"
    );
}
