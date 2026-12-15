//! The proc macros behind `waymark_migrations_rust_code::migration!` and
//! `waymark_migrations_rust_code::migration_metadata!`.

#![warn(missing_docs, clippy::missing_docs_in_private_items)]

use quote::quote;
use waymark_migrations_rust_code_core::render_crate_capture;
use waymark_migrations_source_checksums_core::source_digest;
use waymark_migrations_source_checksums_proc_macro_helpers::{
    BuildFlags, mismatch_help, mismatch_revision, read_build_flags, read_update_at_run_time,
    release_guards, update_command, watched_variables,
};

mod crate_name;
mod crate_prefix;
mod source_checksums;

/// Declare the Rust-code migration a crate is: what
/// `waymark_migrations_rust_code::migration!` expands through, where the
/// macro is documented.
///
/// ```ignore
/// waymark_migrations_rust_code::macro_support::migration_at!(
///     $crate,
///     revision: "id-map-tables-1",
///     connection_type: sqlx::PgConnection,
///     transaction_support: Supported,
/// )
/// ```
///
/// The first argument is the path of the `waymark-migrations-rust-code`
/// crate where the macro is used: the expansion refers to that crate
/// through it and through nothing else. The rest are the macro's keys.
#[proc_macro]
pub fn migration(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(input as MigrationInput);

    expand_migration(input).into()
}

/// Implement the metadata of the Rust-code migration a crate is: what
/// `waymark_migrations_rust_code::migration_metadata!` expands through,
/// where the macro is documented.
///
/// ```ignore
/// waymark_migrations_rust_code::macro_support::migration_metadata_at!(
///     $crate,
///     migration_type: IdMapTablesMigration,
///     revision: "id-map-tables-1",
/// )
/// ```
///
/// The first argument is the path of the `waymark-migrations-rust-code`
/// crate where the macro is used: the expansion refers to that crate
/// through it and through nothing else. The rest are the macro's keys.
#[proc_macro]
pub fn migration_metadata(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(input as MetadataInput);

    match expand_metadata(input) {
        Ok(expanded) => expanded.into(),
        Err(error) => error.to_compile_error().into(),
    }
}

/// The arguments of [`migration!`].
struct MigrationInput {
    /// The path of the `waymark-migrations-rust-code` crate where the
    /// macro is used.
    rust_code_crate: syn::Path,

    /// The migration's revision.
    revision: syn::LitStr,

    /// The connection type the migration runs through.
    connection_type: syn::Type,

    /// Whether the migration can run inside a transaction: `Supported` or
    /// `Unsupported`, a variant of `MigrationTransactionSupport`.
    transaction_support: syn::Ident,

    /// The identifier of the struct the macro defines, when it is not
    /// `Migration`.
    migration_type: Option<syn::Ident>,
}

/// The variants a `transaction_support:` key can carry.
const TRANSACTION_SUPPORTS: [&str; 2] = ["Supported", "Unsupported"];

/// Parse the crate path and the comma after it, which every macro's
/// arguments begin with.
fn parse_crate_path(input: syn::parse::ParseStream<'_>) -> syn::Result<syn::Path> {
    let path: syn::Path = input.parse()?;
    let _: syn::Token![,] = input.parse()?;

    Ok(path)
}

/// Refuse a revision that is empty.
fn check_revision(revision: &syn::LitStr) -> syn::Result<()> {
    if revision.value().is_empty() {
        return Err(syn::Error::new_spanned(revision, "the revision is empty"));
    }

    Ok(())
}

impl syn::parse::Parse for MigrationInput {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        let rust_code_crate = parse_crate_path(input)?;

        let mut revision: Option<syn::LitStr> = None;
        let mut connection_type: Option<syn::Type> = None;
        let mut transaction_support: Option<syn::Ident> = None;
        let mut migration_type: Option<syn::Ident> = None;

        while !input.is_empty() {
            let key: syn::Ident = input.parse()?;
            let _: syn::Token![:] = input.parse()?;

            if key == "revision" && revision.is_none() {
                revision = Some(input.parse()?);
            } else if key == "connection_type" && connection_type.is_none() {
                connection_type = Some(input.parse()?);
            } else if key == "transaction_support" && transaction_support.is_none() {
                let value: syn::Ident = input.parse()?;

                if !TRANSACTION_SUPPORTS.iter().any(|variant| value == variant) {
                    return Err(syn::Error::new_spanned(
                        &value,
                        "expected `Supported` or `Unsupported`",
                    ));
                }

                transaction_support = Some(value);
            } else if key == "migration_type" && migration_type.is_none() {
                migration_type = Some(input.parse()?);
            } else {
                return Err(syn::Error::new_spanned(
                    &key,
                    "expected `revision`, `connection_type`, `transaction_support` or \
                     `migration_type`, each once",
                ));
            }

            if input.is_empty() {
                break;
            }
            let _: syn::Token![,] = input.parse()?;
        }

        let Some(revision) = revision else {
            return Err(input.error("`revision` is missing"));
        };
        let Some(connection_type) = connection_type else {
            return Err(input.error("`connection_type` is missing"));
        };
        let Some(transaction_support) = transaction_support else {
            return Err(input.error("`transaction_support` is missing"));
        };

        check_revision(&revision)?;

        Ok(Self {
            rust_code_crate,
            revision,
            connection_type,
            transaction_support,
            migration_type,
        })
    }
}

/// The arguments of [`migration_metadata!`].
struct MetadataInput {
    /// The path of the `waymark-migrations-rust-code` crate where the
    /// macro is used.
    rust_code_crate: syn::Path,

    /// The type the metadata is implemented on.
    migration_type: syn::Type,

    /// The migration's revision.
    revision: syn::LitStr,
}

impl syn::parse::Parse for MetadataInput {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        let rust_code_crate = parse_crate_path(input)?;

        let mut migration_type: Option<syn::Type> = None;
        let mut revision: Option<syn::LitStr> = None;

        while !input.is_empty() {
            let key: syn::Ident = input.parse()?;
            let _: syn::Token![:] = input.parse()?;

            if key == "migration_type" && migration_type.is_none() {
                migration_type = Some(input.parse()?);
            } else if key == "revision" && revision.is_none() {
                revision = Some(input.parse()?);
            } else {
                return Err(syn::Error::new_spanned(
                    &key,
                    "expected `migration_type` or `revision`, each once",
                ));
            }

            if input.is_empty() {
                break;
            }
            let _: syn::Token![,] = input.parse()?;
        }

        let Some(migration_type) = migration_type else {
            return Err(input.error("`migration_type` is missing"));
        };
        let Some(revision) = revision else {
            return Err(input.error("`revision` is missing"));
        };

        check_revision(&revision)?;

        Ok(Self {
            rust_code_crate,
            migration_type,
            revision,
        })
    }
}

/// Expand the arguments of [`migration!`].
fn expand_migration(input: MigrationInput) -> proc_macro2::TokenStream {
    let MigrationInput {
        rust_code_crate,
        revision,
        connection_type,
        transaction_support,
        migration_type,
    } = input;

    let migration_type = migration_type
        .unwrap_or_else(|| syn::Ident::new("Migration", proc_macro2::Span::call_site()));

    quote! {
        /// The migration this crate is: its operations are implemented on
        /// it.
        #[derive(Debug)]
        struct #migration_type;

        impl #rust_code_crate::macro_support::HasConnection for #migration_type {
            type Connection = #connection_type;
        }

        impl #rust_code_crate::macro_support::HasMigrationTransactionSupport
            for #migration_type
        {
            fn migration_transaction_support(
                &self,
            ) -> #rust_code_crate::macro_support::MigrationTransactionSupport {
                #rust_code_crate::macro_support::MigrationTransactionSupport::#transaction_support
            }
        }

        #rust_code_crate::macro_support::migration_metadata_at! {
            #rust_code_crate,
            migration_type: #migration_type,
            revision: #revision,
        }

        /// The migration this crate is.
        pub fn migration() -> #rust_code_crate::Migration<#connection_type> {
            #rust_code_crate::Migration::new(#migration_type)
        }
    }
}

/// A variable of the crate being compiled, which cargo sets.
fn crate_variable(variable: &str) -> syn::Result<String> {
    std::env::var(variable).map_err(|error| {
        syn::Error::new(
            proc_macro2::Span::call_site(),
            format!("reading {variable}, which cargo sets for the crate: {error}"),
        )
    })
}

/// What the compiler says when a migration's source does not match its
/// crate capture and nothing lets it build.
fn mismatch_message(
    crate_name: &str,
    version: u32,
    differences: &[source_checksums::Difference],
) -> String {
    let mut message =
        format!("the source of migration {version} does not match its crate capture\n");

    for difference in differences {
        message.push_str(&format!("    {difference}\n"));
    }

    message.push('\n');

    // The allow variable does not build a crate without a capture: see
    // `built_revision`.
    if no_capture(differences) {
        message.push_str(&format!(
            "to write the capture, after verifying the migration:\n    {}\n",
            update_command(crate_name)
        ));
    } else {
        message.push_str(&mismatch_help(crate_name));
    }

    message
}

/// Whether `differences` are those of a crate without a capture.
fn no_capture(differences: &[source_checksums::Difference]) -> bool {
    differences
        .iter()
        .any(|difference| matches!(difference, source_checksums::Difference::NoCapture))
}

/// Error returned by [`built_revision`]: the build flags do not let a
/// source that differs from its capture build. Its message is the
/// compiler's.
#[derive(Debug, thiserror::Error)]
#[error("{}", mismatch_message(.crate_name, *.version, .differences))]
struct MismatchRefusedError<'a> {
    /// The migration's crate.
    crate_name: &'a str,

    /// The migration's version.
    version: u32,

    /// How the source differs from the capture.
    differences: &'a [source_checksums::Difference],
}

/// The revision the migration is built with, out of `revision`, the one
/// the macro is given, and `differences`, how the source differs from its
/// crate capture.
///
/// A crate without a capture builds only while it is being written anew:
/// the allow variable alone would keep the mismatch revision after the
/// capture is written, as nothing the compiler watches changes then.
fn built_revision<'a>(
    crate_name: &'a str,
    version: u32,
    revision: String,
    differences: &'a [source_checksums::Difference],
    flags: &BuildFlags,
) -> Result<String, MismatchRefusedError<'a>> {
    if differences.is_empty() {
        return Ok(revision);
    }

    let builds = if no_capture(differences) {
        flags.update
    } else {
        flags.mismatch_builds()
    };

    if !builds {
        return Err(MismatchRefusedError {
            crate_name,
            version,
            differences,
        });
    }

    Ok(mismatch_revision(&revision))
}

/// The paths of `paths` as the compiler takes them.
fn utf8_paths(paths: Vec<std::path::PathBuf>) -> syn::Result<Vec<String>> {
    let mut utf8 = Vec::with_capacity(paths.len());

    for path in paths {
        let Ok(path) = path.into_os_string().into_string() else {
            return Err(syn::Error::new(
                proc_macro2::Span::call_site(),
                "the path of a file the crate is checked against is not valid UTF-8",
            ));
        };

        utf8.push(path);
    }

    Ok(utf8)
}

/// Expand the arguments of [`migration_metadata!`].
fn expand_metadata(input: MetadataInput) -> syn::Result<proc_macro2::TokenStream> {
    let MetadataInput {
        rust_code_crate,
        migration_type,
        revision,
    } = input;

    let crate_name = crate_variable("CARGO_PKG_NAME")?;
    let manifest_dir = crate_variable("CARGO_MANIFEST_DIR")?;
    let manifest_dir = std::path::Path::new(&manifest_dir);

    let crate_prefix::CratePrefix {
        prefix,
        workspace_manifest,
    } = crate_prefix::read(manifest_dir).map_err(|error| {
        syn::Error::new(
            proc_macro2::Span::call_site(),
            format!("crate {crate_name}: {error}"),
        )
    })?;

    let crate_name::Parsed {
        version,
        description,
    } = crate_name::parse(&crate_name, &prefix).map_err(|error| {
        syn::Error::new(
            proc_macro2::Span::call_site(),
            format!("crate {crate_name}: {error}"),
        )
    })?;

    let build_flags = read_build_flags()
        .map_err(|error| syn::Error::new(proc_macro2::Span::call_site(), error.to_string()))?;

    let source_checksums::Compared {
        differences,
        as_the_files_make_it,
        watched,
    } = source_checksums::compare(manifest_dir);

    let revision = built_revision(
        &crate_name,
        version,
        revision.value(),
        &differences,
        &build_flags,
    )
    .map_err(|error| syn::Error::new(proc_macro2::Span::call_site(), error.to_string()))?;

    let source_digest = source_digest(render_crate_capture(&as_the_files_make_it).as_bytes());

    let release_guards = release_guards(&build_flags);
    let watched_variables = watched_variables();

    // The command that writes the capture anew, for the test's message:
    // the crate is known here already.
    let update_command = update_command(&crate_name);

    let update = read_update_at_run_time(&quote! { #rust_code_crate::macro_support::envfury });
    let capture_test = capture_test(&rust_code_crate, &update, &update_command);

    // The files come through `include_bytes!` so the compiler knows the
    // crate depends on them, and compiles it again when one changes.
    let watched_files = utf8_paths(watched.into_iter().chain(workspace_manifest).collect())?;

    Ok(quote! {
        #release_guards

        const _: () = {
            #(const _: &[u8] = ::core::include_bytes!(#watched_files);)*
            #watched_variables
        };

        impl #rust_code_crate::macro_support::HasMigrationMetadata for #migration_type {
            fn migration_metadata(
                &self,
            ) -> #rust_code_crate::macro_support::MigrationMetadata<'_> {
                static REVISION: #rust_code_crate::macro_support::MigrationRevision =
                    #rust_code_crate::macro_support::MigrationRevision::from_static(#revision);

                #rust_code_crate::macro_support::MigrationMetadata {
                    version: #rust_code_crate::macro_support::MigrationVersion::from_raw(#version),
                    description: #description,
                    revision: &REVISION,
                    source_digest: #source_digest,
                }
            }
        }

        #capture_test
    })
}

/// The test `migration_metadata!` adds to a migration's crate, which
/// checks the crate's capture through `rust_code_crate`, with `update`
/// telling whether it writes the capture anew; `update_command` is the
/// command its message gives.
///
/// The message gives the command only for a capture that is out of date,
/// a missing capture or one that is not a crate capture included: writing
/// the capture anew mends that alone.
fn capture_test(
    rust_code_crate: &syn::Path,
    update: &proc_macro2::TokenStream,
    update_command: &str,
) -> proc_macro2::TokenStream {
    quote! {
        #[cfg(test)]
        mod migrations_engine_source_checksums {
            #[test]
            fn crate_capture_is_up_to_date() {
                let update: bool = #update;

                let checked = #rust_code_crate::source_checksums::check_or_update(
                    ::std::path::Path::new(::core::env!("CARGO_MANIFEST_DIR")),
                    ::core::env!("CARGO_PKG_NAME"),
                    update,
                );

                match checked {
                    ::core::result::Result::Ok(()) => {}
                    ::core::result::Result::Err(
                        error @ #rust_code_crate::source_checksums::CheckOrUpdateError::OutOfDate {
                            ..
                        },
                    ) => {
                        ::core::panic!(
                            "{error}\n\nafter verifying the migration, write the capture anew \
                             with:\n    {}",
                            #update_command,
                        );
                    }
                    ::core::result::Result::Err(error) => {
                        ::core::panic!("{error}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
