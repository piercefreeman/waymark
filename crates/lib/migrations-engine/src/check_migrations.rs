//! The check flow: whether a database is migrated exactly to migrations.

use waymark_migrations_engine_migration::MigrationVersion;

use crate::migrations_comparison::{MigrationsComparison, ValidMigrations};
use crate::migrations_status::{MigrationsStatus, migrations_status};

/// Error returned by [`check_migrations`].
#[derive(Debug, thiserror::Error)]
pub enum Error<AssertionError, ReadLedgerError> {
    /// The status of the migrations could not be told: the database does
    /// not meet an assertion, or the migrations ledger conflicts with the
    /// migrations.
    #[error("migrations status: {0}")]
    Status(#[source] crate::migrations_status::Error<AssertionError, ReadLedgerError>),

    /// The migrations engine is not set up in the database: it was never
    /// migrated.
    #[error("the database has not been migrated")]
    NotMigrated,

    /// One of the migrations is not applied: the database is older than
    /// the migrations.
    #[error("migration {} is not applied yet", .version.to_raw())]
    Pending {
        /// The version of the first migration that is not applied.
        version: MigrationVersion,
    },
}

/// Shorthand for the [`Error`] of a check with the migrator `Migrator` and
/// assertions of the type `Assertion`.
pub type ErrorFor<Migrator, Assertion> = Error<
    waymark_migrations_engine_assertion::CheckErrorFor<Assertion>,
    <Migrator as waymark_migrations_engine_migrator::ReadMigrationsLedger>::Error,
>;

/// Check, through `connection`, that the database meets `assertions`, that
/// every one of `migrations` is applied and that the migrations ledger in
/// `CompileTimeConfig` has nothing else. Nothing is written and no lock is
/// taken.
///
/// A migrations run that is going on meanwhile is not waited for: the
/// check is of what the database has committed when the ledger is read.
pub async fn check_migrations<'a, Migrator, CompileTimeConfig, Assertion, Migrations, Migration>(
    connection: &mut <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
    assertions: &Assertion,
    migrations: ValidMigrations<Migrations>,
) -> Result<(), ErrorFor<Migrator, Assertion>>
where
    CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    Migrator: waymark_migrations_engine_migrator::ReadMigrationsLedger,
    Assertion: waymark_migrations_engine_assertion::Assertion<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
    Migrations: nonempty_collections::IntoNonEmptyIterator<Item = &'a Migration>,
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
    Migration: 'a,
{
    let status = migrations_status::<Migrator, CompileTimeConfig, _, _, _>(
        connection, assertions, migrations,
    )
    .await
    .map_err(Error::Status)?;

    let comparison = match status {
        MigrationsStatus::NotSetUp => return Err(Error::NotMigrated),
        MigrationsStatus::SetUp(comparison) => comparison,
    };

    match comparison {
        MigrationsComparison::UpToDate { .. } => Ok(()),
        MigrationsComparison::Pending { pending, .. } => Err(Error::Pending {
            version: pending.migrations().first().migration_metadata().version,
        }),
    }
}

#[cfg(test)]
mod tests;
