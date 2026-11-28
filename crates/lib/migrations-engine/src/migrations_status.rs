//! The status flow: how a database's migrations ledger stands against
//! migrations.

use nonempty_collections::NESlice;
use waymark_migrations_engine_migrator::MigrationsLedger;

use crate::migrations_comparison::{
    ConflictError, MigrationsComparison, ValidMigrations, compare_migrations,
};
use crate::migrations_engine_assertions::check_migrations_engine_assertions;

/// How a database stands against migrations its ledger does not conflict
/// with.
#[derive(Debug)]
pub enum MigrationsStatus<'a, Migration> {
    /// The migrations engine is not set up in the database: it has no
    /// ledger, and none of the migrations is applied.
    NotSetUp {
        /// The migrations, in their order: none of them is applied.
        pending: ValidMigrations<NESlice<'a, Migration>>,
    },

    /// The database has a ledger, which compares with the migrations so.
    SetUp(MigrationsComparison<'a, Migration>),
}

/// Error returned by [`migrations_status`].
#[derive(Debug, thiserror::Error)]
pub enum Error<AssertionError, ReadLedgerError> {
    /// The database does not meet an assertion, or one could not be
    /// checked.
    #[error("migrations engine assertions: {0}")]
    Assertions(#[source] crate::migrations_engine_assertions::Error<AssertionError>),

    /// The migrator failed to read the migrations ledger.
    #[error("reading the migrations ledger: {0}")]
    ReadLedger(#[source] ReadLedgerError),

    /// The migrations ledger conflicts with the migrations.
    #[error("migrations ledger: {0}")]
    Conflict(#[source] ConflictError),
}

/// Shorthand for the [`Error`] of a status with the migrator `Migrator`
/// and assertions of the type `Assertion`.
pub type ErrorFor<Migrator, Assertion> = Error<
    waymark_migrations_engine_assertion::CheckErrorFor<Assertion>,
    <Migrator as waymark_migrations_engine_migrator::ReadMigrationsLedger>::Error,
>;

/// Check `assertions` through `connection`, then read the migrations
/// ledger in `CompileTimeConfig` through it and compare it with
/// `migrations`. Nothing is written and no lock is taken, and the ledger
/// is not read when an assertion does not hold.
///
/// A migrations run that is going on meanwhile is not waited for: the
/// status is of what the database has committed when the ledger is read.
pub async fn migrations_status<'a, Migrator, CompileTimeConfig, Assertion, Migration>(
    connection: &mut <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
    assertions: &Assertion,
    migrations: ValidMigrations<NESlice<'a, Migration>>,
) -> Result<MigrationsStatus<'a, Migration>, ErrorFor<Migrator, Assertion>>
where
    CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    Migrator: waymark_migrations_engine_migrator::ReadMigrationsLedger,
    Assertion: waymark_migrations_engine_assertion::Assertion<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
{
    check_migrations_engine_assertions(connection, assertions)
        .await
        .map_err(Error::Assertions)?;

    let ledger = Migrator::read_migrations_ledger::<CompileTimeConfig>(connection)
        .await
        .map_err(Error::ReadLedger)?;

    let entries = match ledger {
        MigrationsLedger::NotSetUp => {
            return Ok(MigrationsStatus::NotSetUp {
                pending: migrations,
            });
        }
        MigrationsLedger::SetUp(entries) => entries,
    };

    let comparison = compare_migrations(&entries, migrations).map_err(Error::Conflict)?;

    Ok(MigrationsStatus::SetUp(comparison))
}

#[cfg(test)]
mod tests;
