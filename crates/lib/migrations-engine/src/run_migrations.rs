//! The running of migrations: each one validated, run and marked in the
//! migrations ledger.

use waymark_migrations_engine_migration::MigrationVersion;

use crate::migrations_comparison::ValidMigrations;

/// Error returned by [`run_migrations`].
#[derive(Debug, thiserror::Error)]
pub enum Error<MarkStartedError, MarkFinishedError, PreValidateError, RunError, PostValidateError> {
    /// The migrator failed to mark a migration as started.
    #[error("marking migration {} as started: {error}", .version.to_raw())]
    MarkStarted {
        /// The version of the migration.
        version: MigrationVersion,

        /// The migrator's error.
        #[source]
        error: MarkStartedError,
    },

    /// The migrator failed to mark a migration as finished.
    #[error("marking migration {} as finished: {error}", .version.to_raw())]
    MarkFinished {
        /// The version of the migration.
        version: MigrationVersion,

        /// The migrator's error.
        #[source]
        error: MarkFinishedError,
    },

    /// A migration's pre-validation failed.
    #[error("pre-validating migration {}: {error}", .version.to_raw())]
    PreValidate {
        /// The version of the migration.
        version: MigrationVersion,

        /// The migration's error.
        #[source]
        error: PreValidateError,
    },

    /// A migration failed to run.
    #[error("running migration {}: {error}", .version.to_raw())]
    Run {
        /// The version of the migration.
        version: MigrationVersion,

        /// The migration's error.
        #[source]
        error: RunError,
    },

    /// A migration's post-validation failed.
    #[error("post-validating migration {}: {error}", .version.to_raw())]
    PostValidate {
        /// The version of the migration.
        version: MigrationVersion,

        /// The migration's error.
        #[source]
        error: PostValidateError,
    },
}

/// Shorthand for the [`Error`] of running migrations of the type
/// `Migration` with the migrator `Migrator`.
pub type ErrorFor<Migrator, Migration> = Error<
    <Migrator as waymark_migrations_engine_migrator::MarkMigrationStarted>::Error,
    <Migrator as waymark_migrations_engine_migrator::MarkMigrationFinished>::Error,
    <Migration as waymark_migrations_engine_migration::PreValidateMigration>::Error,
    <Migration as waymark_migrations_engine_migration::RunMigration>::Error,
    <Migration as waymark_migrations_engine_migration::PostValidateMigration>::Error,
>;

/// Run `migrations` through `connection`, in their order: each one is
/// pre-validated, marked as started in the ledger in `CompileTimeConfig`,
/// run, post-validated and marked as finished.
///
/// The first error stops the run: the migrations after it are not
/// touched, and a migration that was marked as started stays marked so.
/// Whether a transaction is around the run is the caller's.
pub async fn run_migrations<'a, Migrator, CompileTimeConfig, Migrations, Migration>(
    connection: &mut <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
    migrations: ValidMigrations<Migrations>,
) -> Result<(), ErrorFor<Migrator, Migration>>
where
    CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    Migrator: waymark_migrations_engine_migrator::MarkMigrationStarted,
    Migrator: waymark_migrations_engine_migrator::MarkMigrationFinished,
    Migrations: nonempty_collections::IntoNonEmptyIterator<Item = &'a Migration>,
    Migration: waymark_migrations_engine_migration::Migration<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
    Migration: 'a,
{
    for migration in migrations.into_migrations() {
        let metadata = migration.migration_metadata();
        let version = metadata.version;

        migration
            .pre_validate_migration(connection)
            .await
            .map_err(|error| Error::PreValidate { version, error })?;

        Migrator::mark_migration_started::<CompileTimeConfig>(connection, metadata)
            .await
            .map_err(|error| Error::MarkStarted { version, error })?;

        migration
            .run_migration(connection)
            .await
            .map_err(|error| Error::Run { version, error })?;

        migration
            .post_validate_migration(connection)
            .await
            .map_err(|error| Error::PostValidate { version, error })?;

        Migrator::mark_migration_finished::<CompileTimeConfig>(connection, version)
            .await
            .map_err(|error| Error::MarkFinished { version, error })?;
    }

    Ok(())
}

#[cfg(test)]
mod tests;
