//! Migrations for the Postgres observability store.

#![warn(missing_docs)]

use waymark_migrations_engine::migrations_comparison::MigrationsOrderError;
use waymark_migrations_engine_migrator_sqlx_postgres::SqlxPostgres;

/// The table the migrations engine keeps the ledger of the observability
/// store in: in the store's own schema, like its other tables.
#[derive(Debug)]
enum Ledger {}

impl waymark_migrations_engine_migrator::LedgerTable for Ledger {
    const NAME: &'static waymark_migrations_engine_migrator::PlainIdentifier =
        waymark_migrations_engine_migrator::plain_identifier!("_waymark_observability_migrations");
}

/// The assertions of the observability store.
type Assertions =
    (waymark_migrations_engine_migrator_sqlx_postgres::SqlxMigrationsLedgerAbsentAssertion,);

/// The assertions the observability store has to meet before the migrations
/// engine does anything with it.
fn assertions() -> Assertions {
    (waymark_migrations_engine_migrator_sqlx_postgres::SqlxMigrationsLedgerAbsentAssertion,)
}

/// A migration of the observability store.
type Migration = waymark_migrations_source::MigrationSource<sqlx::PgConnection>;

/// The migrations of the observability store, in the order of their
/// versions.
fn migrations() -> nonempty_collections::NEVec<Migration> {
    waymark_migrations_source::migrations![
        "migrations/0001_essential_metrics_node_samples.sql",
        "migrations/0002_observability_events.sql",
        "migrations/0003_observability_events_vm_timeline.sql",
        "migrations/0004_observability_vm_instances.sql",
        "migrations/0005_essential_metrics_observability_events_dropped.sql",
        "migrations/0006_observability_vm_executables.sql",
    ]
}

/// The error of the migrations engine's run flow on the observability
/// store.
pub type RunFlowError =
    waymark_migrations_engine::run_flow::ErrorFor<SqlxPostgres, Assertions, Migration>;

/// The error of the migrations engine's check flow on the observability
/// store.
pub type CheckFlowError =
    waymark_migrations_engine::check_migrations::ErrorFor<SqlxPostgres, Assertions>;

/// The error of the migrations engine's status flow on the observability
/// store.
pub type StatusFlowError =
    waymark_migrations_engine::migrations_status::ErrorFor<SqlxPostgres, Assertions>;

/// Error returned by a run of the observability store's migrations.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The migrations are not in the order of their versions.
    #[error("migrations order: {0}")]
    MigrationsOrder(#[source] MigrationsOrderError),

    /// The run flow of the migrations engine failed.
    #[error("migrations engine run flow: {0}")]
    RunFlow(#[source] RunFlowError),
}

/// Error returned by a check of the observability store's migrations.
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    /// The migrations are not in the order of their versions.
    #[error("migrations order: {0}")]
    MigrationsOrder(#[source] MigrationsOrderError),

    /// The store is not migrated exactly to the migrations, or that could
    /// not be told.
    #[error("migrations engine check flow: {0}")]
    CheckFlow(#[source] CheckFlowError),
}

/// Error returned by a status of the observability store's migrations.
#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    /// The migrations are not in the order of their versions.
    #[error("migrations order: {0}")]
    MigrationsOrder(#[source] MigrationsOrderError),

    /// The status flow of the migrations engine failed.
    #[error("migrations engine status flow: {0}")]
    StatusFlow(#[source] StatusFlowError),
}

/// The migrations of the observability store.
#[derive(Debug)]
pub struct ObservabilityStorePostgresMigrations;

impl waymark_migrations_interface::HasConnection for ObservabilityStorePostgresMigrations {
    type Connection = sqlx::PgConnection;
}

impl waymark_migrations_interface::RunMigrations for ObservabilityStorePostgresMigrations {
    type Params = waymark_migrations_engine::run_flow::Params;

    type Error = RunError;

    /// Migrate the observability store to its migrations through
    /// `connection`, with the migrations engine's run flow: under its run
    /// lock, and with the transactions and the run lock timeout `params`
    /// have.
    ///
    /// The store's tables go where the connection's `search_path` leads.
    async fn run(
        &self,
        connection: &mut sqlx::PgConnection,
        params: waymark_migrations_engine::run_flow::Params,
    ) -> Result<waymark_migrations_interface::Outcome, RunError> {
        let migrations = migrations();

        let valid_migrations =
            waymark_migrations_engine::validate_migrations(migrations.as_nonempty_slice())
                .map_err(RunError::MigrationsOrder)?;

        let outcome = waymark_migrations_engine::run_flow::<SqlxPostgres, Ledger, _, _>(
            connection,
            &assertions(),
            valid_migrations,
            params,
        )
        .await
        .map_err(RunError::RunFlow)?;

        Ok(outcome.into())
    }
}

impl waymark_migrations_interface::CheckMigrations for ObservabilityStorePostgresMigrations {
    type Params = ();

    type Error = CheckError;

    /// Check, through `connection`, that the observability store is
    /// migrated exactly to its migrations, with the migrations engine's
    /// check flow: nothing is written, and a migrations run going on
    /// meanwhile is not waited for.
    async fn check(&self, connection: &mut sqlx::PgConnection, (): ()) -> Result<(), CheckError> {
        let migrations = migrations();

        let valid_migrations =
            waymark_migrations_engine::validate_migrations(migrations.as_nonempty_slice())
                .map_err(CheckError::MigrationsOrder)?;

        waymark_migrations_engine::check_migrations::<SqlxPostgres, Ledger, _, _>(
            connection,
            &assertions(),
            valid_migrations,
        )
        .await
        .map_err(CheckError::CheckFlow)
    }
}

impl waymark_migrations_interface::ReadMigrationsStatus for ObservabilityStorePostgresMigrations {
    type PendingMigration = waymark_migrations_engine::interface::PendingMigration;

    type Params = ();

    type Error = StatusError;

    /// Tell, through `connection`, how the observability store stands
    /// against its migrations, with the migrations engine's status flow:
    /// nothing is written, and a migrations run going on meanwhile is not
    /// waited for.
    async fn status(
        &self,
        connection: &mut sqlx::PgConnection,
        (): (),
    ) -> Result<
        waymark_migrations_interface::MigrationsStatus<
            waymark_migrations_engine::interface::PendingMigration,
        >,
        StatusError,
    > {
        let migrations = migrations();

        let valid_migrations =
            waymark_migrations_engine::validate_migrations(migrations.as_nonempty_slice())
                .map_err(StatusError::MigrationsOrder)?;

        let status = waymark_migrations_engine::migrations_status::<SqlxPostgres, Ledger, _, _>(
            connection,
            &assertions(),
            valid_migrations,
        )
        .await
        .map_err(StatusError::StatusFlow)?;

        Ok(status.into())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod transition_tests;
