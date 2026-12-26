//! Migrations for the postgres backend.

use waymark_migrations_engine::migrations_comparison::MigrationsOrderError;
use waymark_migrations_engine_migrator_sqlx_postgres::SqlxPostgres;

/// The table the migrations engine keeps the ledger of the main database
/// in.
#[derive(Debug)]
enum Ledger {}

impl waymark_migrations_engine_migrator::LedgerTable for Ledger {
    const NAME: &'static waymark_migrations_engine_migrator::PlainIdentifier =
        waymark_migrations_engine_migrator::plain_identifier!("_waymark_main_migrations");
}

/// The assertions of the main database.
type Assertions =
    (waymark_migrations_engine_migrator_sqlx_postgres::SqlxMigrationsLedgerAbsentAssertion,);

/// The assertions the main database has to meet before the migrations
/// engine does anything with it.
fn assertions() -> Assertions {
    (waymark_migrations_engine_migrator_sqlx_postgres::SqlxMigrationsLedgerAbsentAssertion,)
}

/// A migration of the main database.
type Migration = waymark_migrations_source::MigrationSource<sqlx::PgConnection>;

/// The migrations of the main database, in the order of their versions.
fn migrations() -> nonempty_collections::NEVec<Migration> {
    waymark_migrations_source::migrations![
        "migrations/0001_init.sql",
        "migrations/0002_runner_actions_done_execution_id.sql",
        "migrations/0003_instance_locks.sql",
        "migrations/0004_workflow_versions.sql",
        "migrations/0005_runner_instances_workflow_version_id.sql",
        "migrations/0006_drop_unused_runner_tables.sql",
        "migrations/0007_runner_instances_schedule_id.sql",
        "migrations/0008_runner_actions_done_timing.sql",
        "migrations/0009_instance_search_columns.sql",
        "migrations/0010_runner_instances_perf.sql",
        "migrations/0011_runner_instances_state_not_null.sql",
        "migrations/0012_vm_runtime_snapshots.sql",
        "migrations/0013_workload_pinnings.sql",
        "migrations/0014_vm_execution_results.sql",
        "migrations/0015_vm_executables.sql",
        "migrations/0016_action_call_completions.sql",
        "migrations/0017_action_call_requests.sql",
        "migrations/0018_rename_workload_pinnings_to_runnable_workloads.sql",
        "migrations/0019_sleep_requests.sql",
        "migrations/0020_snapshot_delete_cleanup.sql",
        "migrations/0021_drop_legacy_tables.sql",
        "migrations/0022_schedules.sql",
        "migrations/0023_canonical_row_lock_order.sql",
        "migrations/0024_rename_action_call_completions_outcome.sql",
        "migrations/0025_drop_worker_status.sql",
        "migrations/0026_action_call_request_lock_nonce.sql",
        waymark_backend_postgres_migration_0027_id_map_tables,
        "migrations/0028_snapshot_generation.sql",
    ]
}

/// The error of the migrations engine's run flow on the main database.
pub type RunFlowError =
    waymark_migrations_engine::run_flow::ErrorFor<SqlxPostgres, Assertions, Migration>;

/// The error of the migrations engine's check flow on the main database.
pub type CheckFlowError =
    waymark_migrations_engine::check_migrations::ErrorFor<SqlxPostgres, Assertions>;

/// The error of the migrations engine's status flow on the main database.
pub type StatusFlowError =
    waymark_migrations_engine::migrations_status::ErrorFor<SqlxPostgres, Assertions>;

/// Error returned by a run of the main database's migrations.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The migrations are not in the order of their versions.
    #[error("migrations order: {0}")]
    MigrationsOrder(#[source] MigrationsOrderError),

    /// The run flow of the migrations engine failed.
    #[error("migrations engine run flow: {0}")]
    RunFlow(#[source] RunFlowError),
}

/// Error returned by a check of the main database's migrations.
#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    /// The migrations are not in the order of their versions.
    #[error("migrations order: {0}")]
    MigrationsOrder(#[source] MigrationsOrderError),

    /// The database is not migrated exactly to the migrations, or that
    /// could not be told.
    #[error("migrations engine check flow: {0}")]
    CheckFlow(#[source] CheckFlowError),
}

/// Error returned by a status of the main database's migrations.
#[derive(Debug, thiserror::Error)]
pub enum StatusError {
    /// The migrations are not in the order of their versions.
    #[error("migrations order: {0}")]
    MigrationsOrder(#[source] MigrationsOrderError),

    /// The status flow of the migrations engine failed.
    #[error("migrations engine status flow: {0}")]
    StatusFlow(#[source] StatusFlowError),
}

/// The migrations of the main database.
#[derive(Debug)]
pub struct BackendPostgresMigrations;

impl waymark_migrations_interface::HasConnection for BackendPostgresMigrations {
    type Connection = sqlx::PgConnection;
}

impl waymark_migrations_interface::RunMigrations for BackendPostgresMigrations {
    type Params = waymark_migrations_engine::run_flow::Params;

    type Error = RunError;

    /// Migrate the main database to its migrations through `connection`,
    /// with the migrations engine's run flow: under its run lock, and with
    /// the transactions and the run lock timeout `params` have.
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

impl waymark_migrations_interface::CheckMigrations for BackendPostgresMigrations {
    type Params = ();

    type Error = CheckError;

    /// Check, through `connection`, that the main database is migrated
    /// exactly to its migrations, with the migrations engine's check flow:
    /// nothing is written, and a migrations run going on meanwhile is not
    /// waited for.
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

impl waymark_migrations_interface::ReadMigrationsStatus for BackendPostgresMigrations {
    type PendingMigration = waymark_migrations_engine::interface::PendingMigration;

    type Params = ();

    type Error = StatusError;

    /// Tell, through `connection`, how the main database stands against
    /// its migrations, with the migrations engine's status flow: nothing
    /// is written, and a migrations run going on meanwhile is not waited
    /// for.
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
