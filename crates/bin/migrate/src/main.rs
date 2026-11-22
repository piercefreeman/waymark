//! Waymark Migrate - inspect and run the migrations of one Waymark database.
//!
//! Usage:
//!   `waymark-migrate <main-database|observability-store> status`
//!   `waymark-migrate <main-database|observability-store> check`
//!   `waymark-migrate <main-database|observability-store> run`
//!
//! `status` and `check` write nothing and take no lock; they connect as a
//! bridge checks the database, through the database's own URL. `run`
//! applies the pending migrations under the run lock of the migrations
//! engine, through the URL the database's migrations run through, with the
//! database's run settings, as a node reads them: while another run is
//! going on the same database it waits, in one statement bounded by the
//! run lock timeout and by the migrations connection's statement timeout,
//! and then goes by what that run left. There are no rollbacks.
//!
//! The logs go to the standard output, as every Waymark binary's do. A
//! command the command line parses writes one JSON object there last, on
//! a line of its own, unless the report itself cannot be written: then it
//! exits with 1. `--help` and a command line that is not valid write none.
//!
//! Exit codes:
//! - 0: `status` reported; `check` found the database migrated exactly to this build's migrations; `run` applied the pending migrations, or none was pending
//! - 1: the command failed, or its report could not be written
//! - 2: the command line is not valid
//! - 3: `check` found migrations pending, or a database the migrations engine is not set up in
//! - 4: a migration is marked as started and not as finished: for `check`, a run with no transaction around it is applying it or failed it; for `run`, an earlier run did not finish it
//! - 5: the migrations ledger conflicts with this build's migrations
//! - 6: `check` and `run` found a database that does not meet an assertion of the migrations engine: today, one an earlier Waymark migrated, whose migrations ledger was not moved yet
//!
//! Configuration via environment variables, the ones a node migrates with
//! and a bridge checks with. Only the unified variables and the variables
//! of the database acted on are read:
//! - WAYMARK_DATABASE_URL: PostgreSQL connection string for every database that has no URL of its own (required unless the database acted on has a URL of its own, or, for `run`, a migrations URL is set)
//! - WAYMARK_MIGRATIONS_DATABASE_URL: DSN the migrations run through for every database that has no migrations URL and no URL of its own (default: WAYMARK_DATABASE_URL)
//! - WAYMARK_MAIN_DATABASE_URL: DSN for the main database, which `status` and `check` read through (default: WAYMARK_DATABASE_URL)
//! - WAYMARK_MAIN_MIGRATIONS_DATABASE_URL: DSN the main database's migrations run through, which `run` uses (default: WAYMARK_MAIN_DATABASE_URL when set, else WAYMARK_MIGRATIONS_DATABASE_URL)
//! - WAYMARK_MAIN_POSTGRES_MIGRATIONS_STATEMENT_TIMEOUT_MS: Statement timeout on the main database's migrations connection and its check connection, `0` for none (default: 600000)
//! - WAYMARK_OBSERVABILITY_DATABASE_URL: DSN for the observability store, which `status` and `check` read through (default: WAYMARK_DATABASE_URL)
//! - WAYMARK_OBSERVABILITY_MIGRATIONS_DATABASE_URL: DSN the observability migrations run through, which `run` uses (default: WAYMARK_OBSERVABILITY_DATABASE_URL when set, else WAYMARK_MIGRATIONS_DATABASE_URL)
//! - WAYMARK_OBSERVABILITY_POSTGRES_MIGRATIONS_STATEMENT_TIMEOUT_MS: Statement timeout on the observability migrations connection and its check connection, `0` for none (default: 600000)
//! - WAYMARK_MIGRATIONS_TRANSACTION_MODE: How `run` applies the pending migrations of every database that has no setting of its own, `whole-run` or `unmanaged` (default: whole-run)
//! - WAYMARK_MAIN_MIGRATIONS_TRANSACTION_MODE, WAYMARK_OBSERVABILITY_MIGRATIONS_TRANSACTION_MODE: The same, for one database (default: WAYMARK_MIGRATIONS_TRANSACTION_MODE)
//! - WAYMARK_MIGRATIONS_RUN_LOCK_TIMEOUT_MS: How long `run` waits at most for the run lock, for every database that has no setting of its own, `no-timeout` or milliseconds, `0` taking it only when it is free (default: no-timeout)
//! - WAYMARK_MAIN_MIGRATIONS_RUN_LOCK_TIMEOUT_MS, WAYMARK_OBSERVABILITY_MIGRATIONS_RUN_LOCK_TIMEOUT_MS: The same, for one database (default: WAYMARK_MIGRATIONS_RUN_LOCK_TIMEOUT_MS)
//! - RUST_LOG: Log filter (default: info)
//!
//! The auto-run settings are not read: `run` is the explicit step they
//! leave the migrations to.

mod cli;
mod refusal;
mod report;
mod run;
mod status;

use waymark_observability_store_postgres_config::SCHEMA as OBSERVABILITY_SCHEMA;

use self::cli::{Cli, Command, Database};
use self::report::{Body, Exit, Report};

/// The database an invocation acts on.
#[derive(Debug)]
struct Target<'a, Migrations> {
    /// The schema the database's tables are in; unscoped when `None`.
    schema: Option<&'a str>,

    /// The migrations of this build for the database.
    migrations_spec: &'a Migrations,
}

/// A command with the config it acts on the database through.
#[derive(Debug)]
enum Invocation {
    /// `status`, through the connection a bridge checks the database
    /// through.
    Status(waymark_postgres_config::connection::Config),

    /// `check`, through the same connection.
    Check(waymark_postgres_config::connection::Config),

    /// `run`, as the database's run settings have it, through the
    /// connection its migrations run through.
    Run(waymark_migrations_config::Run<waymark_postgres_config::connection::Config>),
}

/// Error of the common initialization of the process.
#[derive(Debug, thiserror::Error)]
#[error("initializing the process: {0}")]
struct InitError(#[source] waymark_fn_main_common::InitError);

/// Error of reading the config of the database to act on.
#[derive(Debug, thiserror::Error)]
enum ConfigError {
    /// The config of the main database's migrations could not be read.
    #[error("main database migrations: {0}")]
    MainDatabaseMigrations(#[source] waymark_backend_postgres_config::migrate_only::FromEnvError),

    /// The config of the main database's check could not be read.
    #[error("main database migrations check: {0}")]
    MainDatabaseMigrationsCheck(
        #[source] waymark_backend_postgres_config::check_migrations_only::FromEnvError,
    ),

    /// The config of the observability store's migrations could not be
    /// read.
    #[error("observability store migrations: {0}")]
    ObservabilityStoreMigrations(
        #[source] waymark_observability_store_config::migrate_only::FromEnvError,
    ),

    /// The config of the observability store's check could not be read.
    #[error("observability store migrations check: {0}")]
    ObservabilityStoreMigrationsCheck(
        #[source] waymark_observability_store_config::check_migrations_only::FromEnvError,
    ),
}

/// Error of a command.
#[derive(Debug, thiserror::Error)]
enum Error<StatusError, RunError> {
    /// The config could not be read.
    #[error("config: {0}")]
    Config(#[source] ConfigError),

    /// The status of the migrations could not be told.
    #[error("migrations status: {0}")]
    Status(#[source] status::Error<StatusError>),

    /// The migrations run failed.
    #[error("migrations run: {0}")]
    Run(#[source] run::Error<RunError>),
}

/// What a command that did not fail came to.
#[derive(Debug)]
enum Executed {
    /// The `status` command read the status.
    Status(report::Status),

    /// The `check` command read the status.
    Check(report::Status),

    /// The `run` command ran.
    Run(report::Run),
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = <Cli as clap::Parser>::parse();

    let (body, exit) = match waymark_fn_main_common::init() {
        Ok(()) => match cli.database {
            Database::MainDatabase => conclude(main_database(&cli.command).await),
            Database::ObservabilityStore => conclude(observability_store(&cli.command).await),
        },
        Err(error) => {
            let body = Body::Error {
                error: InitError(error).to_string(),
            };

            (body, Exit::Error)
        }
    };

    let report = Report {
        database: cli.database.label(),
        command: cli.command.label(),
        body,
    };

    report::write(&report, exit)
}

/// The report's body and the exit code of a command.
fn conclude<StatusError, RunError>(
    executed: Result<Executed, Error<StatusError, RunError>>,
) -> (Body, Exit)
where
    StatusError: core::fmt::Display,
    RunError: core::fmt::Display,
{
    match executed {
        Ok(Executed::Status(status)) => (Body::Status(status), Exit::Done),
        Ok(Executed::Check(status)) => {
            let exit = report::check_exit(&status);

            (Body::Status(status), exit)
        }
        Ok(Executed::Run(run)) => {
            let exit = report::run_exit(&run);

            (Body::Run(run), exit)
        }
        Err(error) => {
            tracing::error!(%error, "the command failed");

            let body = Body::Error {
                error: error.to_string(),
            };

            (body, Exit::Error)
        }
    }
}

/// Run `command` on the main database.
async fn main_database(
    command: &Command,
) -> Result<
    Executed,
    Error<
        waymark_backend_postgres_migrations::StatusError,
        waymark_backend_postgres_migrations::RunError,
    >,
> {
    let check_connection = || {
        waymark_backend_postgres_config::CheckMigrationsOnly::from_env()
            .map(|config| config.migrations_check)
            .map_err(|error| Error::Config(ConfigError::MainDatabaseMigrationsCheck(error)))
    };

    let invocation = match command {
        Command::Status => Invocation::Status(check_connection()?),
        Command::Check => Invocation::Check(check_connection()?),
        Command::Run => Invocation::Run(
            waymark_backend_postgres_config::MigrateOnly::from_env()
                .map_err(|error| Error::Config(ConfigError::MainDatabaseMigrations(error)))?
                .migrations,
        ),
    };

    execute(
        Target {
            schema: None,
            migrations_spec: &waymark_backend_postgres_migrations::BackendPostgresMigrations,
        },
        invocation,
    )
    .await
}

/// Run `command` on the observability store.
async fn observability_store(
    command: &Command,
) -> Result<
    Executed,
    Error<
        waymark_observability_store_postgres_migrations::StatusError,
        waymark_observability_store_postgres_migrations::RunError,
    >,
> {
    let check_connection = || {
        let waymark_observability_store_config::CheckMigrationsOnly::Postgres(config) =
            waymark_observability_store_config::CheckMigrationsOnly::from_env().map_err(
                |error| Error::Config(ConfigError::ObservabilityStoreMigrationsCheck(error)),
            )?;

        Ok(config.migrations_check)
    };

    let invocation = match command {
        Command::Status => Invocation::Status(check_connection()?),
        Command::Check => Invocation::Check(check_connection()?),
        Command::Run => {
            let waymark_observability_store_config::MigrateOnly::Postgres(config) =
                waymark_observability_store_config::MigrateOnly::from_env().map_err(|error| {
                    Error::Config(ConfigError::ObservabilityStoreMigrations(error))
                })?;

            Invocation::Run(config.migrations)
        }
    };

    execute(
        Target {
            schema: Some(OBSERVABILITY_SCHEMA),
            migrations_spec:
                &waymark_observability_store_postgres_migrations::ObservabilityStorePostgresMigrations,
        },
        invocation,
    )
    .await
}

/// Run `invocation` on the database of `target`.
async fn execute<Migrations>(
    target: Target<'_, Migrations>,
    invocation: Invocation,
) -> Result<
    Executed,
    Error<
        <Migrations as waymark_migrations_interface::ReadMigrationsStatus>::Error,
        <Migrations as waymark_migrations_interface::RunMigrations>::Error,
    >,
>
where
    Migrations: waymark_migrations_interface::RunMigrations<
            Connection = sqlx::PgConnection,
            Params = waymark_migrations_engine::run_flow::Params,
        > + waymark_migrations_interface::ReadMigrationsStatus<
            Connection = sqlx::PgConnection,
            Params = (),
            PendingMigration = waymark_migrations_engine::interface::PendingMigration,
        >,
    <Migrations as waymark_migrations_interface::ReadMigrationsStatus>::Error: refusal::ToRefusal,
    <Migrations as waymark_migrations_interface::RunMigrations>::Error: refusal::ToRefusal,
{
    match invocation {
        Invocation::Status(connection) => status::status(&target, &connection)
            .await
            .map(Executed::Status)
            .map_err(Error::Status),
        Invocation::Check(connection) => status::status(&target, &connection)
            .await
            .map(Executed::Check)
            .map_err(Error::Status),
        Invocation::Run(run) => run::run(&target, &run)
            .await
            .map(Executed::Run)
            .map_err(Error::Run),
    }
}
