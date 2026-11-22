//! The `run` command: apply the pending migrations.

use waymark_migrations_interface::Outcome;

use crate::Target;
use crate::refusal::{Refusal, ToRefusal as _};
use crate::report::Run;

/// Error returned by [`run`].
#[derive(Debug, thiserror::Error)]
pub enum Error<RunError> {
    /// The migrations connection could not be made.
    #[error("connecting for the migrations: {0}")]
    Connect(#[source] waymark_postgres_bringup::ConnectionError),

    /// The migrations of the database failed to run.
    #[error("migrations spec: {0}")]
    MigrationsSpec(#[source] RunError),

    /// The migrations connection could not be closed.
    #[error("closing the migrations connection: {0}")]
    Close(#[source] sqlx::Error),
}

/// Migrate the database of `target` to its migrations as `run` has it,
/// through a connection of its own, scoped to the database's schema, which
/// is created if missing.
///
/// An assertion the database does not meet and a migrations ledger that
/// conflicts with the migrations are what the run did, not errors: nothing
/// was applied. A run that fails is what is reported when the connection
/// cannot be closed either.
pub async fn run<Migrations>(
    target: &Target<'_, Migrations>,
    run: &waymark_migrations_config::Run<waymark_postgres_config::connection::Config>,
) -> Result<Run, Error<<Migrations as waymark_migrations_interface::RunMigrations>::Error>>
where
    Migrations: waymark_migrations_interface::RunMigrations<
            Connection = sqlx::PgConnection,
            Params = waymark_migrations_engine::run_flow::Params,
        >,
    <Migrations as waymark_migrations_interface::RunMigrations>::Error: crate::refusal::ToRefusal,
{
    let migrated = waymark_postgres_bringup::migrate(
        &run.connection,
        target.schema.map(Into::into),
        async |connection| apply(connection, target.migrations_spec, run.params()).await,
    )
    .await;

    match migrated {
        Ok(run) => Ok(run),
        Err(waymark_postgres_bringup::MigrateError::Connect(error)) => Err(Error::Connect(error)),
        Err(waymark_postgres_bringup::MigrateError::Run(error)) => {
            Err(Error::MigrationsSpec(error))
        }
        Err(waymark_postgres_bringup::MigrateError::Close(error)) => Err(Error::Close(error)),
    }
}

/// Migrate the database of `connection` to the migrations of
/// `migrations_spec`, as `params` has it.
///
/// An assertion the database does not meet and a migrations ledger that
/// conflicts with the migrations are what the run did, not errors.
pub async fn apply<Migrations>(
    connection: &mut sqlx::PgConnection,
    migrations_spec: &Migrations,
    params: waymark_migrations_engine::run_flow::Params,
) -> Result<Run, <Migrations as waymark_migrations_interface::RunMigrations>::Error>
where
    Migrations: waymark_migrations_interface::RunMigrations<
            Connection = sqlx::PgConnection,
            Params = waymark_migrations_engine::run_flow::Params,
        >,
    <Migrations as waymark_migrations_interface::RunMigrations>::Error: crate::refusal::ToRefusal,
{
    let ran = migrations_spec.run(connection, params).await;

    match ran {
        Ok(Outcome::NothingPending) => Ok(Run::NothingPending),
        Ok(Outcome::Applied { migrations }) => Ok(Run::Applied {
            migrations: migrations.get(),
        }),
        Err(error) => match error.to_refusal() {
            Some(Refusal::AssertionViolated { assertion, message }) => {
                Ok(Run::AssertionViolated { assertion, message })
            }
            Some(Refusal::Dirty { version }) => Ok(Run::Dirty { version }),
            Some(Refusal::LedgerMismatch { detail }) => Ok(Run::LedgerMismatch { detail }),
            None => Err(error),
        },
    }
}
