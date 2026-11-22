//! The `status` and `check` commands: how a database stands against the
//! migrations of this build.

use waymark_migrations_interface::MigrationsStatus;

use crate::Target;
use crate::refusal::{Refusal, ToRefusal as _};
use crate::report::{PendingMigration, Status};

/// Error returned by [`status`].
#[derive(Debug, thiserror::Error)]
pub enum Error<StatusError> {
    /// The connection could not be made.
    #[error("connecting: {0}")]
    Connect(#[source] waymark_postgres_bringup::ConnectionError),

    /// The migrations of the database failed to tell their status.
    #[error("migrations spec: {0}")]
    MigrationsSpec(#[source] StatusError),

    /// The connection could not be closed.
    #[error("closing the connection: {0}")]
    Close(#[source] sqlx::Error),
}

/// Tell whether the database of `target` meets its assertions and how it
/// stands against its migrations, through a connection of `connection`.
/// No lock is taken, and every transaction on the connection defaults to
/// read-only, so nothing is written. The answer is for the moment of the
/// reading alone.
///
/// An assertion the database does not meet and a migrations ledger that
/// conflicts with the migrations are how the database stands, not errors.
pub async fn status<MigrationsSpec>(
    target: &Target<'_, MigrationsSpec>,
    connection: &waymark_postgres_config::connection::Config,
) -> Result<
    Status,
    Error<<MigrationsSpec as waymark_migrations_interface::ReadMigrationsStatus>::Error>,
>
where
    MigrationsSpec: waymark_migrations_interface::ReadMigrationsStatus<
            Connection = sqlx::PgConnection,
            Params = (),
            PendingMigration = waymark_migrations_engine::interface::PendingMigration,
        >,
    <MigrationsSpec as waymark_migrations_interface::ReadMigrationsStatus>::Error:
        crate::refusal::ToRefusal,
{
    let mut connection =
        waymark_postgres_bringup::connection(waymark_postgres_bringup::ConnectionParams {
            config: connection,
            transactions: waymark_postgres_bringup::Transactions::ReadOnly,
            // Only the migrations create the schema. Without it nothing is
            // found through the connection, which is how a database that
            // was never migrated reads.
            schema: target
                .schema
                .map(|schema| waymark_postgres_bringup::Schema::Unchecked(schema.into())),
        })
        .await
        .map_err(Error::Connect)?;

    let read = read(&mut connection, target.migrations_spec)
        .await
        .map_err(Error::MigrationsSpec);

    let closed = sqlx::Connection::close(connection).await;

    // A failed reading is the error worth reporting; when the close fails
    // too, its error is dropped: the connection is gone either way.
    let status = read?;

    closed.map_err(Error::Close)?;

    Ok(status)
}

/// Tell how the database of `connection` stands against the migrations of
/// `migrations_spec`.
///
/// An assertion the database does not meet and a migrations ledger that
/// conflicts with the migrations are how the database stands, not errors.
pub async fn read<MigrationsSpec>(
    connection: &mut sqlx::PgConnection,
    migrations_spec: &MigrationsSpec,
) -> Result<Status, <MigrationsSpec as waymark_migrations_interface::ReadMigrationsStatus>::Error>
where
    MigrationsSpec: waymark_migrations_interface::ReadMigrationsStatus<
            Connection = sqlx::PgConnection,
            Params = (),
            PendingMigration = waymark_migrations_engine::interface::PendingMigration,
        >,
    <MigrationsSpec as waymark_migrations_interface::ReadMigrationsStatus>::Error:
        crate::refusal::ToRefusal,
{
    let status = migrations_spec.status(connection, ()).await;

    match status {
        Ok(MigrationsStatus::NotSetUp { pending }) => Ok(Status::NotMigrated {
            pending: pending_migrations(pending),
        }),
        Ok(MigrationsStatus::Pending { applied, pending }) => Ok(Status::Pending {
            applied,
            pending: pending_migrations(pending),
        }),
        Ok(MigrationsStatus::UpToDate { applied }) => Ok(Status::UpToDate {
            applied: applied.get(),
        }),
        Err(error) => match error.to_refusal() {
            Some(Refusal::AssertionViolated { message }) => {
                Ok(Status::AssertionViolated { message })
            }
            Some(Refusal::Dirty { version }) => Ok(Status::Dirty { version }),
            Some(Refusal::LedgerMismatch { detail }) => Ok(Status::LedgerMismatch { detail }),
            None => Err(error),
        },
    }
}

/// `migrations` as the report lists the ones that are not applied.
fn pending_migrations<Migrations>(migrations: Migrations) -> Vec<PendingMigration>
where
    Migrations: IntoIterator<Item = waymark_migrations_engine::interface::PendingMigration>,
{
    migrations
        .into_iter()
        .map(|migration| PendingMigration {
            version: migration.version.to_raw(),
            description: migration.description,
        })
        .collect()
}

#[cfg(test)]
mod tests;
