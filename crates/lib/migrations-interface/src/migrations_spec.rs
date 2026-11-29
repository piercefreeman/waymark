//! The migrations of a database, as its callers use them.

use waymark_migrations_engine::run_flow::{Outcome, TransactionMode};

use crate::migrations_status::MigrationsStatus;

/// The migrations of a database, with what a caller does with them: run
/// them, check that they are applied, and tell how the database stands
/// against them.
///
/// Every operation works through a connection the caller gives it.
pub trait MigrationsSpec {
    /// The connection type the migrations work through.
    type Connection;

    /// Error returned by [`MigrationsSpec::run`].
    type RunError;

    /// Error returned by [`MigrationsSpec::check`].
    type CheckError;

    /// Error returned by [`MigrationsSpec::status`].
    type StatusError;

    /// Migrate the database of `connection` to the migrations, with the
    /// transactions `transaction_mode` has.
    fn run<'a>(
        &'a self,
        connection: &'a mut Self::Connection,
        transaction_mode: TransactionMode,
    ) -> impl Future<Output = Result<Outcome, Self::RunError>> + Send + 'a;

    /// Check that the database of `connection` is migrated exactly to the
    /// migrations. Nothing is written.
    fn check<'a>(
        &'a self,
        connection: &'a mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::CheckError>> + Send + 'a;

    /// Tell how the database of `connection` stands against the
    /// migrations. Nothing is written.
    fn status<'a>(
        &'a self,
        connection: &'a mut Self::Connection,
    ) -> impl Future<Output = Result<MigrationsStatus, Self::StatusError>> + Send + 'a;
}
