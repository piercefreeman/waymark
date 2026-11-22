//! Migrations ledger reading trait.

use crate::MigrationsLedger;

/// Migrator capability for reading the migrations ledger.
pub trait ReadMigrationsLedger: crate::HasConnection {
    /// An error that can occur while reading.
    type Error;

    /// Read the migrations ledger in `CompileTimeConfig`, through
    /// `connection`. A database that has no ledger is not an error: it
    /// reads as [`MigrationsLedger::NotSetUp`].
    fn read_migrations_ledger<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<MigrationsLedger, Self::Error>> + Send + '_;
}
