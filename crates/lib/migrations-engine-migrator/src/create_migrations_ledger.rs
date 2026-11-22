//! Migrations ledger creation trait.

/// Migrator capability for creating the migrations ledger of a database.
pub trait CreateMigrationsLedger: crate::HasConnection {
    /// An error that can occur while creating.
    type Error;

    /// Create the migrations ledger in `CompileTimeConfig`, through
    /// `connection`. A ledger that is there already stays as it is.
    ///
    /// Any number of connections may create the ledger of the same
    /// database at once.
    fn create_migrations_ledger<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
