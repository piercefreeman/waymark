//! Migrations ledger creation trait.

/// Migrator capability for creating the migrations ledger of a database.
pub trait CreateMigrationsLedger: crate::HasConnection {
    /// An error that can occur while creating.
    type Error;

    /// Create the migrations ledger in `CompileTimeConfig`, through
    /// `connection`. A ledger that is there already stays as it is.
    ///
    /// It is called while the session of `connection` has the run lock of
    /// the ledger, so no other session creates the same ledger meanwhile.
    fn create_migrations_ledger<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
