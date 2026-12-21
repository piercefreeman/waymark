//! Whole-run transaction rollback trait.

/// Migrator capability for rolling back the transaction a whole
/// migrations run went in.
pub trait RollbackWholeRunTransaction: crate::HasConnection {
    /// An error that can occur while rolling back.
    type Error;

    /// Roll back the transaction begun on `connection`.
    ///
    /// Whatever it returns, the transaction is over when it returns.
    fn rollback_whole_run_transaction(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
