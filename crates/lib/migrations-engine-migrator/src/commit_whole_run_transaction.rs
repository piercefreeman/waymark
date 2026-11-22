//! Whole-run transaction commit trait.

/// Migrator capability for committing the transaction a whole migrations
/// run went in.
pub trait CommitWholeRunTransaction: crate::HasConnection {
    /// An error that can occur while committing.
    type Error;

    /// Commit the transaction begun on `connection`.
    ///
    /// It is called only when every statement of the transaction
    /// succeeded. Whatever it returns, the transaction is over when it
    /// returns.
    fn commit_whole_run_transaction(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
