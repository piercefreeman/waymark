//! Whole-run transaction commit trait.

/// Migrator capability for committing the transaction a whole migrations
/// run went in.
pub trait CommitWholeRunTransaction: crate::HasConnection {
    /// An error that can occur while committing.
    type Error;

    /// Commit the transaction begun on `connection`.
    fn commit_whole_run_transaction(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
