//! Whole-run transaction beginning trait.

/// Migrator capability for beginning the transaction a whole migrations
/// run goes in.
pub trait BeginWholeRunTransaction: crate::HasConnection {
    /// An error that can occur while beginning.
    type Error;

    /// Begin a transaction on `connection`.
    fn begin_whole_run_transaction(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
