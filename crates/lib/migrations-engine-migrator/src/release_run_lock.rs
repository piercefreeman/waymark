//! Run lock release trait.

/// Migrator capability for releasing the run lock of a migrations ledger.
pub trait ReleaseRunLock: crate::HasConnection {
    /// An error that can occur while releasing; a session that does not
    /// have the lock is one.
    type Error;

    /// Release the run lock of the ledger in `CompileTimeConfig`, which
    /// the session of `connection` took.
    fn release_run_lock<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
