//! Run lock release trait.

/// Migrator capability for releasing the run lock of a migrations ledger.
pub trait ReleaseRunLock: crate::HasRunLock {
    /// An error that can occur while releasing; a session that does not
    /// have the lock is one.
    type Error;

    /// Release `run_lock`, the run lock of the ledger in
    /// `CompileTimeConfig` that the session of `connection` took.
    fn release_run_lock<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
        run_lock: Self::RunLock,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
