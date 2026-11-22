//! Run lock taking trait.

/// Migrator capability for taking the run lock of a migrations ledger:
/// the lock that lets one migrations run at a time work on the ledger.
pub trait TakeRunLock: crate::HasConnection {
    /// An error that can occur while taking.
    type Error;

    /// Take the run lock of the ledger in `CompileTimeConfig`, for the
    /// session of `connection`; while another session has it, wait for
    /// that session to release it.
    fn take_run_lock<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
