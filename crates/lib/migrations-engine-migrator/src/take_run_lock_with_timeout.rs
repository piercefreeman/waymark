//! Run lock taking trait, with a bound on the wait.

/// Migrator capability for taking the run lock of a migrations ledger,
/// waiting at most a given time for another session to release it.
pub trait TakeRunLockWithTimeout: crate::HasRunLock {
    /// An error that can occur while taking; a wait that lasts `timeout`
    /// is one.
    type Error;

    /// Take the run lock of the ledger in `CompileTimeConfig`, for the
    /// session of `connection`; while another session has it, wait for
    /// that session to release it, for `timeout` at most. With a zero
    /// `timeout`, it takes the lock only when no other session has it.
    ///
    /// The lock is of the ledger as the connection finds it when the lock
    /// is taken: nothing that runs under the lock, the migrations
    /// included, may change where the connection finds the ledger.
    fn take_run_lock_with_timeout<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
        timeout: std::time::Duration,
    ) -> impl Future<Output = Result<Self::RunLock, Self::Error>> + Send + '_;
}
