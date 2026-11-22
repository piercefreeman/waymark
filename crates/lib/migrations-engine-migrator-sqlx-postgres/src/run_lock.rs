//! The run lock: a session-level advisory lock.
//!
//! Its key is made of the connection's current schema, the ledger table's
//! identifier and a suffix of the run lock's own, once, when the lock is
//! taken: the release uses the key the take made. The current schema is
//! the one the ledger is in: reading the ledger refuses one that is in
//! another schema.

/// The SQLSTATE code of a lock that was not granted within the lock
/// timeout.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// The run lock of a ledger, as the session that took it holds it.
#[derive(Debug)]
pub struct RunLock {
    /// The key of the advisory lock.
    key: i64,
}

/// Error returned when taking the run lock.
#[derive(Debug, thiserror::Error)]
pub enum TakeRunLockError {
    /// The connection has no current schema for the ledger to be in: no
    /// schema on its `search_path` exists.
    #[error("the connection has no current schema: no schema on its search_path exists")]
    NoCurrentSchema,

    /// The key of the lock could not be computed.
    #[error("computing the run lock's key: {0}")]
    Key(#[source] sqlx::Error),

    /// The lock could not be taken.
    #[error("taking the advisory lock: {0}")]
    Lock(#[source] sqlx::Error),
}

/// Error returned when taking the run lock within a timeout.
#[derive(Debug, thiserror::Error)]
pub enum TakeRunLockWithTimeoutError {
    /// The connection has no current schema for the ledger to be in: no
    /// schema on its `search_path` exists.
    #[error("the connection has no current schema: no schema on its search_path exists")]
    NoCurrentSchema,

    /// Another session had the lock for the whole timeout.
    #[error("another session had the run lock for the whole timeout")]
    TimedOut,

    /// The key of the lock could not be computed.
    #[error("computing the run lock's key: {0}")]
    Key(#[source] sqlx::Error),

    /// The connection's own lock timeout could not be read, to be put
    /// back after the take.
    #[error("reading the connection's lock timeout: {0}")]
    ReadLockTimeout(#[source] sqlx::Error),

    /// The lock timeout of the take could not be set. Postgres refuses a
    /// lock timeout over `i32::MAX` milliseconds, and that refusal comes
    /// back as this error.
    #[error("setting the lock timeout of the take: {0}")]
    SetLockTimeout(#[source] sqlx::Error),

    /// The lock could not be taken, for another reason than the timeout.
    #[error("taking the advisory lock: {0}")]
    Lock(#[source] sqlx::Error),

    /// The connection's own lock timeout could not be put back after the
    /// take.
    #[error("putting the connection's lock timeout back: {0}")]
    RestoreLockTimeout(#[source] sqlx::Error),
}

/// Error returned when releasing the run lock.
#[derive(Debug, thiserror::Error)]
pub enum ReleaseRunLockError {
    /// The lock could not be released.
    #[error("releasing the advisory lock: {0}")]
    Unlock(#[source] sqlx::Error),

    /// The session does not have the lock.
    #[error("the session does not have the run lock")]
    NotHeld,
}

impl waymark_migrations_engine_migrator::HasRunLock for crate::SqlxPostgres {
    type RunLock = RunLock;
}

/// The key of the run lock of the ledger `ledger` in the connection's
/// current schema; `None` when no schema on its `search_path` exists.
///
/// The schema is `current_schema()`, the one the ledger is created in, and
/// the ledger is not looked up for it: where a lookup through the
/// `search_path` leads can change between the take and the run, when
/// another session creates a ledger in a schema further along it. A ledger
/// that is in another schema than the current one has no run under this
/// lock: reading it is refused.
///
/// The current schema is the first schema on the `search_path` that
/// exists, as it is when the lock is taken. On a `search_path` of several
/// schemas, one created meanwhile earlier on it becomes the current schema,
/// and the run goes on outside this lock: a caller pins its `search_path`
/// to one schema.
///
/// The identifier is cut to its first 63 bytes, as Postgres cuts every
/// identifier (`NAMEDATALEN - 1`): two identifiers that share those bytes
/// are one table, so they have one lock. A plain identifier is ASCII, so
/// its bytes are its characters, and `left` cuts it there.
async fn run_lock_key(
    connection: &mut sqlx::PgConnection,
    ledger: &str,
) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar(
        r#"
SELECT hashtextextended(current_schema() || '.' || left($1, 63) || ' run', 0)
        "#,
    )
    .bind(ledger)
    .fetch_one(connection)
    .await
}

impl waymark_migrations_engine_migrator::TakeRunLock for crate::SqlxPostgres {
    type Error = TakeRunLockError;

    // The wait for another session is inside the one statement, so a
    // statement timeout or a lock timeout of the connection bounds it.
    async fn take_run_lock<CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable>(
        connection: &mut sqlx::PgConnection,
    ) -> Result<RunLock, Self::Error> {
        let key = run_lock_key(connection, CompileTimeConfig::NAME.as_str())
            .await
            .map_err(TakeRunLockError::Key)?
            .ok_or(TakeRunLockError::NoCurrentSchema)?;

        sqlx::query(
            r#"
SELECT pg_advisory_lock($1)
            "#,
        )
        .bind(key)
        .execute(connection)
        .await
        .map_err(TakeRunLockError::Lock)?;

        Ok(RunLock { key })
    }
}

impl waymark_migrations_engine_migrator::TakeRunLockWithTimeout for crate::SqlxPostgres {
    type Error = TakeRunLockWithTimeoutError;

    // The wait is bounded by the session's lock timeout, set for the one
    // statement and put back after it. A timeout under a millisecond waits
    // not at all: Postgres takes a lock timeout of zero as no bound.
    async fn take_run_lock_with_timeout<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
        timeout: std::time::Duration,
    ) -> Result<RunLock, Self::Error> {
        let key = run_lock_key(connection, CompileTimeConfig::NAME.as_str())
            .await
            .map_err(TakeRunLockWithTimeoutError::Key)?
            .ok_or(TakeRunLockWithTimeoutError::NoCurrentSchema)?;

        let milliseconds = timeout.as_millis();

        if milliseconds == 0 {
            let taken: bool = sqlx::query_scalar(
                r#"
SELECT pg_try_advisory_lock($1)
                "#,
            )
            .bind(key)
            .fetch_one(connection)
            .await
            .map_err(TakeRunLockWithTimeoutError::Lock)?;

            if !taken {
                return Err(TakeRunLockWithTimeoutError::TimedOut);
            }

            return Ok(RunLock { key });
        }

        let previous: String = sqlx::query_scalar(
            r#"
SELECT current_setting('lock_timeout')
            "#,
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(TakeRunLockWithTimeoutError::ReadLockTimeout)?;

        set_lock_timeout(connection, &format!("{milliseconds}ms"))
            .await
            .map_err(TakeRunLockWithTimeoutError::SetLockTimeout)?;

        let taken = sqlx::query(
            r#"
SELECT pg_advisory_lock($1)
            "#,
        )
        .bind(key)
        .execute(&mut *connection)
        .await;

        let restored = set_lock_timeout(connection, &previous).await;

        // A failed take is the error worth reporting; when the lock timeout
        // cannot be put back too, the connection is not to be used again
        // either way.
        if let Err(error) = taken {
            if crate::sqlstate(&error).as_deref() == Some(LOCK_NOT_AVAILABLE) {
                return Err(TakeRunLockWithTimeoutError::TimedOut);
            }

            return Err(TakeRunLockWithTimeoutError::Lock(error));
        }

        restored.map_err(TakeRunLockWithTimeoutError::RestoreLockTimeout)?;

        Ok(RunLock { key })
    }
}

/// Set the session's lock timeout of `connection` to `value`.
async fn set_lock_timeout(
    connection: &mut sqlx::PgConnection,
    value: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
SELECT set_config('lock_timeout', $1, false)
        "#,
    )
    .bind(value)
    .execute(connection)
    .await?;

    Ok(())
}

impl waymark_migrations_engine_migrator::ReleaseRunLock for crate::SqlxPostgres {
    type Error = ReleaseRunLockError;

    async fn release_run_lock<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
        run_lock: RunLock,
    ) -> Result<(), Self::Error> {
        let released: bool = sqlx::query_scalar(
            r#"
SELECT pg_advisory_unlock($1)
            "#,
        )
        .bind(run_lock.key)
        .fetch_one(connection)
        .await
        .map_err(ReleaseRunLockError::Unlock)?;

        if !released {
            return Err(ReleaseRunLockError::NotHeld);
        }

        Ok(())
    }
}
