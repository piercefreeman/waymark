//! The run lock: a session-level advisory lock.
//!
//! Its key is made of the connection's schema, the ledger table's
//! identifier and a suffix of the run lock's own, so the run lock of a
//! ledger is no other advisory lock taken about that ledger.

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

impl waymark_migrations_engine_migrator::TakeRunLock for crate::SqlxPostgres {
    type Error = sqlx::Error;

    // The wait for another session is inside the one statement, so a
    // statement timeout of the connection bounds it.
    async fn take_run_lock<CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable>(
        connection: &mut sqlx::PgConnection,
    ) -> Result<(), Self::Error> {
        sqlx::query(
            r#"
SELECT pg_advisory_lock(hashtextextended(current_schema() || '.' || $1 || ' run', 0))
            "#,
        )
        .bind(CompileTimeConfig::NAME)
        .execute(connection)
        .await?;

        Ok(())
    }
}

impl waymark_migrations_engine_migrator::ReleaseRunLock for crate::SqlxPostgres {
    type Error = ReleaseRunLockError;

    async fn release_run_lock<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
    ) -> Result<(), Self::Error> {
        let released: bool = sqlx::query_scalar(
            r#"
SELECT pg_advisory_unlock(hashtextextended(current_schema() || '.' || $1 || ' run', 0))
            "#,
        )
        .bind(CompileTimeConfig::NAME)
        .fetch_one(connection)
        .await
        .map_err(ReleaseRunLockError::Unlock)?;

        if !released {
            return Err(ReleaseRunLockError::NotHeld);
        }

        Ok(())
    }
}
