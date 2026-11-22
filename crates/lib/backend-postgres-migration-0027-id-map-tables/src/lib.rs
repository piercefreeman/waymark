//! Migration 0027 of the main database: the stored VM runtime snapshots
//! move onto the id map tables.
//!
//! A snapshot is one MessagePack value, a runtime state: the sequence of
//! the ready frames, the promise states table, the select states table and
//! the effect counter. The migration rewrites the two tables of every
//! stored snapshot: each `vm_runtime_snapshots.snapshot`, and each
//! `schedules.initial_snapshot`, which a schedule's fire copies into a new
//! VM's snapshot as it is.
//!
//! | Table | Before | After |
//! | --- | --- | --- |
//! | promise states | `[state, …]`, each state's id its position | `[next id, {id: state, …}]` |
//! | select states | `[next id, {id: continuation, …}]` | `[[next id, {id: continuation, …}]]` |
//!
//! Everything else in a snapshot passes through as it is.
//!
//! The run reads each table's snapshots in batches of a fixed size, in the
//! order of the table's key, and writes each batch back in one statement:
//! two statements per batch, and one batch of snapshots in memory, in both
//! shapes. It runs in a transaction of its own, so the snapshots are
//! rewritten all together or not at all; under the whole-run transaction
//! mode, that transaction is a savepoint inside the run's.
//!
//! The post-validation reads every snapshot again and checks that it is in
//! the shape after the migration.
//!
//! The crate is frozen with the migration: both shapes are written down
//! here, and nothing follows the runtime's own types.

#![warn(missing_docs)]

mod deep_stack;
mod snapshot_rewrite;
#[cfg(test)]
mod test_fixtures;

use self::deep_stack::DeepStackError;
use self::snapshot_rewrite::{
    CheckRewrittenSnapshotError, RewriteSnapshotError, check_rewritten_snapshot, rewrite_snapshot,
};

/// How many snapshots are read, rewritten and written back at a time: the
/// most the migration has in memory at once, in both shapes.
const SNAPSHOTS_PER_BATCH: i64 = 64;

waymark_migrations_rust_code::migration! {
    revision: "id-map-tables-1",
    connection_type: sqlx::PgConnection,
    transaction_support: Supported,
}

/// A column of stored snapshots, with the statements that read a batch of
/// it and write one back, each row by its key.
#[derive(Debug)]
struct SnapshotColumn {
    /// What a row's snapshot is, before the row's key, in messages.
    row: &'static str,

    /// The first batch, in the order of the keys; `$1` is the batch size.
    first_batch: &'static str,

    /// The batch after the key `$1`, in the order of the keys; `$2` is the
    /// batch size.
    batch_after: &'static str,

    /// The write of a batch: the keys are `$1`, the snapshots `$2`.
    write_batch: &'static str,
}

/// The snapshots of the VMs, by VM id.
const VM_RUNTIME_SNAPSHOTS: SnapshotColumn = SnapshotColumn {
    row: "the snapshot of VM",
    first_batch: r#"
SELECT vm_id, snapshot
FROM vm_runtime_snapshots
ORDER BY vm_id
LIMIT $1
    "#,
    batch_after: r#"
SELECT vm_id, snapshot
FROM vm_runtime_snapshots
WHERE vm_id > $1
ORDER BY vm_id
LIMIT $2
    "#,
    write_batch: r#"
UPDATE vm_runtime_snapshots AS stored
SET snapshot = rewritten.snapshot
FROM UNNEST($1::uuid[], $2::bytea[]) AS rewritten(vm_id, snapshot)
WHERE stored.vm_id = rewritten.vm_id
    "#,
};

/// The initial snapshots of the schedules, by schedule.
const SCHEDULES_INITIAL_SNAPSHOTS: SnapshotColumn = SnapshotColumn {
    row: "the initial snapshot of schedule",
    first_batch: r#"
SELECT schedule_name, initial_snapshot
FROM schedules
ORDER BY schedule_name
LIMIT $1
    "#,
    batch_after: r#"
SELECT schedule_name, initial_snapshot
FROM schedules
WHERE schedule_name > $1
ORDER BY schedule_name
LIMIT $2
    "#,
    write_batch: r#"
UPDATE schedules AS stored
SET initial_snapshot = rewritten.snapshot
FROM UNNEST($1::text[], $2::bytea[]) AS rewritten(schedule_name, snapshot)
WHERE stored.schedule_name = rewritten.schedule_name
    "#,
};

/// Error of the migration's run.
#[derive(Debug, thiserror::Error)]
enum RunError {
    /// The run's own transaction could not be begun.
    #[error("beginning the transaction of the rewrite: {0}")]
    Begin(#[source] sqlx::Error),

    /// The snapshots were not rewritten; the transaction was rolled back.
    #[error("rewriting the snapshots: {0}")]
    Rewrite(#[source] RewriteSnapshotsError),

    /// The snapshots were not rewritten, and the transaction could not be
    /// rolled back either.
    #[error(
        "rewriting the snapshots: {rewrite}; rolling the transaction of the rewrite back: \
         {rollback}"
    )]
    RewriteAndRollback {
        /// Why the snapshots were not rewritten.
        rewrite: RewriteSnapshotsError,

        /// Why the transaction was not rolled back.
        #[source]
        rollback: sqlx::Error,
    },

    /// The run's own transaction could not be committed.
    #[error("committing the transaction of the rewrite: {0}")]
    Commit(#[source] sqlx::Error),
}

/// Error of rewriting the stored snapshots.
#[derive(Debug, thiserror::Error)]
enum RewriteSnapshotsError {
    /// A batch of snapshots could not be read.
    #[error("reading a batch of snapshots: {0}")]
    ReadBatch(#[source] sqlx::Error),

    /// The rewrite of a batch could not run on a thread of its own.
    #[error("rewriting a batch of snapshots: {0}")]
    DeepStack(#[source] DeepStackError),

    /// A snapshot is not in the shape before the migration.
    #[error("{row}: {error}")]
    RewriteSnapshot {
        /// The snapshot's row: what it is, and the row's key.
        row: String,

        /// What is off about the snapshot.
        #[source]
        error: RewriteSnapshotError,
    },

    /// A batch of rewritten snapshots could not be written.
    #[error("writing a batch of rewritten snapshots: {0}")]
    WriteBatch(#[source] sqlx::Error),

    /// Not every snapshot of a batch was there to be written back.
    #[error("{written} of the {read} snapshots of a batch were written back")]
    BatchWrittenPartly {
        /// How many snapshots the batch read.
        read: usize,

        /// How many rows the batch's write changed.
        written: u64,
    },
}

/// Error of the migration's post-validation.
#[derive(Debug, thiserror::Error)]
enum PostValidateError {
    /// A batch of snapshots could not be read.
    #[error("reading a batch of snapshots: {0}")]
    ReadBatch(#[source] sqlx::Error),

    /// The check of a batch could not run on a thread of its own.
    #[error("checking a batch of snapshots: {0}")]
    DeepStack(#[source] DeepStackError),

    /// A snapshot is not in the shape after the migration.
    #[error("{row}: {error}")]
    CheckSnapshot {
        /// The snapshot's row: what it is, and the row's key.
        row: String,

        /// What is off about the snapshot.
        #[source]
        error: CheckRewrittenSnapshotError,
    },
}

/// Read the batch of `column` after the key `after`, or the first batch
/// when `after` is `None`, in the order of the keys.
async fn read_batch<Key>(
    connection: &mut sqlx::PgConnection,
    column: &SnapshotColumn,
    after: Option<Key>,
) -> Result<Vec<(Key, Vec<u8>)>, sqlx::Error>
where
    Key: for<'r> sqlx::Decode<'r, sqlx::Postgres>
        + for<'q> sqlx::Encode<'q, sqlx::Postgres>
        + sqlx::Type<sqlx::Postgres>
        + Send
        + Unpin
        + 'static,
{
    match after {
        None => {
            sqlx::query_as(sqlx::AssertSqlSafe(column.first_batch))
                .bind(SNAPSHOTS_PER_BATCH)
                .fetch_all(connection)
                .await
        }
        Some(after) => {
            sqlx::query_as(sqlx::AssertSqlSafe(column.batch_after))
                .bind(after)
                .bind(SNAPSHOTS_PER_BATCH)
                .fetch_all(connection)
                .await
        }
    }
}

/// Rewrite every snapshot of `column`, batch after batch.
async fn rewrite_snapshots<Key>(
    connection: &mut sqlx::PgConnection,
    column: &'static SnapshotColumn,
) -> Result<(), RewriteSnapshotsError>
where
    Key: for<'r> sqlx::Decode<'r, sqlx::Postgres>
        + for<'q> sqlx::Encode<'q, sqlx::Postgres>
        + sqlx::Type<sqlx::Postgres>
        + sqlx::postgres::PgHasArrayType
        + std::fmt::Display
        + Clone
        + Send
        + Sync
        + Unpin
        + 'static,
{
    let mut after: Option<Key> = None;

    loop {
        let batch = read_batch(connection, column, after.clone())
            .await
            .map_err(RewriteSnapshotsError::ReadBatch)?;

        let Some((last_key, _snapshot)) = batch.last() else {
            return Ok(());
        };
        after = Some(last_key.clone());
        let read = batch.len();

        let (keys, rewritten_snapshots) = deep_stack::run(move || {
            let mut keys = Vec::with_capacity(batch.len());
            let mut rewritten_snapshots = Vec::with_capacity(batch.len());

            for (key, snapshot) in batch {
                let rewritten = rewrite_snapshot(&snapshot).map_err(|error| {
                    RewriteSnapshotsError::RewriteSnapshot {
                        row: format!("{} {key}", column.row),
                        error,
                    }
                })?;

                keys.push(key);
                rewritten_snapshots.push(rewritten);
            }

            Ok((keys, rewritten_snapshots))
        })
        .await
        .map_err(RewriteSnapshotsError::DeepStack)??;

        let written = sqlx::query(sqlx::AssertSqlSafe(column.write_batch))
            .bind(&keys)
            .bind(&rewritten_snapshots)
            .execute(&mut *connection)
            .await
            .map_err(RewriteSnapshotsError::WriteBatch)?;

        let all_written = u64::try_from(read).is_ok_and(|read| read == written.rows_affected());

        if !all_written {
            return Err(RewriteSnapshotsError::BatchWrittenPartly {
                read,
                written: written.rows_affected(),
            });
        }
    }
}

/// Rewrite every stored snapshot: the VMs', then the schedules'.
async fn rewrite_every_snapshot(
    connection: &mut sqlx::PgConnection,
) -> Result<(), RewriteSnapshotsError> {
    rewrite_snapshots::<uuid::Uuid>(connection, &VM_RUNTIME_SNAPSHOTS).await?;
    rewrite_snapshots::<String>(connection, &SCHEDULES_INITIAL_SNAPSHOTS).await
}

/// The migration's run: every stored snapshot rewritten, in a transaction
/// of its own.
async fn run(connection: &mut sqlx::PgConnection) -> Result<(), RunError> {
    let mut transaction = sqlx::Connection::begin(connection)
        .await
        .map_err(RunError::Begin)?;

    let rewritten = rewrite_every_snapshot(&mut transaction).await;

    match rewritten {
        Ok(()) => transaction.commit().await.map_err(RunError::Commit),
        Err(rewrite) => match transaction.rollback().await {
            Ok(()) => Err(RunError::Rewrite(rewrite)),
            Err(rollback) => Err(RunError::RewriteAndRollback { rewrite, rollback }),
        },
    }
}

/// Check that every snapshot of `column` is in the shape after the
/// migration, batch after batch.
async fn check_snapshots<Key>(
    connection: &mut sqlx::PgConnection,
    column: &'static SnapshotColumn,
) -> Result<(), PostValidateError>
where
    Key: for<'r> sqlx::Decode<'r, sqlx::Postgres>
        + for<'q> sqlx::Encode<'q, sqlx::Postgres>
        + sqlx::Type<sqlx::Postgres>
        + std::fmt::Display
        + Clone
        + Send
        + Unpin
        + 'static,
{
    let mut after: Option<Key> = None;

    loop {
        let batch = read_batch(connection, column, after.clone())
            .await
            .map_err(PostValidateError::ReadBatch)?;

        let Some((last_key, _snapshot)) = batch.last() else {
            return Ok(());
        };
        after = Some(last_key.clone());

        deep_stack::run(move || {
            for (key, snapshot) in batch {
                check_rewritten_snapshot(&snapshot).map_err(|error| {
                    PostValidateError::CheckSnapshot {
                        row: format!("{} {key}", column.row),
                        error,
                    }
                })?;
            }

            Ok(())
        })
        .await
        .map_err(PostValidateError::DeepStack)??;
    }
}

/// The migration's post-validation: every stored snapshot is in the shape
/// after the migration.
async fn post_validate(connection: &mut sqlx::PgConnection) -> Result<(), PostValidateError> {
    check_snapshots::<uuid::Uuid>(connection, &VM_RUNTIME_SNAPSHOTS).await?;
    check_snapshots::<String>(connection, &SCHEDULES_INITIAL_SNAPSHOTS).await
}

impl waymark_migrations_engine_migration::PreValidateMigration for Migration {
    type Error = core::convert::Infallible;

    /// Nothing to validate ahead of the run: the run refuses the first
    /// snapshot that is not in the shape before the migration, and leaves
    /// every snapshot as it was then.
    fn pre_validate_migration<'a>(
        &'a self,
        _connection: &'a mut sqlx::PgConnection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        core::future::ready(Ok(()))
    }
}

impl waymark_migrations_engine_migration::RunMigration for Migration {
    type Error = RunError;

    fn run_migration<'a>(
        &'a self,
        connection: &'a mut sqlx::PgConnection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        run(connection)
    }
}

impl waymark_migrations_engine_migration::PostValidateMigration for Migration {
    type Error = PostValidateError;

    fn post_validate_migration<'a>(
        &'a self,
        connection: &'a mut sqlx::PgConnection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        post_validate(connection)
    }
}

#[cfg(test)]
mod tests;
