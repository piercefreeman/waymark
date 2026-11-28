//! The run flow: the whole of migrating a database to migrations.

use std::num::NonZeroUsize;

use nonempty_collections::NESlice;
use waymark_migrations_engine_migration::{MigrationTransactionSupport, MigrationVersion};
use waymark_migrations_engine_migrator::MigrationsLedger;

use crate::migrations_comparison::{
    ConflictError, MigrationsComparison, ValidMigrations, compare_migrations,
};
use crate::migrations_engine_assertions::check_migrations_engine_assertions;
use crate::run_migrations::run_migrations;

/// What the run flow does about transactions.
///
/// Either way each migration is marked as started before it runs and as
/// finished after.
#[derive(Debug, Clone, Copy)]
pub enum TransactionMode {
    /// One transaction goes around the pending migrations: every one of
    /// them and its ledger entry are committed together, or none is. A
    /// flow with a pending migration that cannot run inside a transaction
    /// is refused before any of them runs and before anything is written.
    WholeRun,

    /// The flow begins no transaction: a migration that fails stays
    /// marked as started, and the engine never clears a started entry.
    Unmanaged,
}

/// How long the run flow waits at most for another session to release the
/// run lock.
#[derive(Debug, Clone)]
pub enum RunLockTimeout {
    /// It sets no timeout of its own: it takes the run lock with the
    /// migrator's untimed take.
    NoTimeout,

    /// It waits at most this long; with zero, it takes the lock only when
    /// the lock is free.
    Set(std::time::Duration),
}

/// What a run flow is given besides the migrations.
#[derive(Debug)]
pub struct Params {
    /// What the flow does about transactions.
    pub transaction_mode: TransactionMode,

    /// How long the flow waits at most for the run lock.
    pub run_lock_timeout: RunLockTimeout,
}

/// What the run flow did.
#[derive(Debug)]
pub enum Outcome {
    /// Every one of the migrations was applied already.
    NothingPending,

    /// The flow applied the pending migrations.
    Applied {
        /// How many migrations the flow applied.
        migrations: NonZeroUsize,
    },
}

/// Error returned by [`run_flow`].
#[derive(Debug, thiserror::Error)]
pub enum Error<
    AssertionError,
    TakeRunLockError,
    TakeRunLockWithTimeoutError,
    ReleaseRunLockError,
    ReadLedgerError,
    CreateLedgerError,
    BeginError,
    CommitError,
    RunMigrationsError,
> {
    /// The migrator failed to take the run lock.
    #[error("taking the run lock: {0}")]
    TakeRunLock(#[source] TakeRunLockError),

    /// The migrator failed to take the run lock within the flow's run lock
    /// timeout.
    #[error("taking the run lock within its timeout: {0}")]
    TakeRunLockWithTimeout(#[source] TakeRunLockWithTimeoutError),

    /// The database does not meet an assertion, or one could not be
    /// checked.
    #[error("migrations engine assertions: {0}")]
    Assertions(#[source] crate::migrations_engine_assertions::Error<AssertionError>),

    /// The migrator failed to read the migrations ledger.
    #[error("reading the migrations ledger: {0}")]
    ReadLedger(#[source] ReadLedgerError),

    /// The migrator failed to create the migrations ledger.
    #[error("creating the migrations ledger: {0}")]
    CreateLedger(#[source] CreateLedgerError),

    /// The migrations ledger conflicts with the migrations.
    #[error("migrations ledger: {0}")]
    Conflict(#[source] ConflictError),

    /// A pending migration cannot run inside a transaction, and the
    /// pending migrations go in one.
    #[error(
        "migration {} cannot run inside a transaction, and the pending migrations go in one",
        .version.to_raw()
    )]
    TransactionUnsupported {
        /// The version of the migration.
        version: MigrationVersion,
    },

    /// The migrator failed to begin the whole-run transaction.
    #[error("beginning the whole-run transaction: {0}")]
    Begin(#[source] BeginError),

    /// The pending migrations did not all run.
    #[error("running the migrations: {0}")]
    RunMigrations(#[source] RunMigrationsError),

    /// The migrator failed to commit the whole-run transaction.
    #[error("committing the whole-run transaction: {0}")]
    Commit(#[source] CommitError),

    /// The migrator failed to release the run lock after the flow was
    /// done; whether the session still has the lock is not known.
    #[error("releasing the run lock: {0}")]
    ReleaseRunLock(#[source] ReleaseRunLockError),
}

/// Shorthand for the [`Error`] of a run flow with the migrator
/// `Migrator`, assertions of the type `Assertion` and migrations of the
/// type `Migration`.
pub type ErrorFor<Migrator, Assertion, Migration> = Error<
    waymark_migrations_engine_assertion::CheckErrorFor<Assertion>,
    <Migrator as waymark_migrations_engine_migrator::TakeRunLock>::Error,
    <Migrator as waymark_migrations_engine_migrator::TakeRunLockWithTimeout>::Error,
    <Migrator as waymark_migrations_engine_migrator::ReleaseRunLock>::Error,
    <Migrator as waymark_migrations_engine_migrator::ReadMigrationsLedger>::Error,
    <Migrator as waymark_migrations_engine_migrator::CreateMigrationsLedger>::Error,
    <Migrator as waymark_migrations_engine_migrator::BeginWholeRunTransaction>::Error,
    <Migrator as waymark_migrations_engine_migrator::CommitWholeRunTransaction>::Error,
    crate::run_migrations::ErrorFor<Migrator, Migration>,
>;

/// Migrate the database of `connection` to `migrations`, with the
/// migrations ledger in `CompileTimeConfig`.
///
/// The flow goes under the run lock, which it takes first, waiting for it
/// as `params` has it, and releases last, whatever happened in between.
/// Under it:
///
/// - `assertions` are checked: when one does not hold, the ledger is not
///   read and nothing is applied;
/// - the ledger is read and compared with `migrations`: a conflict stops
///   the flow;
/// - under [`TransactionMode::WholeRun`], a pending migration that cannot
///   run inside a transaction stops the flow before anything is written;
/// - a database that has no ledger gets one, outside any transaction: a
///   flow that fails after it leaves the ledger there;
/// - the pending migrations are run, in their order, inside one
///   transaction or with none, as `params` has it.
///
/// Under [`TransactionMode::WholeRun`] an error of a migration rolls the
/// transaction back; a rollback that fails is logged, and the error that
/// caused it is the one returned. The same goes for a release of the run
/// lock that fails after an error. After a commit or a rollback, whatever
/// it returned, the flow takes the transaction to be over.
///
/// A call that is dropped before it returns leaves the run lock with the
/// session of `connection`; under [`TransactionMode::WholeRun`] it also
/// leaves the transaction open, and under [`TransactionMode::Unmanaged`] a
/// migration it was running stays marked as started.
pub async fn run_flow<Migrator, CompileTimeConfig, Assertion, Migration>(
    connection: &mut <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
    assertions: &Assertion,
    migrations: ValidMigrations<NESlice<'_, Migration>>,
    params: Params,
) -> Result<Outcome, ErrorFor<Migrator, Assertion, Migration>>
where
    CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    Migrator: waymark_migrations_engine_migrator::Migrator,
    <Migrator as waymark_migrations_engine_migrator::RollbackWholeRunTransaction>::Error:
        std::fmt::Display,
    <Migrator as waymark_migrations_engine_migrator::ReleaseRunLock>::Error: std::fmt::Display,
    Assertion: waymark_migrations_engine_assertion::Assertion<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
    Migration: waymark_migrations_engine_migration::Migration<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
{
    let Params {
        transaction_mode,
        run_lock_timeout,
    } = params;

    let run_lock = match run_lock_timeout {
        RunLockTimeout::NoTimeout => Migrator::take_run_lock::<CompileTimeConfig>(connection)
            .await
            .map_err(Error::TakeRunLock)?,
        RunLockTimeout::Set(timeout) => {
            Migrator::take_run_lock_with_timeout::<CompileTimeConfig>(connection, timeout)
                .await
                .map_err(Error::TakeRunLockWithTimeout)?
        }
    };

    let ran = run_under_the_run_lock::<Migrator, CompileTimeConfig, _, _>(
        connection,
        assertions,
        migrations,
        transaction_mode,
    )
    .await;

    let released = Migrator::release_run_lock::<CompileTimeConfig>(connection, run_lock).await;

    match (ran, released) {
        (Ok(outcome), Ok(())) => Ok(outcome),
        (Ok(_), Err(release_error)) => Err(Error::ReleaseRunLock(release_error)),
        (Err(error), Ok(())) => Err(error),
        (Err(error), Err(release_error)) => {
            tracing::warn!(
                error = %release_error,
                "releasing the run lock failed"
            );

            Err(error)
        }
    }
}

/// What [`run_flow`] does between taking the run lock and releasing it.
async fn run_under_the_run_lock<Migrator, CompileTimeConfig, Assertion, Migration>(
    connection: &mut <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
    assertions: &Assertion,
    migrations: ValidMigrations<NESlice<'_, Migration>>,
    transaction_mode: TransactionMode,
) -> Result<Outcome, ErrorFor<Migrator, Assertion, Migration>>
where
    CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    Migrator: waymark_migrations_engine_migrator::Migrator,
    <Migrator as waymark_migrations_engine_migrator::RollbackWholeRunTransaction>::Error:
        std::fmt::Display,
    Assertion: waymark_migrations_engine_assertion::Assertion<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
    Migration: waymark_migrations_engine_migration::Migration<
            Connection = <Migrator as waymark_migrations_engine_migrator::HasConnection>::Connection,
        >,
{
    check_migrations_engine_assertions(connection, assertions)
        .await
        .map_err(Error::Assertions)?;

    let ledger = Migrator::read_migrations_ledger::<CompileTimeConfig>(connection)
        .await
        .map_err(Error::ReadLedger)?;

    let (pending, ledger_to_create) = match ledger {
        // No ledger was there to read, so none of the migrations is
        // applied; the ledger is created once nothing stops the flow.
        MigrationsLedger::NotSetUp => (migrations, true),
        MigrationsLedger::SetUp(entries) => {
            let comparison = compare_migrations(&entries, migrations).map_err(Error::Conflict)?;

            match comparison {
                MigrationsComparison::UpToDate { .. } => return Ok(Outcome::NothingPending),
                MigrationsComparison::Pending { pending, .. } => (pending, false),
            }
        }
    };

    let pending_count = pending.migrations().len();

    match transaction_mode {
        TransactionMode::WholeRun => {
            for migration in pending.migrations().iter() {
                match migration.migration_transaction_support() {
                    MigrationTransactionSupport::Supported => {}
                    MigrationTransactionSupport::Unsupported => {
                        return Err(Error::TransactionUnsupported {
                            version: migration.migration_metadata().version,
                        });
                    }
                }
            }

            if ledger_to_create {
                Migrator::create_migrations_ledger::<CompileTimeConfig>(connection)
                    .await
                    .map_err(Error::CreateLedger)?;
            }

            Migrator::begin_whole_run_transaction(connection)
                .await
                .map_err(Error::Begin)?;

            let ran = run_migrations::<Migrator, CompileTimeConfig, _>(connection, pending).await;

            if let Err(error) = ran {
                let rolled_back = Migrator::rollback_whole_run_transaction(connection).await;

                if let Err(rollback_error) = rolled_back {
                    tracing::warn!(
                        error = %rollback_error,
                        "rolling back the whole-run transaction failed"
                    );
                }

                return Err(Error::RunMigrations(error));
            }

            Migrator::commit_whole_run_transaction(connection)
                .await
                .map_err(Error::Commit)?;
        }
        TransactionMode::Unmanaged => {
            if ledger_to_create {
                Migrator::create_migrations_ledger::<CompileTimeConfig>(connection)
                    .await
                    .map_err(Error::CreateLedger)?;
            }

            run_migrations::<Migrator, CompileTimeConfig, _>(connection, pending)
                .await
                .map_err(Error::RunMigrations)?;
        }
    }

    Ok(Outcome::Applied {
        migrations: pending_count,
    })
}

#[cfg(test)]
mod tests;
