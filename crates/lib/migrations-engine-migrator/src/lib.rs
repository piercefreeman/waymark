//! The migrator interface of the migrations engine: the traits a
//! migrator implements for the engine to work on a database through a
//! connection.
//!
//! A migrator is a type and never a value: every operation is a function
//! of it that takes the connection it acts on.

#![warn(missing_docs)]

mod common;

pub mod begin_whole_run_transaction;
pub mod commit_whole_run_transaction;
pub mod create_migrations_ledger;
pub mod mark_migration_finished;
pub mod mark_migration_started;
pub mod migrations_ledger;
pub mod plain_identifier;
pub mod read_migrations_ledger;
pub mod release_run_lock;
pub mod rollback_whole_run_transaction;
pub mod take_run_lock;
pub mod take_run_lock_with_timeout;

pub use self::begin_whole_run_transaction::BeginWholeRunTransaction;
pub use self::commit_whole_run_transaction::CommitWholeRunTransaction;
pub use self::common::*;
pub use self::create_migrations_ledger::CreateMigrationsLedger;
pub use self::mark_migration_finished::MarkMigrationFinished;
pub use self::mark_migration_started::MarkMigrationStarted;
pub use self::migrations_ledger::MigrationsLedger;
pub use self::plain_identifier::PlainIdentifier;
pub use self::read_migrations_ledger::ReadMigrationsLedger;
pub use self::release_run_lock::ReleaseRunLock;
pub use self::rollback_whole_run_transaction::RollbackWholeRunTransaction;
pub use self::take_run_lock::TakeRunLock;
pub use self::take_run_lock_with_timeout::TakeRunLockWithTimeout;

/// A migrator of the migrations engine.
///
/// Blanket-implemented for any type that implements every trait of the
/// migrator interface.
#[waymark_blanket_impl_macros::blanket_impl]
pub trait Migrator:
    HasConnection
    + HasRunLock
    + TakeRunLock
    + TakeRunLockWithTimeout
    + ReleaseRunLock
    + CreateMigrationsLedger
    + ReadMigrationsLedger
    + MarkMigrationStarted
    + MarkMigrationFinished
    + BeginWholeRunTransaction
    + CommitWholeRunTransaction
    + RollbackWholeRunTransaction
{
}
