//! The migrations engine's migrator for Postgres, through SQLx.

#![warn(missing_docs)]

mod ledger;
mod run_lock;
mod sqlx_migrations_ledger_absent_assertion;
mod transaction;

pub use self::ledger::*;
pub use self::run_lock::*;
pub use self::sqlx_migrations_ledger_absent_assertion::SqlxMigrationsLedgerAbsentAssertion;

/// The migrator of the migrations engine for Postgres, through SQLx: it
/// works through a raw connection of SQLx.
///
/// The ledger of a connection is the one in its current schema, the first
/// schema on its `search_path` that exists: the table's identifier, a plain
/// one, goes into its statements quote-wrapped as it is, and a ledger found
/// only in a schema further along the `search_path` is refused when it is
/// read. A caller pins the connection's `search_path` to one schema: with
/// several, a schema created earlier on it during a run becomes the current
/// one, away from the run lock.
///
/// A connection on which one of its operations failed, or whose operation
/// was dropped before it returned, may still have the run lock, or be in
/// a transaction SQLx does not know of: close it, and never return it to
/// a pool.
#[derive(Debug)]
pub enum SqlxPostgres {}

impl waymark_migrations_engine_migrator::HasConnection for SqlxPostgres {
    type Connection = sqlx::PgConnection;
}

/// The SQLSTATE code of `error`, when the server reported it.
fn sqlstate(error: &sqlx::Error) -> Option<std::borrow::Cow<'_, str>> {
    let database_error = error.as_database_error()?;

    database_error.code()
}

#[cfg(test)]
mod tests;
