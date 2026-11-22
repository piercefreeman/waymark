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
/// It looks the ledger table up through the connection's `search_path`.
/// The table's identifier must be a plain identifier: it is only
/// quote-wrapped, not escaped.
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
