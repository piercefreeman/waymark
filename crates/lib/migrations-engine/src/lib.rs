//! The migrations engine: what it does to a database through a migrator
//! and with migrations, whichever they are.

#![warn(missing_docs)]

pub mod check_migrations;
#[cfg(feature = "interface")]
pub mod interface;
pub mod migrations_comparison;
pub mod migrations_engine_assertions;
pub mod migrations_status;
pub mod run_flow;
pub mod run_migrations;

pub use self::check_migrations::check_migrations;
pub use self::migrations_comparison::{MigrationsComparison, ValidMigrations, validate_migrations};
pub use self::migrations_status::{MigrationsStatus, migrations_status};
pub use self::run_flow::run_flow;
pub use self::run_migrations::run_migrations;

#[cfg(test)]
mod test_helpers;
