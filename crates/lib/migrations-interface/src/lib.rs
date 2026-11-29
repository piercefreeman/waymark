//! The migrations interface: the traits the migrations of a database
//! implement for their callers, whichever engine runs them, and what those
//! traits report.
//!
//! The operations are traits of their own, each with its own parameters
//! and error: a caller asks for the ones it uses. [`MigrationsSpec`] is
//! all of them.

#![warn(missing_docs)]

pub mod check_migrations;
mod common;
pub mod migrations_status;
pub mod outcome;
pub mod read_migrations_status;
pub mod run_migrations;

pub use self::check_migrations::CheckMigrations;
pub use self::common::*;
pub use self::migrations_status::MigrationsStatus;
pub use self::outcome::Outcome;
pub use self::read_migrations_status::ReadMigrationsStatus;
pub use self::run_migrations::RunMigrations;

/// The migrations of a database, with everything a caller does with them:
/// run them, check that they are applied, and tell how the database
/// stands against them.
///
/// Blanket-implemented for any type that implements every operation.
#[waymark_blanket_impl_macros::blanket_impl]
pub trait MigrationsSpec:
    HasConnection + RunMigrations + CheckMigrations + ReadMigrationsStatus
{
}
