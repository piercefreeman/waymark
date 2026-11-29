//! The migrations interface: the traits the migrations of a database
//! implement for their callers.

#![warn(missing_docs)]

pub mod migrations_spec;
pub mod migrations_status;

pub use self::migrations_spec::MigrationsSpec;
pub use self::migrations_status::MigrationsStatus;
