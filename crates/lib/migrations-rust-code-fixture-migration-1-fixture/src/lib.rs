//! A Rust-code migration that does nothing, for the tests of the Rust-code
//! migrations: the macros run on it as on any migration's crate, and the
//! test they add checks its crate capture with cargo.

#![warn(missing_docs)]

use waymark_migrations_engine_migration::{
    PostValidateMigration, PreValidateMigration, RunMigration,
};

/// The connection the migration runs through: it has nothing to run on.
#[derive(Debug)]
pub struct FixtureConnection;

waymark_migrations_rust_code::migration! {
    revision: "fixture-1",
    connection_type: FixtureConnection,
    transaction_support: Supported,
}

impl PreValidateMigration for Migration {
    type Error = core::convert::Infallible;

    fn pre_validate_migration<'a>(
        &'a self,
        _connection: &'a mut FixtureConnection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        core::future::ready(Ok(()))
    }
}

impl RunMigration for Migration {
    type Error = core::convert::Infallible;

    fn run_migration<'a>(
        &'a self,
        _connection: &'a mut FixtureConnection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        core::future::ready(Ok(()))
    }
}

impl PostValidateMigration for Migration {
    type Error = core::convert::Infallible;

    fn post_validate_migration<'a>(
        &'a self,
        _connection: &'a mut FixtureConnection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        core::future::ready(Ok(()))
    }
}

#[cfg(test)]
mod tests;
