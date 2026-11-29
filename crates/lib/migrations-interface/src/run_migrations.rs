//! Migrations running trait.

use crate::Outcome;

/// Capability for migrating a database to its migrations.
pub trait RunMigrations: crate::HasConnection {
    /// What a run is given besides the connection, in the terms of the
    /// engine that runs the migrations.
    type Params;

    /// An error that can occur while running.
    type Error;

    /// Migrate the database of `connection` to the migrations, as `params`
    /// has it.
    fn run<'a>(
        &'a self,
        connection: &'a mut Self::Connection,
        params: Self::Params,
    ) -> impl Future<Output = Result<Outcome, Self::Error>> + Send + 'a;
}
