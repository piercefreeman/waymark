//! Migrations status reading trait.

use crate::MigrationsStatus;

/// Capability for telling how a database stands against its migrations.
pub trait ReadMigrationsStatus: crate::HasConnection {
    /// What the status lists of a migration that is not applied, in the
    /// terms of the engine that runs the migrations.
    type PendingMigration;

    /// What a status is given besides the connection, in the terms of the
    /// engine that runs the migrations.
    type Params;

    /// An error that can occur while telling.
    type Error;

    /// Tell how the database of `connection` stands against the
    /// migrations, as `params` has it. Nothing is written.
    fn status<'a>(
        &'a self,
        connection: &'a mut Self::Connection,
        params: Self::Params,
    ) -> impl Future<Output = Result<MigrationsStatus<Self::PendingMigration>, Self::Error>> + Send + 'a;
}
