//! Migrations checking trait.

/// Capability for checking that a database is migrated exactly to its
/// migrations.
pub trait CheckMigrations: crate::HasConnection {
    /// What a check is given besides the connection, in the terms of the
    /// engine that runs the migrations.
    type Params;

    /// An error that can occur while checking; a database that is not
    /// migrated exactly to the migrations is one.
    type Error;

    /// Check that the database of `connection` is migrated exactly to the
    /// migrations, as `params` has it. Nothing is written.
    fn check<'a>(
        &'a self,
        connection: &'a mut Self::Connection,
        params: Self::Params,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a;
}
