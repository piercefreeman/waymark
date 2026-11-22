//! Migration finish marking trait.

use waymark_migrations_engine_migration::MigrationVersion;

/// Migrator capability for marking a started migration as finished.
pub trait MarkMigrationFinished: crate::HasConnection {
    /// An error that can occur while marking; a ledger with no started
    /// entry of the migration is one.
    type Error;

    /// Turn, through `connection`, the started entry of the migration of
    /// `version` in the ledger in `CompileTimeConfig` into a finished
    /// one.
    fn mark_migration_finished<CompileTimeConfig: crate::LedgerTable>(
        connection: &mut Self::Connection,
        version: MigrationVersion,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + '_;
}
