//! Migration start marking trait.

use waymark_migrations_engine_migration::MigrationMetadata;

/// Migrator capability for marking a migration as started.
pub trait MarkMigrationStarted: crate::HasConnection {
    /// An error that can occur while marking; a ledger that has an entry
    /// of the migration's version already is one.
    type Error;

    /// Write, through `connection`, the entry of the migration with
    /// `metadata` into the ledger in `CompileTimeConfig`, as started.
    fn mark_migration_started<'a, CompileTimeConfig: crate::LedgerTable>(
        connection: &'a mut Self::Connection,
        metadata: MigrationMetadata<'a>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a;
}
