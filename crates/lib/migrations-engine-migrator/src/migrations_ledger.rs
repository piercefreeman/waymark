//! The migrations ledger of a database.

use waymark_migrations_engine_migration::{MigrationRevision, MigrationVersion};

/// The migrations ledger of a database.
#[derive(Debug)]
pub enum MigrationsLedger {
    /// The database has no ledger: none was created in it.
    NotSetUp,

    /// The entries of the ledger, in the order of their versions, each
    /// version once.
    SetUp(waymark_ordered::Ordered<Vec<MigrationLedgerEntry>, MigrationVersion>),
}

/// An entry of the migrations ledger: one migration the database has
/// seen.
#[derive(Debug)]
pub struct MigrationLedgerEntry {
    /// The version of the migration.
    pub version: MigrationVersion,

    /// The revision of the migration, as it was when the entry was
    /// written.
    pub revision: MigrationRevision,

    /// How far the migration got.
    pub state: EntryState,
}

/// The entries of a ledger are in the order of their versions.
impl AsRef<MigrationVersion> for MigrationLedgerEntry {
    fn as_ref(&self) -> &MigrationVersion {
        &self.version
    }
}

/// How far the migration of a ledger entry got.
#[derive(Debug)]
pub enum EntryState {
    /// The migration was marked as started and never as finished.
    Started,

    /// The migration finished.
    Finished,
}
