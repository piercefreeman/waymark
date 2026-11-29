//! How a database stands against its migrations.

use std::num::NonZeroUsize;

use nonempty_collections::NEVec;
use waymark_migrations_engine_migration::MigrationVersion;

/// How a database stands against its migrations.
#[derive(Debug)]
pub enum MigrationsStatus {
    /// The migrations engine is not set up in the database: none of the
    /// migrations is applied.
    NotSetUp {
        /// The migrations, in their order: none of them is applied.
        pending: NEVec<PendingMigration>,
    },

    /// Some of the migrations are not applied.
    Pending {
        /// How many of the migrations are applied.
        applied: usize,

        /// The migrations that are not applied, in their order.
        pending: NEVec<PendingMigration>,
    },

    /// Every one of the migrations is applied.
    UpToDate {
        /// How many migrations are applied.
        applied: NonZeroUsize,
    },
}

/// A migration that is not applied.
#[derive(Debug)]
pub struct PendingMigration {
    /// The version of the migration.
    pub version: MigrationVersion,

    /// The description of the migration.
    pub description: String,
}
