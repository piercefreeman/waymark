//! How a database stands against its migrations.

use std::num::NonZeroUsize;

use nonempty_collections::NEVec;

/// How a database stands against its migrations, each migration that is
/// not applied listed as a `PendingMigration`.
#[derive(Debug)]
pub enum MigrationsStatus<PendingMigration> {
    /// The migrations engine is not set up in the database: none of the
    /// migrations is applied.
    NotSetUp {
        /// The migrations, in their order: none of them is applied.
        pending: NEVec<PendingMigration>,
    },

    /// Some of the migrations are not applied.
    Pending {
        /// How many of the migrations are applied: the first `applied` of
        /// them.
        applied: usize,

        /// The migrations that are not applied, in their order: the ones
        /// after the first `applied`.
        pending: NEVec<PendingMigration>,
    },

    /// Every one of the migrations is applied.
    UpToDate {
        /// How many migrations are applied: all of them.
        applied: NonZeroUsize,
    },
}
