//! The migrations engine through the migrations interface: what the
//! engine's flows give, as the interface's types.
//!
//! Implementations of the interface over the engine turn the engine's
//! outcome and status into the interface's with the conversions here.

use nonempty_collections::{IntoNonEmptyIterator as _, NEVec, NonEmptyIterator as _};
use waymark_migrations_engine_migration::MigrationVersion;

use crate::MigrationsComparison;

/// A migration that is not applied, as a status of the engine lists it.
#[derive(Debug)]
pub struct PendingMigration {
    /// The version of the migration.
    pub version: MigrationVersion,

    /// The description of the migration.
    pub description: String,
}

impl From<crate::run_flow::Outcome> for waymark_migrations_interface::Outcome {
    fn from(outcome: crate::run_flow::Outcome) -> Self {
        match outcome {
            crate::run_flow::Outcome::NothingPending => Self::NothingPending,
            crate::run_flow::Outcome::Applied { migrations } => Self::Applied { migrations },
        }
    }
}

impl<Migration> From<crate::MigrationsStatus<'_, Migration>>
    for waymark_migrations_interface::MigrationsStatus<PendingMigration>
where
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
{
    fn from(status: crate::MigrationsStatus<'_, Migration>) -> Self {
        match status {
            crate::MigrationsStatus::NotSetUp { pending } => Self::NotSetUp {
                pending: pending_migrations(pending.into_migrations()),
            },
            crate::MigrationsStatus::SetUp(MigrationsComparison::Pending { applied, pending }) => {
                Self::Pending {
                    applied,
                    pending: pending_migrations(pending.into_migrations()),
                }
            }
            crate::MigrationsStatus::SetUp(MigrationsComparison::UpToDate { applied }) => {
                Self::UpToDate { applied }
            }
        }
    }
}

/// Each of `migrations` as a pending migration, in their order.
fn pending_migrations<Migration>(
    migrations: nonempty_collections::NESlice<'_, Migration>,
) -> NEVec<PendingMigration>
where
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
{
    migrations
        .into_nonempty_iter()
        .map(|migration| {
            let metadata = migration.migration_metadata();

            PendingMigration {
                version: metadata.version,
                description: metadata.description.to_owned(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
