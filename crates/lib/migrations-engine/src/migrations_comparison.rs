//! The comparison of the entries of a migrations ledger with migrations.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use nonempty_collections::NEVec;
use waymark_migrations_engine_migration::MigrationVersion;
use waymark_migrations_engine_migrator::migrations_ledger;

/// Migrations in the order of their versions: each of them has a higher
/// version than the one before it. There is at least one of them.
///
/// [`validate_migrations`] makes one, and the flows take no other form of
/// migrations.
#[derive(Debug)]
pub struct ValidMigrations<Migrations> {
    /// The validated migrations.
    migrations: Migrations,
}

impl<Migrations> ValidMigrations<Migrations> {
    /// The migrations, in the order of their versions.
    pub fn migrations(&self) -> &Migrations {
        &self.migrations
    }

    /// The migrations, in the order of their versions.
    pub fn into_migrations(self) -> Migrations {
        self.migrations
    }
}

impl<'a, Migrations, Migration> ValidMigrations<Migrations>
where
    Migrations: nonempty_collections::IntoNonEmptyIterator<Item = &'a Migration>,
    Migration: 'a,
{
    /// The same migrations as a vector of references to them.
    pub fn into_references(self) -> ValidMigrations<NEVec<&'a Migration>> {
        let migrations = self.migrations.into_nonempty_iter();
        let migrations = nonempty_collections::NonEmptyIterator::collect(migrations);

        ValidMigrations { migrations }
    }
}

/// How the entries of a migrations ledger stand against migrations they
/// do not conflict with.
#[derive(Debug)]
pub enum MigrationsComparison<'a, Migration> {
    /// Some of the migrations are not applied.
    Pending {
        /// How many of the migrations are applied: the first `applied` of
        /// them.
        applied: usize,

        /// The migrations that are not applied, in their order.
        pending: ValidMigrations<NEVec<&'a Migration>>,
    },

    /// Every one of the migrations is applied.
    UpToDate {
        /// How many migrations are applied: all of them.
        applied: NonZeroUsize,
    },
}

/// Error returned by [`validate_migrations`]: the migrations are not in
/// the order of their versions.
#[derive(Debug, thiserror::Error)]
#[error(
    "migration {} is given after migration {}, and its version is not higher",
    .version.to_raw(),
    .previous.to_raw()
)]
pub struct MigrationsOrderError {
    /// The version that is not higher than the one before it.
    pub version: MigrationVersion,

    /// The version before it.
    pub previous: MigrationVersion,
}

/// Error returned by [`compare_migrations`]: the ledger conflicts with the
/// migrations.
#[derive(Debug, thiserror::Error)]
pub enum ConflictError {
    /// A migration is marked as started and not as finished: it is
    /// running, or it failed.
    #[error(
        "migration {} is marked as started and not as finished",
        .version.to_raw()
    )]
    Dirty {
        /// The version of the migration.
        version: MigrationVersion,
    },

    /// The ledger has a migration the migrations do not.
    #[error(
        "the database has migration {} applied, which this build does not have",
        .version.to_raw()
    )]
    UnknownApplied {
        /// The version of the migration.
        version: MigrationVersion,
    },

    /// A migration was applied at another revision than the migration of
    /// that version has.
    #[error(
        "migration {} was applied at revision {applied} and this build has revision {expected}",
        .version.to_raw()
    )]
    RevisionMismatch {
        /// The version of the migration.
        version: MigrationVersion,

        /// The revision the ledger has.
        applied: String,

        /// The revision the migration has.
        expected: String,
    },

    /// A migration is applied while one before it is not.
    #[error(
        "migration {} is applied while the earlier migration {} is not",
        .applied.to_raw(),
        .pending.to_raw()
    )]
    AppliedOutOfOrder {
        /// The version of the migration that is not applied.
        pending: MigrationVersion,

        /// The version of the applied migration after it.
        applied: MigrationVersion,
    },
}

/// Check that each of `migrations` has a higher version than the one
/// before it, and give them back as valid ones.
pub fn validate_migrations<'a, Migrations, Migration>(
    migrations: Migrations,
) -> Result<ValidMigrations<Migrations>, MigrationsOrderError>
where
    Migrations: nonempty_collections::IntoNonEmptyIterator<Item = &'a Migration>,
    Migrations: Copy,
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
    Migration: 'a,
{
    let mut previous: Option<MigrationVersion> = None;

    for migration in migrations {
        let version = migration.migration_metadata().version;

        if let Some(previous) = previous
            && version <= previous
        {
            return Err(MigrationsOrderError { version, previous });
        }

        previous = Some(version);
    }

    Ok(ValidMigrations { migrations })
}

/// Compare `entries`, the entries of a migrations ledger in any order,
/// with `migrations`.
///
/// Of several conflicts the one reported is, in this order: the lowest
/// started migration, the lowest migration `migrations` do not have, then
/// the first conflict met going through `migrations`.
pub fn compare_migrations<'a, Migrations, Migration>(
    entries: &[migrations_ledger::Entry],
    migrations: ValidMigrations<Migrations>,
) -> Result<MigrationsComparison<'a, Migration>, ConflictError>
where
    Migrations: nonempty_collections::IntoNonEmptyIterator<Item = &'a Migration>,
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
    Migration: 'a,
{
    let migrations = migrations.into_references().into_migrations();

    let entries_by_version: BTreeMap<MigrationVersion, &migrations_ledger::Entry> =
        entries.iter().map(|entry| (entry.version, entry)).collect();

    for (version, entry) in &entries_by_version {
        match entry.state {
            migrations_ledger::EntryState::Started => {
                return Err(ConflictError::Dirty { version: *version });
            }
            migrations_ledger::EntryState::Finished => {}
        }
    }

    let known_versions: BTreeSet<MigrationVersion> = migrations
        .iter()
        .map(|migration| migration.migration_metadata().version)
        .collect();

    for version in entries_by_version.keys() {
        if !known_versions.contains(version) {
            return Err(ConflictError::UnknownApplied { version: *version });
        }
    }

    let total = migrations.len();
    let mut applied = 0;
    let mut pending: Vec<&'a Migration> = Vec::new();

    for migration in migrations {
        let metadata = migration.migration_metadata();

        let Some(entry) = entries_by_version.get(&metadata.version) else {
            pending.push(migration);

            continue;
        };

        if &entry.revision != metadata.revision {
            return Err(ConflictError::RevisionMismatch {
                version: metadata.version,
                applied: entry.revision.as_raw().to_owned(),
                expected: metadata.revision.as_raw().to_owned(),
            });
        }

        if let Some(first_pending) = pending.first() {
            return Err(ConflictError::AppliedOutOfOrder {
                pending: first_pending.migration_metadata().version,
                applied: metadata.version,
            });
        }

        applied += 1;
    }

    let Some(pending) = NEVec::try_from_vec(pending) else {
        // No migration is without an entry, so every one of them was
        // counted as applied.
        return Ok(MigrationsComparison::UpToDate { applied: total });
    };

    Ok(MigrationsComparison::Pending {
        applied,
        pending: ValidMigrations {
            migrations: pending,
        },
    })
}

#[cfg(test)]
mod tests;
