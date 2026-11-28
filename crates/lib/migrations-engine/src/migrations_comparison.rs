//! The comparison of the entries of a migrations ledger with migrations.

use std::num::NonZeroUsize;

use nonempty_collections::NESlice;
use waymark_migrations_engine_migration::{MigrationMetadata, MigrationVersion};
use waymark_migrations_engine_migrator::migrations_ledger::{self, MigrationLedgerEntry};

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

/// How the entries of a migrations ledger stand against migrations they
/// do not conflict with.
#[derive(Debug)]
pub enum MigrationsComparison<'a, Migration> {
    /// Some of the migrations are not applied.
    Pending {
        /// How many of the migrations are applied: the first `applied` of
        /// them.
        applied: usize,

        /// The migrations that are not applied, in their order: the ones
        /// after the first `applied`.
        pending: ValidMigrations<NESlice<'a, Migration>>,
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
pub fn validate_migrations<Migration>(
    migrations: NESlice<'_, Migration>,
) -> Result<ValidMigrations<NESlice<'_, Migration>>, MigrationsOrderError>
where
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
{
    let mut previous: Option<MigrationVersion> = None;

    for migration in migrations.iter() {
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

/// Compare `entries`, the entries of a migrations ledger, with
/// `migrations`. Both are in the order of their versions, so the
/// comparison goes through each of them side by side, with no lookup: in
/// time linear in their counts, and in no memory of its own.
///
/// Of several conflicts the one reported is, in this order: the lowest
/// started migration, the lowest migration `migrations` do not have, then
/// the first conflict met going through `migrations`.
pub fn compare_migrations<'a, Migration>(
    entries: &waymark_ordered::Ordered<Vec<MigrationLedgerEntry>, MigrationVersion>,
    migrations: ValidMigrations<NESlice<'a, Migration>>,
) -> Result<MigrationsComparison<'a, Migration>, ConflictError>
where
    Migration: waymark_migrations_engine_migration::HasMigrationMetadata,
{
    let total = migrations.migrations.len();
    let migrations: &'a [Migration] = migrations.migrations.into_iter().as_slice();
    let entries: &[MigrationLedgerEntry] = entries.collection();

    // The entries are in the order of their versions: the first started
    // one is the lowest.
    let started = entries
        .iter()
        .find(|entry| matches!(entry.state, migrations_ledger::EntryState::Started));

    if let Some(entry) = started {
        return Err(ConflictError::Dirty {
            version: entry.version,
        });
    }

    // The migrations not gone past yet: each entry's version is looked for
    // from where the one before it was found.
    let mut not_gone_past = migrations;

    for entry in entries {
        while let [migration, after_it @ ..] = not_gone_past
            && migration.migration_metadata().version < entry.version
        {
            not_gone_past = after_it;
        }

        let known = matches!(
            not_gone_past,
            [migration, ..] if migration.migration_metadata().version == entry.version
        );

        if !known {
            return Err(ConflictError::UnknownApplied {
                version: entry.version,
            });
        }
    }

    // Every entry is of one of the migrations now. The migrations not
    // counted as applied yet: the count takes them off the front one by
    // one, with the entries, up to the first one with no entry.
    let mut pending = migrations;
    let mut entries_left = entries;
    let mut applied = 0;

    while let ([migration, migrations_after_it @ ..], [entry, entries_after_it @ ..]) =
        (pending, entries_left)
    {
        let metadata = migration.migration_metadata();

        if entry.version != metadata.version {
            break;
        }

        check_revision(entry, &metadata)?;

        applied += 1;
        pending = migrations_after_it;
        entries_left = entries_after_it;
    }

    // An entry left is of a migration after the first pending one: the
    // first entry left is of the first applied migration after it.
    if let ([first_pending, after_it @ ..], [entry, ..]) = (pending, entries_left) {
        let Some(metadata) = after_it
            .iter()
            .map(|migration| migration.migration_metadata())
            .find(|metadata| metadata.version == entry.version)
        else {
            // Not after the first pending migration, and not before it:
            // none of the migrations is of this entry's version.
            return Err(ConflictError::UnknownApplied {
                version: entry.version,
            });
        };

        check_revision(entry, &metadata)?;

        return Err(ConflictError::AppliedOutOfOrder {
            pending: first_pending.migration_metadata().version,
            applied: metadata.version,
        });
    }

    let Some(pending) = NESlice::try_from_slice(pending) else {
        // Every one of the migrations was counted as applied.
        return Ok(MigrationsComparison::UpToDate { applied: total });
    };

    // What is left of valid migrations with the first of them taken off is
    // in the order of its versions too.
    Ok(MigrationsComparison::Pending {
        applied,
        pending: ValidMigrations {
            migrations: pending,
        },
    })
}

/// Check that `entry` has the revision the migration of `metadata` has.
fn check_revision(
    entry: &MigrationLedgerEntry,
    metadata: &MigrationMetadata<'_>,
) -> Result<(), ConflictError> {
    if &entry.revision != metadata.revision {
        return Err(ConflictError::RevisionMismatch {
            version: metadata.version,
            applied: entry.revision.as_raw().to_owned(),
            expected: metadata.revision.as_raw().to_owned(),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests;
