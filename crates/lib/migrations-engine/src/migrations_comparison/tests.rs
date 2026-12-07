//! Tests of the comparison of the entries of a migrations ledger with
//! migrations.

use nonempty_collections::NEVec;
use waymark_migrations_engine_migration::{MigrationRevision, MigrationVersion};
use waymark_migrations_engine_migrator::migrations_ledger;

use super::{
    ConflictError, MigrationsComparison, MigrationsOrderError, compare_migrations,
    validate_migrations,
};
use crate::test_helpers::{
    TestMigration, entries_of_finished, ledger_entries, revision_of, valid_migrations,
};

/// Test migrations of `first` and then of `rest`, none of whose
/// operations is expected to be called.
fn migrations(first: u32, rest: &[u32]) -> NEVec<TestMigration> {
    let mut migrations = NEVec::new(TestMigration::untouched(first));

    for version in rest {
        migrations.push(TestMigration::untouched(*version));
    }

    migrations
}

/// How many migrations `comparison` has as applied.
fn applied_count(comparison: &MigrationsComparison<'_, TestMigration>) -> usize {
    match comparison {
        MigrationsComparison::Pending { applied, .. } => *applied,
        MigrationsComparison::UpToDate { applied } => applied.get(),
    }
}

/// The versions of the migrations `comparison` has as pending.
fn pending_versions(comparison: &MigrationsComparison<'_, TestMigration>) -> Vec<u32> {
    match comparison {
        MigrationsComparison::UpToDate { .. } => Vec::new(),
        MigrationsComparison::Pending { pending, .. } => pending
            .migrations()
            .iter()
            .map(|migration| migration.version.to_raw())
            .collect(),
    }
}

#[test]
fn valid_migrations_give_the_migrations_back_in_their_order() {
    let migrations = migrations(1, &[2, 10]);

    let valid = valid_migrations(&migrations);

    let versions: Vec<u32> = valid
        .into_migrations()
        .iter()
        .map(|migration| migration.version.to_raw())
        .collect();
    assert_eq!(versions, [1, 2, 10]);
}

#[test]
fn migrations_in_the_order_of_their_versions_are_valid() {
    assert!(validate_migrations(migrations(7, &[]).as_nonempty_slice()).is_ok());
    assert!(validate_migrations(migrations(1, &[2, 10]).as_nonempty_slice()).is_ok());
}

#[test]
fn migrations_with_a_version_twice_are_refused() {
    let migrations = migrations(1, &[2, 2]);

    let refused = validate_migrations(migrations.as_nonempty_slice());

    let Err(MigrationsOrderError { version, previous }) = refused else {
        panic!("the migrations are refused");
    };
    assert_eq!(version, MigrationVersion::from_raw(2));
    assert_eq!(previous, MigrationVersion::from_raw(2));
}

#[test]
fn migrations_with_a_lower_version_after_a_higher_one_are_refused() {
    let migrations = migrations(1, &[3, 2]);

    let refused = validate_migrations(migrations.as_nonempty_slice());

    let Err(error) = refused else {
        panic!("the migrations are refused");
    };
    assert_eq!(error.version, MigrationVersion::from_raw(2));
    assert_eq!(error.previous, MigrationVersion::from_raw(3));
    assert_eq!(
        error.to_string(),
        "migration 2 is given after migration 3, and its version is not higher"
    );
}

#[test]
fn entries_count_the_leading_migrations_they_have_and_leave_the_rest_pending() {
    let migrations = migrations(1, &[2, 3]);

    let none = compare_migrations(&entries_of_finished(&[]), valid_migrations(&migrations))
        .expect("no entries conflict with nothing");
    let some = compare_migrations(&entries_of_finished(&[1, 2]), valid_migrations(&migrations))
        .expect("the entries are of the first migrations");

    assert_eq!(applied_count(&none), 0);
    assert_eq!(pending_versions(&none), [1, 2, 3]);
    assert_eq!(applied_count(&some), 2);
    assert_eq!(pending_versions(&some), [3]);
}

#[test]
fn entries_of_every_migration_leave_nothing_pending() {
    let migrations = migrations(1, &[2, 3]);

    let all = compare_migrations(
        &entries_of_finished(&[1, 2, 3]),
        valid_migrations(&migrations),
    )
    .expect("the entries are of the migrations");

    let MigrationsComparison::UpToDate { applied } = all else {
        panic!("every migration is applied");
    };
    assert_eq!(applied.get(), 3);
}

#[test]
fn started_entry_is_a_dirty_conflict() {
    let entries = ledger_entries(vec![finished(1), started(2)]);

    let migrations = migrations(1, &[2, 3]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    let Err(ConflictError::Dirty { version }) = conflict else {
        panic!("the ledger is dirty");
    };
    assert_eq!(version, MigrationVersion::from_raw(2));
}

#[test]
fn entry_the_migrations_do_not_have_is_an_unknown_applied_conflict() {
    let migrations = migrations(1, &[2]);

    let conflict = compare_migrations(
        &entries_of_finished(&[1, 2, 3]),
        valid_migrations(&migrations),
    );

    let Err(ConflictError::UnknownApplied { version }) = conflict else {
        panic!("the ledger has a migration the migrations do not");
    };
    assert_eq!(version, MigrationVersion::from_raw(3));
}

#[test]
fn entry_with_another_revision_is_a_revision_mismatch_conflict() {
    let entries = ledger_entries(vec![migrations_ledger::MigrationLedgerEntry {
        version: MigrationVersion::from_raw(1),
        revision: MigrationRevision::from_static("another-revision-1"),
        state: migrations_ledger::EntryState::Finished,
    }]);

    let migrations = migrations(1, &[2]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    let Err(ConflictError::RevisionMismatch {
        version,
        applied,
        expected,
    }) = conflict
    else {
        panic!("the revisions differ");
    };
    assert_eq!(version, MigrationVersion::from_raw(1));
    assert_eq!(applied, "another-revision-1");
    assert_eq!(expected, "test-migration-1");
}

#[test]
fn entry_after_a_migration_the_ledger_lacks_is_an_out_of_order_conflict() {
    let migrations = migrations(1, &[2, 3]);

    let conflict = compare_migrations(&entries_of_finished(&[1, 3]), valid_migrations(&migrations));

    let Err(ConflictError::AppliedOutOfOrder { pending, applied }) = conflict else {
        panic!("a migration is applied past one that is not");
    };
    assert_eq!(pending, MigrationVersion::from_raw(2));
    assert_eq!(applied, MigrationVersion::from_raw(3));
}

#[test]
fn started_entry_is_reported_before_an_entry_the_migrations_do_not_have() {
    let entries = ledger_entries(vec![started(2), finished(9)]);

    let migrations = migrations(1, &[2]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    assert!(matches!(conflict, Err(ConflictError::Dirty { .. })));
}

#[test]
fn lowest_started_entry_is_the_one_reported() {
    let entries = ledger_entries(vec![finished(1), started(2), started(3)]);

    let migrations = migrations(1, &[2, 3]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    let Err(ConflictError::Dirty { version }) = conflict else {
        panic!("the ledger is dirty");
    };
    assert_eq!(version, MigrationVersion::from_raw(2));
}

#[test]
fn lowest_entry_the_migrations_do_not_have_is_the_one_reported() {
    let migrations = migrations(2, &[4]);

    let conflict = compare_migrations(
        &entries_of_finished(&[1, 2, 3, 4, 5]),
        valid_migrations(&migrations),
    );

    let Err(ConflictError::UnknownApplied { version }) = conflict else {
        panic!("the ledger has migrations the migrations do not");
    };
    assert_eq!(version, MigrationVersion::from_raw(1));
}

#[test]
fn entry_the_migrations_do_not_have_is_reported_before_a_revision_mismatch() {
    let entries = ledger_entries(vec![
        migrations_ledger::MigrationLedgerEntry {
            version: MigrationVersion::from_raw(1),
            revision: MigrationRevision::from_static("another-revision-1"),
            state: migrations_ledger::EntryState::Finished,
        },
        finished(7),
    ]);

    let migrations = migrations(1, &[2]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    assert!(matches!(
        conflict,
        Err(ConflictError::UnknownApplied { .. })
    ));
}

#[test]
fn revision_of_the_applied_migration_after_a_pending_one_is_checked_before_the_order() {
    let entries = ledger_entries(vec![
        finished(1),
        migrations_ledger::MigrationLedgerEntry {
            version: MigrationVersion::from_raw(3),
            revision: MigrationRevision::from_static("another-revision-3"),
            state: migrations_ledger::EntryState::Finished,
        },
    ]);

    let migrations = migrations(1, &[2, 3]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    assert!(matches!(
        conflict,
        Err(ConflictError::RevisionMismatch { version, .. }) if version.to_raw() == 3
    ));
}

#[test]
fn revision_mismatch_before_a_pending_migration_is_reported_before_the_order() {
    let entries = ledger_entries(vec![
        migrations_ledger::MigrationLedgerEntry {
            version: MigrationVersion::from_raw(1),
            revision: MigrationRevision::from_static("another-revision-1"),
            state: migrations_ledger::EntryState::Finished,
        },
        finished(3),
    ]);

    let migrations = migrations(1, &[2, 3]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    assert!(matches!(
        conflict,
        Err(ConflictError::RevisionMismatch { version, .. }) if version.to_raw() == 1
    ));
}

#[test]
fn revision_mismatch_after_an_out_of_order_entry_is_not_the_one_reported() {
    let entries = ledger_entries(vec![
        finished(1),
        finished(3),
        migrations_ledger::MigrationLedgerEntry {
            version: MigrationVersion::from_raw(4),
            revision: MigrationRevision::from_static("another-revision-4"),
            state: migrations_ledger::EntryState::Finished,
        },
    ]);

    let migrations = migrations(1, &[2, 3, 4]);

    let conflict = compare_migrations(&entries, valid_migrations(&migrations));

    let Err(ConflictError::AppliedOutOfOrder { pending, applied }) = conflict else {
        panic!("a migration is applied past one that is not");
    };
    assert_eq!(pending, MigrationVersion::from_raw(2));
    assert_eq!(applied, MigrationVersion::from_raw(3));
}

#[test]
fn entry_the_migrations_do_not_have_is_reported_before_a_kept_out_of_order_entry() {
    let migrations = migrations(1, &[2, 3]);

    let conflict = compare_migrations(
        &entries_of_finished(&[1, 3, 9]),
        valid_migrations(&migrations),
    );

    let Err(ConflictError::UnknownApplied { version }) = conflict else {
        panic!("the ledger has a migration the migrations do not");
    };
    assert_eq!(version, MigrationVersion::from_raw(9));
}

/// A finished entry of the test migration of `version`.
fn finished(version: u32) -> migrations_ledger::MigrationLedgerEntry {
    migrations_ledger::MigrationLedgerEntry {
        version: MigrationVersion::from_raw(version),
        revision: revision_of(version),
        state: migrations_ledger::EntryState::Finished,
    }
}

/// A started entry of the test migration of `version`.
fn started(version: u32) -> migrations_ledger::MigrationLedgerEntry {
    migrations_ledger::MigrationLedgerEntry {
        version: MigrationVersion::from_raw(version),
        revision: revision_of(version),
        state: migrations_ledger::EntryState::Started,
    }
}

#[test]
fn conflicts_show_the_versions_they_are_about() {
    let version = MigrationVersion::from_raw(4);
    let other = MigrationVersion::from_raw(5);

    assert_eq!(
        ConflictError::Dirty { version }.to_string(),
        "migration 4 is marked as started and not as finished"
    );
    assert_eq!(
        ConflictError::UnknownApplied { version }.to_string(),
        "the database has migration 4 applied, which this build does not have"
    );
    assert_eq!(
        ConflictError::RevisionMismatch {
            version,
            applied: "users-1".to_owned(),
            expected: "users-2".to_owned(),
        }
        .to_string(),
        "migration 4 was applied at revision users-1 and this build has revision users-2"
    );
    assert_eq!(
        ConflictError::AppliedOutOfOrder {
            pending: version,
            applied: other,
        }
        .to_string(),
        "migration 5 is applied while the earlier migration 4 is not"
    );
}
