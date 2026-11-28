//! Tests of the engine's conversions to the migrations interface.

use nonempty_collections::{NEVec, nev};

use super::PendingMigration;
use crate::MigrationsComparison;
use crate::migrations_comparison::compare_migrations;
use crate::test_helpers::{TestMigration, entries_of_finished, valid_migrations};

fn versions(pending: &NEVec<PendingMigration>) -> Vec<u32> {
    pending
        .iter()
        .map(|migration| migration.version.to_raw())
        .collect()
}

#[test]
fn a_database_not_set_up_lists_every_migration_as_pending() {
    let migrations = nev![TestMigration::untouched(1), TestMigration::untouched(2)];

    let status = crate::MigrationsStatus::NotSetUp {
        pending: valid_migrations(&migrations),
    };
    let status = waymark_migrations_interface::MigrationsStatus::from(status);

    let waymark_migrations_interface::MigrationsStatus::NotSetUp { pending } = status else {
        panic!("not set up stays not set up");
    };
    assert_eq!(versions(&pending), [1, 2]);
    assert_eq!(pending.first().description, TestMigration::DESCRIPTION);
}

#[test]
fn pending_migrations_keep_the_count_of_the_applied_ones() {
    let migrations = nev![
        TestMigration::untouched(1),
        TestMigration::untouched(2),
        TestMigration::untouched(3),
    ];
    let entries = entries_of_finished(&[1]);
    let comparison =
        compare_migrations(&entries, valid_migrations(&migrations)).expect("no conflict");

    let status = waymark_migrations_interface::MigrationsStatus::from(
        crate::MigrationsStatus::SetUp(comparison),
    );

    let waymark_migrations_interface::MigrationsStatus::Pending { applied, pending } = status
    else {
        panic!("the migrations after the first one are pending");
    };
    assert_eq!(applied, 1);
    assert_eq!(versions(&pending), [2, 3]);
}

#[test]
fn up_to_date_keeps_the_count_of_the_applied_migrations() {
    let migrations = nev![TestMigration::untouched(1), TestMigration::untouched(2)];
    let entries = entries_of_finished(&[1, 2]);
    let comparison =
        compare_migrations(&entries, valid_migrations(&migrations)).expect("no conflict");
    assert!(matches!(comparison, MigrationsComparison::UpToDate { .. }));

    let status = waymark_migrations_interface::MigrationsStatus::from(
        crate::MigrationsStatus::SetUp(comparison),
    );

    let waymark_migrations_interface::MigrationsStatus::UpToDate { applied } = status else {
        panic!("every migration is applied");
    };
    assert_eq!(applied.get(), 2);
}

#[test]
fn outcomes_keep_their_meaning() {
    let nothing =
        waymark_migrations_interface::Outcome::from(crate::run_flow::Outcome::NothingPending);
    assert!(matches!(
        nothing,
        waymark_migrations_interface::Outcome::NothingPending
    ));

    let applied = waymark_migrations_interface::Outcome::from(crate::run_flow::Outcome::Applied {
        migrations: std::num::NonZeroUsize::MIN,
    });
    assert!(matches!(
        applied,
        waymark_migrations_interface::Outcome::Applied { migrations } if migrations.get() == 1
    ));
}
