//! Tests of the check flow, over a mocked migrator.

use nonempty_collections::nev;
use waymark_migrations_engine_migration::MigrationVersion;
use waymark_migrations_engine_migrator::{MigrationsLedger, migrations_ledger};

use super::{Error, check_migrations};
use crate::test_helpers::{
    TestAssertion, TestConnection, TestLedger, TestMigration, TestMigrator, ledger_entries,
    ledger_of_finished, revision_of, valid_migrations,
};

/// A connection through which the ledger is read once, as `ledger` makes
/// it, and nothing else is done: no run lock is taken.
fn connection_reading<Ledger>(ledger: Ledger) -> TestConnection
where
    Ledger: Fn() -> MigrationsLedger + Send + 'static,
{
    let mut connection = TestConnection::untouched();

    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(move || Ok(ledger()));

    connection
}

#[tokio::test]
async fn check_passes_when_every_migration_is_applied() {
    let mut connection = connection_reading(|| ledger_of_finished(&[1, 2]));
    let migrations = nev![TestMigration::untouched(1), TestMigration::untouched(2)];

    let checked = check_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    assert!(checked.is_ok());
}

#[tokio::test]
async fn check_of_a_database_not_set_up_says_so() {
    let mut connection = connection_reading(|| MigrationsLedger::NotSetUp);
    let migrations = nev![TestMigration::untouched(1)];

    let checked = check_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(checked, Err(Error::NotSetUp)));
}

#[tokio::test]
async fn check_with_a_migration_not_applied_is_pending_at_the_first_one() {
    let mut connection = connection_reading(|| ledger_of_finished(&[1]));
    let migrations = nev![
        TestMigration::untouched(1),
        TestMigration::untouched(2),
        TestMigration::untouched(3),
    ];

    let checked = check_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    let Err(Error::Pending { version }) = checked else {
        panic!("a migration is pending");
    };
    assert_eq!(version, MigrationVersion::from_raw(2));
}

#[tokio::test]
async fn check_of_a_conflicting_ledger_is_a_status_error() {
    let mut connection = connection_reading(|| ledger_of_finished(&[1, 2]));
    let migrations = nev![TestMigration::untouched(1)];

    let checked = check_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    let Err(error @ Error::Status(_)) = checked else {
        panic!("the ledger conflicts with the migrations");
    };
    assert_eq!(
        error.to_string(),
        "migrations status: migrations ledger: the database has migration 2 applied, which this \
         build does not have"
    );
}

#[tokio::test]
async fn check_while_a_migration_is_marked_as_started_says_so() {
    let mut connection = connection_reading(|| {
        MigrationsLedger::SetUp(ledger_entries(vec![
            migrations_ledger::MigrationLedgerEntry {
                version: MigrationVersion::from_raw(1),
                revision: revision_of(1),
                state: migrations_ledger::EntryState::Started,
            },
        ]))
    });
    let migrations = nev![TestMigration::untouched(1)];

    let checked = check_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    let Err(error @ Error::Status(_)) = checked else {
        panic!("the check does not pass");
    };
    assert_eq!(
        error.to_string(),
        "migrations status: migrations ledger: migration 1 is marked as started and not as \
         finished"
    );
}

#[test]
fn check_refusals_say_what_is_missing() {
    let not_set_up: Error<core::convert::Infallible, core::convert::Infallible> = Error::NotSetUp;
    let pending: Error<core::convert::Infallible, core::convert::Infallible> = Error::Pending {
        version: MigrationVersion::from_raw(12),
    };

    assert_eq!(
        not_set_up.to_string(),
        "the migrations engine is not set up in the database: it has no ledger"
    );
    assert_eq!(pending.to_string(), "migration 12 is not applied yet");
}
