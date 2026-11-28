//! Tests of the status flow, over a mocked migrator.

use nonempty_collections::nev;
use waymark_migrations_engine_assertion::Outcome;
use waymark_migrations_engine_migrator::MigrationsLedger;

use super::{Error, MigrationsStatus, migrations_status};
use crate::migrations_comparison::{ConflictError, MigrationsComparison};
use crate::test_helpers::{
    TestAssertion, TestConnection, TestLedger, TestMigration, TestMigrator, TestMigratorError,
    ledger_entries, ledger_of_finished, revision_of, valid_migrations,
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
async fn status_is_the_comparison_of_the_ledger_read_with_the_migrations() {
    let mut connection = connection_reading(|| ledger_of_finished(&[1]));
    let migrations = nev![TestMigration::untouched(1), TestMigration::untouched(2)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    let Ok(MigrationsStatus::SetUp(MigrationsComparison::Pending { applied, pending })) = status
    else {
        panic!("the ledger compares with the migrations, and one of them is pending");
    };
    assert_eq!(applied, 1);
    assert_eq!(pending.migrations().first().version.to_raw(), 2);
}

#[tokio::test]
async fn status_of_a_database_with_no_ledger_is_not_set_up() {
    let mut connection = connection_reading(|| MigrationsLedger::NotSetUp);
    let migrations = nev![TestMigration::untouched(1)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(status, Ok(MigrationsStatus::NotSetUp { .. })));
}

#[tokio::test]
async fn status_of_a_ledger_with_a_started_entry_is_a_dirty_conflict() {
    let mut connection = connection_reading(|| {
        MigrationsLedger::SetUp(ledger_entries(vec![
            waymark_migrations_engine_migrator::migrations_ledger::MigrationLedgerEntry {
                version: waymark_migrations_engine_migration::MigrationVersion::from_raw(1),
                revision: revision_of(1),
                state: waymark_migrations_engine_migrator::migrations_ledger::EntryState::Started,
            },
        ]))
    });
    let migrations = nev![TestMigration::untouched(1)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(
        status,
        Err(Error::Conflict(ConflictError::Dirty { version })) if version.to_raw() == 1
    ));
}

#[tokio::test]
async fn status_of_a_conflicting_ledger_is_a_conflict_error() {
    let mut connection = connection_reading(|| ledger_of_finished(&[1, 5]));
    let migrations = nev![TestMigration::untouched(1)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(
        status,
        Err(Error::Conflict(ConflictError::UnknownApplied { .. }))
    ));
}

#[tokio::test]
async fn status_migrator_error_is_a_read_ledger_error() {
    let mut connection = TestConnection::untouched();
    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(|| Err(TestMigratorError));
    let migrations = nev![TestMigration::untouched(1)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(status, Err(Error::ReadLedger(TestMigratorError))));
}

#[tokio::test]
async fn status_checks_the_assertions_before_it_reads_the_ledger() {
    let mut connection = TestConnection::untouched();
    let read = std::sync::Arc::clone(&connection.events);
    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(move || {
            read.push("read ledger");

            Ok(ledger_of_finished(&[1]))
        });
    let assertion = TestAssertion::checked_once("the database is ours", || Ok(Outcome::Holds));
    let migrations = nev![TestMigration::untouched(1)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &assertion,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(status, Ok(MigrationsStatus::SetUp(_))));
    assert_eq!(
        connection.events.so_far(),
        ["check the database is ours", "read ledger"]
    );
}

#[tokio::test]
async fn status_of_a_database_that_does_not_meet_an_assertion_reads_nothing() {
    // No read is expected: the mock fails the test on any call.
    let mut connection = TestConnection::untouched();
    let assertion = TestAssertion::checked_once("the database is ours", || {
        TestAssertion::violated("the database is theirs")
    });
    let migrations = nev![TestMigration::untouched(1)];

    let status = migrations_status::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &assertion,
        valid_migrations(&migrations),
    )
    .await;

    assert!(matches!(
        status,
        Err(Error::Assertions(
            crate::migrations_engine_assertions::Error::Violated { .. }
        ))
    ));
}
