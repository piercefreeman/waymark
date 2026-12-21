//! Tests of the run flow, over a mocked migrator and mocked migrations.

use std::sync::Arc;

use nonempty_collections::nev;
use waymark_migrations_engine_migration::MigrationVersion;
use waymark_migrations_engine_migrator::MigrationsLedger;

use super::{Error, Outcome, Params, RunLockTimeout, TransactionMode, run_flow};
use crate::migrations_comparison::ConflictError;
use crate::test_helpers::{
    Events, TestAssertion, TestConnection, TestLedger, TestMigration, TestMigrator,
    TestMigratorError, TestRunLock, ledger_of_finished, valid_migrations,
};

/// The params of a flow with `transaction_mode` that sets no run lock
/// timeout of its own.
fn params(transaction_mode: TransactionMode) -> Params {
    Params {
        transaction_mode,
        run_lock_timeout: RunLockTimeout::NoTimeout,
    }
}

/// Expect the run lock to be taken once, with no timeout, recording
/// `take run lock`.
fn expect_take_run_lock(connection: &mut TestConnection) {
    let events = Arc::clone(&connection.events);

    connection
        .operations
        .expect_take_run_lock()
        .times(1)
        .returning(move || {
            events.push("take run lock");

            Ok(TestRunLock {
                taken_with_timeout: None,
            })
        });
}

/// Expect the run lock that was taken with no timeout to be released
/// once, recording `release run lock`.
fn expect_release_run_lock(connection: &mut TestConnection) {
    let events = Arc::clone(&connection.events);

    connection
        .operations
        .expect_release_run_lock()
        .times(1)
        .withf(|run_lock| run_lock.taken_with_timeout.is_none())
        .returning(move |_| {
            events.push("release run lock");

            Ok(())
        });
}

/// A connection through which the run lock is taken once and released
/// once and the ledger is read once, as `ledger` makes it, with the
/// events recorded through it.
fn connection_reading<Ledger>(ledger: Ledger) -> (TestConnection, Arc<Events>)
where
    Ledger: Fn() -> MigrationsLedger + Send + 'static,
{
    let mut connection = TestConnection::untouched();
    expect_take_run_lock(&mut connection);
    expect_release_run_lock(&mut connection);

    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(move || Ok(ledger()));

    let events = Arc::clone(&connection.events);

    (connection, events)
}

/// [`connection_reading`] a ledger of finished entries of `versions`.
fn connection_with_ledger_of(versions: &'static [u32]) -> (TestConnection, Arc<Events>) {
    connection_reading(move || ledger_of_finished(versions))
}

/// Expect the whole-run transaction to begin once, recording `begin`.
fn expect_begin(connection: &mut TestConnection) {
    let events = Arc::clone(&connection.events);

    connection
        .operations
        .expect_begin_whole_run_transaction()
        .times(1)
        .returning(move || {
            events.push("begin");

            Ok(())
        });
}

/// Expect the whole-run transaction to be committed once, recording
/// `commit`.
fn expect_commit(connection: &mut TestConnection) {
    let events = Arc::clone(&connection.events);

    connection
        .operations
        .expect_commit_whole_run_transaction()
        .times(1)
        .returning(move || {
            events.push("commit");

            Ok(())
        });
}

/// Expect the whole-run transaction to be rolled back once, recording
/// `rollback`.
fn expect_rollback(connection: &mut TestConnection) {
    let events = Arc::clone(&connection.events);

    connection
        .operations
        .expect_rollback_whole_run_transaction()
        .times(1)
        .returning(move || {
            events.push("rollback");

            Ok(())
        });
}

#[tokio::test]
async fn whole_run_applies_the_pending_migrations_in_one_transaction_under_the_run_lock() {
    let (mut connection, events) = connection_with_ledger_of(&[1]);
    expect_begin(&mut connection);
    connection.expect_marks_as_started(2);
    connection.expect_marks_as_finished(2);
    expect_commit(&mut connection);
    let migrations = nev![
        TestMigration::untouched(1),
        TestMigration::succeeding(2),
        TestMigration::succeeding(3),
    ];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    let Ok(Outcome::Applied {
        migrations: applied,
    }) = ran
    else {
        panic!("the flow applies the pending migrations");
    };
    assert_eq!(applied.get(), 2);
    assert_eq!(
        events.so_far(),
        [
            "take run lock",
            "begin",
            "pre-validate 2",
            "mark started 2",
            "run 2",
            "post-validate 2",
            "mark finished 2",
            "pre-validate 3",
            "mark started 3",
            "run 3",
            "post-validate 3",
            "mark finished 3",
            "commit",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn failed_commit_is_reported_and_not_followed_by_a_rollback() {
    let (mut connection, events) = connection_with_ledger_of(&[1]);
    expect_begin(&mut connection);
    connection.expect_marks_as_started(1);
    connection.expect_marks_as_finished(1);
    let commit_events = Arc::clone(&connection.events);
    connection
        .operations
        .expect_commit_whole_run_transaction()
        .times(1)
        .returning(move || {
            commit_events.push("commit");

            Err(TestMigratorError)
        });
    // No rollback is expected: the mock fails the test on one.
    let migrations = nev![TestMigration::untouched(1), TestMigration::succeeding(2)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    assert!(matches!(ran, Err(Error::Commit(TestMigratorError))));
    assert_eq!(
        events.so_far(),
        [
            "take run lock",
            "begin",
            "pre-validate 2",
            "mark started 2",
            "run 2",
            "post-validate 2",
            "mark finished 2",
            "commit",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn flow_with_nothing_pending_writes_nothing() {
    for transaction_mode in [TransactionMode::WholeRun, TransactionMode::Unmanaged] {
        let (mut connection, events) = connection_with_ledger_of(&[1, 2]);
        let migrations = nev![TestMigration::untouched(1), TestMigration::untouched(2),];

        let ran = run_flow::<TestMigrator, TestLedger, _, _>(
            &mut connection,
            &TestAssertion::NONE,
            valid_migrations(&migrations),
            params(transaction_mode),
        )
        .await;

        assert!(matches!(ran, Ok(Outcome::NothingPending)));
        assert_eq!(events.so_far(), ["take run lock", "release run lock"]);
    }
}

#[tokio::test]
async fn flow_on_a_database_not_set_up_creates_the_ledger_and_applies_every_migration() {
    let (mut connection, events) = connection_reading(|| MigrationsLedger::NotSetUp);
    let created = Arc::clone(&events);
    connection
        .operations
        .expect_create_migrations_ledger()
        .times(1)
        .returning(move || {
            created.push("create ledger");

            Ok(())
        });
    connection.expect_marks_as_started(2);
    connection.expect_marks_as_finished(2);
    let migrations = nev![TestMigration::succeeding(1), TestMigration::succeeding(2),];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::Unmanaged),
    )
    .await;

    let Ok(Outcome::Applied {
        migrations: applied,
    }) = ran
    else {
        panic!("the flow applies every migration");
    };
    assert_eq!(applied.get(), 2);
    assert_eq!(
        events.so_far().get(..3),
        Some(
            [
                "take run lock".to_owned(),
                "create ledger".to_owned(),
                "pre-validate 1".to_owned(),
            ]
            .as_slice()
        )
    );
    assert_eq!(
        events.so_far().last().map(String::as_str),
        Some("release run lock")
    );
}

#[tokio::test]
async fn flow_that_cannot_create_the_ledger_applies_nothing() {
    let (mut connection, events) = connection_reading(|| MigrationsLedger::NotSetUp);
    connection
        .operations
        .expect_create_migrations_ledger()
        .times(1)
        .returning(|| Err(TestMigratorError));
    let migrations = nev![TestMigration::untouched(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    let Err(error @ Error::CreateLedger(_)) = ran else {
        panic!("the ledger is not created");
    };
    assert_eq!(
        error.to_string(),
        "creating the migrations ledger: test migrator error"
    );
    assert_eq!(events.so_far(), ["take run lock", "release run lock"]);
}

#[tokio::test]
async fn whole_run_refuses_a_pending_migration_that_cannot_run_inside_a_transaction() {
    let (mut connection, events) = connection_with_ledger_of(&[1]);
    let mut cannot = TestMigration::untouched(3);
    cannot.runs_inside_a_transaction = false;
    let migrations = nev![
        TestMigration::untouched(1),
        TestMigration::untouched(2),
        cannot,
    ];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    // Nothing began and nothing ran, not even the migration before it.
    let Err(Error::TransactionUnsupported { version }) = ran else {
        panic!("the flow is refused");
    };
    assert_eq!(version, MigrationVersion::from_raw(3));
    assert_eq!(events.so_far(), ["take run lock", "release run lock"]);
}

#[tokio::test]
async fn whole_run_does_not_mind_an_applied_migration_that_cannot_run_inside_a_transaction() {
    let (mut connection, events) = connection_with_ledger_of(&[1]);
    expect_begin(&mut connection);
    connection.expect_marks_as_started(1);
    connection.expect_marks_as_finished(1);
    expect_commit(&mut connection);
    let mut applied_already = TestMigration::untouched(1);
    applied_already.runs_inside_a_transaction = false;
    let migrations = nev![applied_already, TestMigration::succeeding(2)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    assert!(matches!(ran, Ok(Outcome::Applied { .. })));
    assert_eq!(events.so_far().get(1).map(String::as_str), Some("begin"));
}

#[tokio::test]
async fn whole_run_rolls_back_when_a_migration_fails() {
    let (mut connection, events) = connection_with_ledger_of(&[]);
    expect_begin(&mut connection);
    connection.expect_marks_as_started(2);
    connection.expect_marks_as_finished(1);
    expect_rollback(&mut connection);
    let migrations = nev![
        TestMigration::succeeding(1),
        TestMigration::failing_its_run(2),
        TestMigration::untouched(3),
    ];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    let Err(error @ Error::RunMigrations(_)) = ran else {
        panic!("the flow fails at the second migration");
    };
    assert_eq!(
        error.to_string(),
        "running the migrations: running migration 2: test migration error"
    );
    assert_eq!(
        events.so_far(),
        [
            "take run lock",
            "begin",
            "pre-validate 1",
            "mark started 1",
            "run 1",
            "post-validate 1",
            "mark finished 1",
            "pre-validate 2",
            "mark started 2",
            "run 2 fails",
            "rollback",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn whole_run_returns_the_error_that_caused_a_rollback_that_fails_too() {
    let (mut connection, _events) = connection_with_ledger_of(&[]);
    expect_begin(&mut connection);
    connection.expect_marks_as_started(1);
    connection
        .operations
        .expect_rollback_whole_run_transaction()
        .times(1)
        .returning(|| Err(TestMigratorError));
    let migrations = nev![TestMigration::failing_its_run(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    assert!(matches!(ran, Err(Error::RunMigrations(_))));
}

#[tokio::test]
async fn unmanaged_begins_no_transaction() {
    let (mut connection, events) = connection_with_ledger_of(&[1]);
    connection.expect_marks_as_started(2);
    connection.expect_marks_as_finished(2);
    let mut cannot = TestMigration::succeeding(3);
    cannot.runs_inside_a_transaction = false;
    let migrations = nev![
        TestMigration::untouched(1),
        TestMigration::succeeding(2),
        cannot,
    ];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::Unmanaged),
    )
    .await;

    // The migration that cannot run inside a transaction runs like the
    // other.
    let Ok(Outcome::Applied {
        migrations: applied,
    }) = ran
    else {
        panic!("the flow applies the pending migrations");
    };
    assert_eq!(applied.get(), 2);
    assert_eq!(
        events.so_far(),
        [
            "take run lock",
            "pre-validate 2",
            "mark started 2",
            "run 2",
            "post-validate 2",
            "mark finished 2",
            "pre-validate 3",
            "mark started 3",
            "run 3",
            "post-validate 3",
            "mark finished 3",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn unmanaged_releases_the_run_lock_after_a_migration_that_fails() {
    let (mut connection, events) = connection_with_ledger_of(&[]);
    connection.expect_marks_as_started(1);
    let migrations = nev![
        TestMigration::failing_its_run(1),
        TestMigration::untouched(2),
    ];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::Unmanaged),
    )
    .await;

    assert!(matches!(ran, Err(Error::RunMigrations(_))));
    assert_eq!(
        events.so_far(),
        [
            "take run lock",
            "pre-validate 1",
            "mark started 1",
            "run 1 fails",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn flow_on_a_conflicting_ledger_is_refused() {
    let (mut connection, events) = connection_with_ledger_of(&[1, 9]);
    let migrations = nev![TestMigration::untouched(1), TestMigration::untouched(2),];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    assert!(matches!(
        ran,
        Err(Error::Conflict(ConflictError::UnknownApplied { .. }))
    ));
    assert_eq!(events.so_far(), ["take run lock", "release run lock"]);
}

#[tokio::test]
async fn flow_on_a_database_that_does_not_meet_an_assertion_reads_and_applies_nothing() {
    // No read is expected: the mock fails the test on any call but the
    // two of the run lock.
    let mut connection = TestConnection::untouched();
    expect_take_run_lock(&mut connection);
    expect_release_run_lock(&mut connection);
    let assertion = TestAssertion::checked_once("the database is ours", || {
        TestAssertion::violated("the database is theirs")
    });
    let migrations = nev![TestMigration::untouched(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &assertion,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    let Err(error @ Error::Assertions(_)) = ran else {
        panic!("the flow is refused");
    };
    assert_eq!(
        error.to_string(),
        "migrations engine assertions: the database does not meet the assertion test assertion: \
         the database is theirs"
    );
    assert_eq!(
        connection.events.so_far(),
        [
            "take run lock",
            "check the database is ours",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn flow_that_cannot_take_the_run_lock_does_nothing() {
    // Nothing but the take is expected: the mock fails the test on any
    // other call, the release included.
    let mut connection = TestConnection::untouched();
    connection
        .operations
        .expect_take_run_lock()
        .times(1)
        .returning(|| Err(TestMigratorError));
    let migrations = nev![TestMigration::untouched(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    let Err(error @ Error::TakeRunLock(_)) = ran else {
        panic!("the run lock is not taken");
    };
    assert_eq!(
        error.to_string(),
        "taking the run lock: test migrator error"
    );
}

#[tokio::test]
async fn flow_whose_run_lock_is_not_released_after_it_applied_is_an_error() {
    let mut connection = TestConnection::untouched();
    expect_take_run_lock(&mut connection);
    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(|| Ok(ledger_of_finished(&[])));
    connection.expect_marks_as_started(1);
    connection.expect_marks_as_finished(1);
    connection
        .operations
        .expect_release_run_lock()
        .times(1)
        .returning(|_| Err(TestMigratorError));
    let migrations = nev![TestMigration::succeeding(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::Unmanaged),
    )
    .await;

    let Err(error @ Error::ReleaseRunLock(_)) = ran else {
        panic!("the release fails");
    };
    assert_eq!(
        error.to_string(),
        "releasing the run lock: test migrator error"
    );
}

#[tokio::test]
async fn flow_returns_the_error_before_a_release_of_the_run_lock_that_fails_too() {
    let mut connection = TestConnection::untouched();
    expect_take_run_lock(&mut connection);
    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(|| Ok(ledger_of_finished(&[1, 9])));
    connection
        .operations
        .expect_release_run_lock()
        .times(1)
        .returning(|_| Err(TestMigratorError));
    let migrations = nev![TestMigration::untouched(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    assert!(matches!(ran, Err(Error::Conflict(_))));
}

/// Expect the ledger to be created once, recording `create ledger`.
fn expect_create_ledger(connection: &mut TestConnection) {
    let events = Arc::clone(&connection.events);

    connection
        .operations
        .expect_create_migrations_ledger()
        .times(1)
        .returning(move || {
            events.push("create ledger");

            Ok(())
        });
}

#[tokio::test]
async fn whole_run_on_a_database_not_set_up_refuses_before_creating_the_ledger() {
    // No creation is expected: the mock fails the test on one.
    let (mut connection, events) = connection_reading(|| MigrationsLedger::NotSetUp);
    let mut cannot = TestMigration::untouched(2);
    cannot.runs_inside_a_transaction = false;
    let migrations = nev![TestMigration::untouched(1), cannot];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    let Err(Error::TransactionUnsupported { version }) = ran else {
        panic!("the flow is refused");
    };
    assert_eq!(version, MigrationVersion::from_raw(2));
    assert_eq!(events.so_far(), ["take run lock", "release run lock"]);
}

#[tokio::test]
async fn whole_run_that_rolls_back_on_a_database_not_set_up_leaves_the_created_ledger() {
    let (mut connection, events) = connection_reading(|| MigrationsLedger::NotSetUp);
    expect_create_ledger(&mut connection);
    expect_begin(&mut connection);
    connection.expect_marks_as_started(1);
    expect_rollback(&mut connection);
    let migrations = nev![TestMigration::failing_its_run(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        params(TransactionMode::WholeRun),
    )
    .await;

    assert!(matches!(ran, Err(Error::RunMigrations(_))));
    // The creation came before the transaction began: the rollback does
    // not undo it.
    assert_eq!(
        events.so_far(),
        [
            "take run lock",
            "create ledger",
            "begin",
            "pre-validate 1",
            "mark started 1",
            "run 1 fails",
            "rollback",
            "release run lock",
        ]
    );
}

#[tokio::test]
async fn flow_with_a_run_lock_timeout_takes_the_lock_with_it_and_releases_what_it_took() {
    let timeout = std::time::Duration::from_secs(5);
    let mut connection = TestConnection::untouched();
    connection
        .operations
        .expect_take_run_lock_with_timeout()
        .times(1)
        .withf(move |given| *given == timeout)
        .returning(|given| {
            Ok(TestRunLock {
                taken_with_timeout: Some(given),
            })
        });
    connection
        .operations
        .expect_read_migrations_ledger()
        .times(1)
        .returning(|| Ok(ledger_of_finished(&[1])));
    connection
        .operations
        .expect_release_run_lock()
        .times(1)
        .withf(move |run_lock| run_lock.taken_with_timeout == Some(timeout))
        .returning(|_| Ok(()));
    let migrations = nev![TestMigration::untouched(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        Params {
            transaction_mode: TransactionMode::WholeRun,
            run_lock_timeout: RunLockTimeout::Set(timeout),
        },
    )
    .await;

    assert!(matches!(ran, Ok(Outcome::NothingPending)));
}

#[tokio::test]
async fn flow_that_cannot_take_the_run_lock_within_its_timeout_does_nothing() {
    let mut connection = TestConnection::untouched();
    connection
        .operations
        .expect_take_run_lock_with_timeout()
        .times(1)
        .returning(|_| Err(TestMigratorError));
    let migrations = nev![TestMigration::untouched(1)];

    let ran = run_flow::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        &TestAssertion::NONE,
        valid_migrations(&migrations),
        Params {
            transaction_mode: TransactionMode::WholeRun,
            run_lock_timeout: RunLockTimeout::Set(std::time::Duration::from_millis(1)),
        },
    )
    .await;

    let Err(error @ Error::TakeRunLockWithTimeout(_)) = ran else {
        panic!("the lock is not taken");
    };
    assert_eq!(
        error.to_string(),
        "taking the run lock within its timeout: test migrator error"
    );
}
