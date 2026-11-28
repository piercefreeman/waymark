//! Tests of the running of migrations, over a mocked migrator and mocked
//! migrations.

use nonempty_collections::nev;

use super::{Error, run_migrations};
use crate::test_helpers::{
    MockMigrationOperations, TestConnection, TestLedger, TestMigration, TestMigrationError,
    TestMigrator, TestMigratorError, valid_migrations,
};

#[tokio::test]
async fn migrations_are_run_in_their_order_each_marked_as_started_and_as_finished() {
    let mut connection = TestConnection::untouched();
    connection.expect_marks_as_started(2);
    connection.expect_marks_as_finished(2);
    let migrations = nev![TestMigration::succeeding(2), TestMigration::succeeding(3)];

    let ran = run_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        valid_migrations(&migrations),
    )
    .await;

    assert!(ran.is_ok());
    assert_eq!(
        connection.events.so_far(),
        [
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
        ]
    );
}

#[tokio::test]
async fn migration_that_fails_stays_marked_as_started_and_the_ones_after_it_are_not_touched() {
    let mut connection = TestConnection::untouched();
    connection.expect_marks_as_started(2);
    connection.expect_marks_as_finished(1);
    let migrations = nev![
        TestMigration::succeeding(1),
        TestMigration::failing_its_run(2),
        TestMigration::untouched(3),
    ];

    let ran = run_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        valid_migrations(&migrations),
    )
    .await;

    let Err(error @ Error::Run { .. }) = ran else {
        panic!("the run fails at the second migration");
    };
    assert_eq!(
        error.to_string(),
        "running migration 2: test migration error"
    );
    assert_eq!(
        connection.events.so_far(),
        [
            "pre-validate 1",
            "mark started 1",
            "run 1",
            "post-validate 1",
            "mark finished 1",
            "pre-validate 2",
            "mark started 2",
            "run 2 fails",
        ]
    );
}

#[tokio::test]
async fn migration_whose_pre_validation_fails_is_not_marked() {
    let mut connection = TestConnection::untouched();
    let mut operations = MockMigrationOperations::new();
    operations
        .expect_pre_validate_migration()
        .times(1)
        .returning(|_| Err(TestMigrationError));
    let migrations = nev![TestMigration::new(1, operations)];

    let ran = run_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        valid_migrations(&migrations),
    )
    .await;

    let Err(error @ Error::PreValidate { .. }) = ran else {
        panic!("the pre-validation fails");
    };
    assert_eq!(
        error.to_string(),
        "pre-validating migration 1: test migration error"
    );
    assert!(connection.events.so_far().is_empty());
}

#[tokio::test]
async fn migration_that_cannot_be_marked_as_started_does_not_run() {
    let mut connection = TestConnection::untouched();
    connection
        .operations
        .expect_mark_migration_started()
        .times(1)
        .returning(|_, _, _, _| Err(TestMigratorError));
    let mut operations = MockMigrationOperations::new();
    operations
        .expect_pre_validate_migration()
        .times(1)
        .returning(|_| Ok(()));
    let migrations = nev![TestMigration::new(1, operations)];

    let ran = run_migrations::<TestMigrator, TestLedger, _, _>(
        &mut connection,
        valid_migrations(&migrations),
    )
    .await;

    let Err(error @ Error::MarkStarted { .. }) = ran else {
        panic!("the marking fails");
    };
    assert_eq!(
        error.to_string(),
        "marking migration 1 as started: test migrator error"
    );
}
