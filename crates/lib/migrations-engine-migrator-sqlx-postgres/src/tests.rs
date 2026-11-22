//! Tests of the migrator against the local test Postgres, each in a
//! schema of its own.

use waymark_migrations_engine_migration::{MigrationMetadata, MigrationRevision, MigrationVersion};
use waymark_migrations_engine_migrator::{
    BeginWholeRunTransaction as _, CommitWholeRunTransaction as _, CreateMigrationsLedger as _,
    LedgerTable as _, MarkMigrationFinished as _, MarkMigrationStarted as _, MigrationsLedger,
    ReadMigrationsLedger as _, ReleaseRunLock as _, RollbackWholeRunTransaction as _,
    TakeRunLock as _, migrations_ledger,
};

use super::{
    LedgerEntryVersionError, MarkMigrationFinishedError, ReleaseRunLockError, SqlxPostgres,
};

/// The ledger table of the tests.
enum TestLedger {}

impl waymark_migrations_engine_migrator::LedgerTable for TestLedger {
    const NAME: &'static str = "_test_migrations";
}

/// Another ledger table, for the tests that need two.
enum OtherTestLedger {}

impl waymark_migrations_engine_migrator::LedgerTable for OtherTestLedger {
    const NAME: &'static str = "_other_test_migrations";
}

/// The SQLSTATE code of a lock that was not granted within the lock
/// timeout.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// The connect options of the test database, every connection scoped to
/// `schema`.
fn scoped_options(schema: &str) -> sqlx::postgres::PgConnectOptions {
    let options: sqlx::postgres::PgConnectOptions = waymark_support_integration::LOCAL_POSTGRES_DSN
        .expose_secret()
        .parse()
        .expect("parse test DSN");

    options.options([("search_path", schema)])
}

/// Make `schema` afresh, empty.
async fn fresh_schema(schema: &str) {
    let bootstrap = waymark_support_test::postgres_setup().await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
DROP SCHEMA IF EXISTS "{schema}" CASCADE
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("drop leftover test schema");

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
CREATE SCHEMA "{schema}"
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("create test schema");
}

/// A connection of its own, scoped to `schema`.
async fn connection(schema: &str) -> sqlx::PgConnection {
    <sqlx::PgConnection as sqlx::Connection>::connect_with(&scoped_options(schema))
        .await
        .expect("connect to the test schema")
}

/// A connection scoped to `schema`, made afresh and with its ledger
/// created.
async fn connection_with_ledger(schema: &str) -> sqlx::PgConnection {
    fresh_schema(schema).await;

    let mut connection = connection(schema).await;
    SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut connection)
        .await
        .expect("the ledger is created");

    connection
}

/// Drop the test `schema` and everything in it.
async fn drop_schema(schema: &str) {
    let bootstrap = waymark_support_test::postgres_setup().await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
DROP SCHEMA "{schema}" CASCADE
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("drop test schema");
}

/// Whether a table of `table` is there, as `connection` sees it.
async fn table_exists(connection: &mut sqlx::PgConnection, table: &str) -> bool {
    sqlx::query_scalar(
        r#"
SELECT to_regclass($1) IS NOT NULL
        "#,
    )
    .bind(table)
    .fetch_one(connection)
    .await
    .expect("look the table up")
}

/// Give `connection` a lock timeout short enough for a test to see a lock
/// it has to wait for as an error.
async fn set_a_short_lock_timeout(connection: &mut sqlx::PgConnection) {
    sqlx::query(
        r#"
SET lock_timeout = '200ms'
        "#,
    )
    .execute(connection)
    .await
    .expect("set the lock timeout");
}

#[tokio::test]
async fn creation_makes_the_ledger_and_can_be_repeated() {
    let schema = "migrations_engine_migrator_creation";
    fresh_schema(schema).await;
    let mut connection = connection(schema).await;

    assert!(!table_exists(&mut connection, TestLedger::NAME).await);

    SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut connection)
        .await
        .expect("the ledger is created");
    SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut connection)
        .await
        .expect("the ledger is created again");

    assert!(table_exists(&mut connection, TestLedger::NAME).await);

    drop_schema(schema).await;
}

#[tokio::test]
async fn creation_from_two_connections_at_once_succeeds_for_both() {
    let schema = "migrations_engine_migrator_creation_at_once";

    // Unserialised, the second `CREATE TABLE IF NOT EXISTS` of a pair
    // fails on the catalog's unique index; several rounds make the two
    // meet.
    for _ in 0..5 {
        fresh_schema(schema).await;
        let mut one = connection(schema).await;
        let mut other = connection(schema).await;

        let (one_created, other_created) = tokio::join!(
            SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut one),
            SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut other)
        );

        one_created.expect("the first creation succeeds");
        other_created.expect("the second creation succeeds");
    }

    drop_schema(schema).await;
}

#[tokio::test]
async fn ledger_of_a_schema_without_one_reads_as_not_set_up() {
    let schema = "migrations_engine_migrator_no_ledger";
    fresh_schema(schema).await;
    let mut connection = connection(schema).await;

    let ledger = SqlxPostgres::read_migrations_ledger::<TestLedger>(&mut connection)
        .await
        .expect("the ledger is read");

    assert!(matches!(ledger, MigrationsLedger::NotSetUp));

    drop_schema(schema).await;
}

#[tokio::test]
async fn creation_comments_the_table_and_every_column_of_it() {
    let schema = "migrations_engine_migrator_comments";
    let mut connection = connection_with_ledger(schema).await;

    let not_commented: Vec<(String, String)> = sqlx::query_as(
        r#"
SELECT tables.relname::text, columns.attname::text
FROM pg_class AS tables
JOIN pg_attribute AS columns
    ON columns.attrelid = tables.oid
WHERE tables.relnamespace = current_schema()::regnamespace
    AND tables.relname = '_test_migrations'
    AND columns.attnum > 0
    AND NOT columns.attisdropped
    AND col_description(tables.oid, columns.attnum) IS NULL
UNION ALL
SELECT tables.relname::text, ''
FROM pg_class AS tables
WHERE tables.relnamespace = current_schema()::regnamespace
    AND tables.relname = '_test_migrations'
    AND obj_description(tables.oid, 'pg_class') IS NULL
        "#,
    )
    .fetch_all(&mut connection)
    .await
    .expect("read what has no comment");

    let state_comment: Option<String> = sqlx::query_scalar(
        r#"
SELECT col_description('_test_migrations'::regclass, columns.attnum)
FROM pg_attribute AS columns
WHERE columns.attrelid = '_test_migrations'::regclass
    AND columns.attname = 'state'
        "#,
    )
    .fetch_one(&mut connection)
    .await
    .expect("read the comment of the state column");

    assert_eq!(not_commented, []);
    assert_eq!(
        state_comment.as_deref(),
        Some("How far the migration got: 'started' or 'finished'.")
    );

    drop_schema(schema).await;
}

#[tokio::test]
async fn ledger_reads_back_what_was_marked() {
    let schema = "migrations_engine_migrator_ledger";
    let mut connection = connection_with_ledger(schema).await;

    let empty = SqlxPostgres::read_migrations_ledger::<TestLedger>(&mut connection)
        .await
        .expect("the ledger is read");
    let MigrationsLedger::SetUp(entries) = empty else {
        panic!("the ledger is set up");
    };
    assert!(entries.is_empty());

    let first_revision = MigrationRevision::from_static("first-1");
    let second_revision = MigrationRevision::from_static("second-3");

    SqlxPostgres::mark_migration_started::<TestLedger>(
        &mut connection,
        MigrationMetadata {
            version: MigrationVersion::from_raw(1),
            description: "the first one",
            revision: &first_revision,
            source_digest: "sha256:01",
        },
    )
    .await
    .expect("the first migration is marked as started");
    SqlxPostgres::mark_migration_finished::<TestLedger>(
        &mut connection,
        MigrationVersion::from_raw(1),
    )
    .await
    .expect("the first migration is marked as finished");
    SqlxPostgres::mark_migration_started::<TestLedger>(
        &mut connection,
        MigrationMetadata {
            version: MigrationVersion::from_raw(2),
            description: "the second one",
            revision: &second_revision,
            source_digest: "sha256:02",
        },
    )
    .await
    .expect("the second migration is marked as started");

    let MigrationsLedger::SetUp(mut entries) =
        SqlxPostgres::read_migrations_ledger::<TestLedger>(&mut connection)
            .await
            .expect("the ledger is read")
    else {
        panic!("the ledger is set up");
    };
    entries.sort_by_key(|entry| entry.version);

    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].version, MigrationVersion::from_raw(1));
    assert_eq!(entries[0].revision, first_revision);
    assert!(matches!(
        entries[0].state,
        migrations_ledger::EntryState::Finished
    ));
    assert_eq!(entries[1].version, MigrationVersion::from_raw(2));
    assert_eq!(entries[1].revision, second_revision);
    assert!(matches!(
        entries[1].state,
        migrations_ledger::EntryState::Started
    ));

    // What the engine does not read back is stored too.
    let for_people: Vec<(i64, String, String)> = sqlx::query_as(
        r#"
SELECT version, description, applied_source_digest
FROM "_test_migrations"
ORDER BY version
        "#,
    )
    .fetch_all(&mut connection)
    .await
    .expect("read the columns the engine does not read back");
    assert_eq!(
        for_people,
        [
            (1, "the first one".to_owned(), "sha256:01".to_owned()),
            (2, "the second one".to_owned(), "sha256:02".to_owned()),
        ]
    );

    SqlxPostgres::mark_migration_finished::<TestLedger>(
        &mut connection,
        MigrationVersion::from_raw(2),
    )
    .await
    .expect("the second migration is marked as finished");

    let MigrationsLedger::SetUp(entries) =
        SqlxPostgres::read_migrations_ledger::<TestLedger>(&mut connection)
            .await
            .expect("the ledger is read")
    else {
        panic!("the ledger is set up");
    };

    assert!(
        entries
            .iter()
            .all(|entry| matches!(entry.state, migrations_ledger::EntryState::Finished))
    );

    drop_schema(schema).await;
}

#[tokio::test]
async fn marking_as_finished_needs_a_started_entry() {
    let schema = "migrations_engine_migrator_mark_finished";
    let mut connection = connection_with_ledger(schema).await;
    let revision = MigrationRevision::from_static("first-1");

    let no_entry = SqlxPostgres::mark_migration_finished::<TestLedger>(
        &mut connection,
        MigrationVersion::from_raw(1),
    )
    .await;

    SqlxPostgres::mark_migration_started::<TestLedger>(
        &mut connection,
        MigrationMetadata {
            version: MigrationVersion::from_raw(1),
            description: "the first one",
            revision: &revision,
            source_digest: "sha256:01",
        },
    )
    .await
    .expect("the migration is marked as started");
    SqlxPostgres::mark_migration_finished::<TestLedger>(
        &mut connection,
        MigrationVersion::from_raw(1),
    )
    .await
    .expect("the migration is marked as finished");

    let finished_already = SqlxPostgres::mark_migration_finished::<TestLedger>(
        &mut connection,
        MigrationVersion::from_raw(1),
    )
    .await;

    assert!(matches!(
        no_entry,
        Err(MarkMigrationFinishedError::NoStartedEntry { .. })
    ));
    let Err(error @ MarkMigrationFinishedError::NoStartedEntry { .. }) = finished_already else {
        panic!("a finished entry is not a started one");
    };
    assert_eq!(
        error.to_string(),
        "the migrations ledger has no started entry of migration 1"
    );

    drop_schema(schema).await;
}

#[tokio::test]
async fn ledger_entry_no_migration_can_have_is_a_typed_decode_error() {
    let schema = "migrations_engine_migrator_decode";
    let mut connection = connection_with_ledger(schema).await;

    sqlx::query(
        r#"
INSERT INTO "_test_migrations" (version, description, revision, applied_source_digest, state)
VALUES (-1, 'a negative version', 'negative-1', 'sha256:00', 'finished')
        "#,
    )
    .execute(&mut connection)
    .await
    .expect("insert the entry with a negative version");

    let negative_version =
        SqlxPostgres::read_migrations_ledger::<TestLedger>(&mut connection).await;

    let Err(sqlx::Error::Decode(error)) = negative_version else {
        panic!("a negative version does not decode");
    };
    assert!(error.is::<LedgerEntryVersionError>());
    assert_eq!(
        error.to_string(),
        "migrations ledger entry has the version -1, which no migration can have"
    );

    drop_schema(schema).await;
}

#[tokio::test]
async fn whole_run_transaction_keeps_what_is_committed_and_drops_what_is_rolled_back() {
    let schema = "migrations_engine_migrator_transaction";
    let mut connection = connection_with_ledger(schema).await;

    SqlxPostgres::begin_whole_run_transaction(&mut connection)
        .await
        .expect("begin the transaction");
    sqlx::query(
        r#"
CREATE TABLE rolled_back (id INT)
        "#,
    )
    .execute(&mut connection)
    .await
    .expect("create a table inside the transaction");
    SqlxPostgres::rollback_whole_run_transaction(&mut connection)
        .await
        .expect("roll the transaction back");

    assert!(!table_exists(&mut connection, "rolled_back").await);

    SqlxPostgres::begin_whole_run_transaction(&mut connection)
        .await
        .expect("begin the transaction");
    sqlx::query(
        r#"
CREATE TABLE committed (id INT)
        "#,
    )
    .execute(&mut connection)
    .await
    .expect("create a table inside the transaction");
    SqlxPostgres::commit_whole_run_transaction(&mut connection)
        .await
        .expect("commit the transaction");

    assert!(table_exists(&mut connection, "committed").await);

    drop_schema(schema).await;
}

#[tokio::test]
async fn transaction_a_migration_begins_inside_the_whole_run_one_does_not_commit_it() {
    let schema = "migrations_engine_migrator_savepoint";
    let mut connection = connection_with_ledger(schema).await;

    SqlxPostgres::begin_whole_run_transaction(&mut connection)
        .await
        .expect("begin the whole-run transaction");

    // What a migration with a transaction of its own does on the
    // connection.
    let mut inner = sqlx::Connection::begin(&mut connection)
        .await
        .expect("begin a transaction inside the whole-run one");
    sqlx::query(
        r#"
CREATE TABLE inside (id INT)
        "#,
    )
    .execute(&mut *inner)
    .await
    .expect("create a table inside the inner transaction");
    inner.commit().await.expect("commit the inner transaction");

    SqlxPostgres::rollback_whole_run_transaction(&mut connection)
        .await
        .expect("roll the whole-run transaction back");

    assert!(!table_exists(&mut connection, "inside").await);

    drop_schema(schema).await;
}

#[tokio::test]
async fn run_lock_one_session_has_makes_another_wait_until_it_is_released() {
    let schema = "migrations_engine_migrator_run_lock";
    fresh_schema(schema).await;
    let mut one = connection(schema).await;
    let mut other = connection(schema).await;
    set_a_short_lock_timeout(&mut other).await;

    SqlxPostgres::take_run_lock::<TestLedger>(&mut one)
        .await
        .expect("the first session takes the run lock");

    let waited = SqlxPostgres::take_run_lock::<TestLedger>(&mut other).await;

    SqlxPostgres::release_run_lock::<TestLedger>(&mut one)
        .await
        .expect("the first session releases the run lock");

    let taken_after_the_release = SqlxPostgres::take_run_lock::<TestLedger>(&mut other).await;

    let Err(error) = waited else {
        panic!("the second session waits for the run lock");
    };
    assert_eq!(crate::sqlstate(&error).as_deref(), Some(LOCK_NOT_AVAILABLE));
    taken_after_the_release.expect("the second session takes the released run lock");

    SqlxPostgres::release_run_lock::<TestLedger>(&mut other)
        .await
        .expect("the second session releases the run lock");

    drop_schema(schema).await;
}

#[tokio::test]
async fn run_lock_of_one_ledger_does_not_hold_up_another_ledger_or_another_schema() {
    let schema = "migrations_engine_migrator_run_lock_one";
    let other_schema = "migrations_engine_migrator_run_lock_other";
    fresh_schema(schema).await;
    fresh_schema(other_schema).await;
    let mut holder = connection(schema).await;
    let mut same_schema = connection(schema).await;
    let mut another_schema = connection(other_schema).await;
    set_a_short_lock_timeout(&mut same_schema).await;
    set_a_short_lock_timeout(&mut another_schema).await;

    SqlxPostgres::take_run_lock::<TestLedger>(&mut holder)
        .await
        .expect("the run lock is taken");

    SqlxPostgres::take_run_lock::<OtherTestLedger>(&mut same_schema)
        .await
        .expect("the run lock of another ledger in the same schema is free");
    SqlxPostgres::take_run_lock::<TestLedger>(&mut another_schema)
        .await
        .expect("the run lock of the same ledger in another schema is free");

    drop_schema(schema).await;
    drop_schema(other_schema).await;
}

#[tokio::test]
async fn run_lock_does_not_hold_up_the_creation_of_its_ledger() {
    let schema = "migrations_engine_migrator_run_lock_creation";
    fresh_schema(schema).await;
    let mut holder = connection(schema).await;
    let mut creator = connection(schema).await;
    set_a_short_lock_timeout(&mut creator).await;

    SqlxPostgres::take_run_lock::<TestLedger>(&mut holder)
        .await
        .expect("the run lock is taken");

    SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut creator)
        .await
        .expect("another session creates the ledger meanwhile");
    SqlxPostgres::create_migrations_ledger::<TestLedger>(&mut holder)
        .await
        .expect("the session with the run lock creates the ledger too");

    drop_schema(schema).await;
}

#[tokio::test]
async fn releasing_a_run_lock_the_session_does_not_have_is_an_error() {
    let schema = "migrations_engine_migrator_run_lock_not_held";
    fresh_schema(schema).await;
    let mut connection = connection(schema).await;

    let released = SqlxPostgres::release_run_lock::<TestLedger>(&mut connection).await;

    let Err(error @ ReleaseRunLockError::NotHeld) = released else {
        panic!("there is no run lock to release");
    };
    assert_eq!(error.to_string(), "the session does not have the run lock");

    drop_schema(schema).await;
}

#[tokio::test]
async fn sqlx_migrations_ledger_absent_holds_until_the_ledger_is_there() {
    use waymark_migrations_engine_assertion::Assertion as _;
    use waymark_migrations_engine_assertion::Outcome;

    let schema = "migrations_engine_migrator_sqlx_ledger_absent";
    fresh_schema(schema).await;
    let mut connection = connection(schema).await;

    let without_the_ledger = crate::SqlxMigrationsLedgerAbsentAssertion
        .check(&mut connection)
        .await
        .expect("the assertion is checked");

    sqlx::query(
        r#"
CREATE TABLE _sqlx_migrations (version BIGINT PRIMARY KEY)
        "#,
    )
    .execute(&mut connection)
    .await
    .expect("create a ledger as the SQLx migrator has");

    let with_the_ledger = crate::SqlxMigrationsLedgerAbsentAssertion
        .check(&mut connection)
        .await
        .expect("the assertion is checked");

    assert!(matches!(without_the_ledger, Outcome::Holds));
    assert!(matches!(
        with_the_ledger,
        Outcome::Violated { message }
            if message == "it has a `_sqlx_migrations` table left by the SQLx migrator"
    ));

    drop_schema(schema).await;
}
