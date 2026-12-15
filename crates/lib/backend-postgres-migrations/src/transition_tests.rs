//! Tests of the SQLx migrations ledger transition file against the local
//! test Postgres, each in a database of its own: the file runs as it
//! ships.

use sha2::Digest as _;
use waymark_migrations_engine::{MigrationsComparison, MigrationsStatus};
use waymark_migrations_engine_migration::HasMigrationMetadata as _;
use waymark_migrations_engine_migrator::{CreateMigrationsLedger as _, LedgerTable as _};
use waymark_migrations_engine_migrator_sqlx_postgres::SqlxPostgres;
use waymark_migrations_source::MigrationSource;

/// The transition file, as it ships.
const TRANSITION: &str = include_str!("../transitions/sqlx_migrations_ledger.sql");

/// The schema the main database's tables are in.
const SCHEMA: &str = "public";

/// The schema the migrations engine is set up in, to compare with.
const REFERENCE_SCHEMA: &str = "migrations_engine_reference";

/// How many of the migrations are applied, as the status flow of the
/// migrations engine tells it.
type Applied = Result<
    usize,
    waymark_migrations_engine::migrations_status::ErrorFor<SqlxPostgres, super::Assertions>,
>;

/// Make the database `database` afresh, empty, and return the connect
/// options of it.
async fn fresh_database(database: &str) -> sqlx::postgres::PgConnectOptions {
    let bootstrap = waymark_support_test::postgres_setup().await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
DROP DATABASE IF EXISTS "{database}" WITH (FORCE)
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("drop leftover test database");

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
CREATE DATABASE "{database}" TEMPLATE template0
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("create test database");

    let options: sqlx::postgres::PgConnectOptions = waymark_support_integration::LOCAL_POSTGRES_DSN
        .expose_secret()
        .parse()
        .expect("parse test DSN");

    options.database(database)
}

/// Drop the test database `database`.
async fn drop_database(database: &str) {
    let bootstrap = waymark_support_test::postgres_setup().await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
DROP DATABASE "{database}" WITH (FORCE)
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("drop test database");
}

/// A connection to the test database of `options`, as `psql` makes one.
async fn connect(options: &sqlx::postgres::PgConnectOptions) -> sqlx::PgConnection {
    <sqlx::PgConnection as sqlx::Connection>::connect_with(options)
        .await
        .expect("connect to the test database")
}

/// A connection to the test database of `options`, scoped to `schema`.
async fn connect_scoped(
    options: &sqlx::postgres::PgConnectOptions,
    schema: &str,
) -> sqlx::PgConnection {
    connect(&options.clone().options([("search_path", schema)])).await
}

/// The content of an SQL file as Waymark 0.30 had it, out of `sql`, its
/// content now: without the metadata header, which the file gained later.
fn content_as_of_waymark_0_30(sql: &str) -> &str {
    let (_metadata_header, rest) = sql
        .split_once("\n\n")
        .expect("the file has a metadata header");

    rest
}

/// The line endings a build of Waymark 0.30 checked its SQL files out with,
/// which the checksums its SQLx migrator recorded are over.
#[derive(Debug)]
enum LineEndings {
    /// LF, as the repository has them.
    Lf,

    /// CRLF, as a build on Windows checked them out.
    Crlf,
}

/// Put, through `connection`, a ledger as the SQLx migrator of Waymark
/// 0.30 left it: a successful row for every SQL-file migration, with the
/// SHA-384 checksum of the file as that release had it, with LF line
/// endings.
async fn plant_sqlx_migrations_ledger(connection: &mut sqlx::PgConnection) {
    plant_sqlx_migrations_ledger_with(connection, LineEndings::Lf).await;
}

/// Put, through `connection`, a ledger as the SQLx migrator of a build of
/// Waymark 0.30 that checked its files out with `line_endings` left it.
async fn plant_sqlx_migrations_ledger_with(
    connection: &mut sqlx::PgConnection,
    line_endings: LineEndings,
) {
    sqlx::query(
        r#"
CREATE TABLE _sqlx_migrations (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    installed_on TIMESTAMPTZ NOT NULL DEFAULT now(),
    success BOOLEAN NOT NULL,
    checksum BYTEA NOT NULL,
    execution_time BIGINT NOT NULL
)
        "#,
    )
    .execute(&mut *connection)
    .await
    .expect("create the SQLx migrations ledger");

    for migration in super::migrations().iter() {
        let MigrationSource::SqlFile(migration) = migration else {
            continue;
        };
        let metadata = migration.migration_metadata();
        let content = content_as_of_waymark_0_30(migration.sql);
        let checksum = match line_endings {
            LineEndings::Lf => sha2::Sha384::digest(content.as_bytes()),
            LineEndings::Crlf => sha2::Sha384::digest(content.replace('\n', "\r\n").as_bytes()),
        };

        sqlx::query(
            r#"
INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
VALUES ($1, $2, TRUE, $3, 0)
            "#,
        )
        .bind(i64::from(metadata.version.to_raw()))
        .bind(metadata.description)
        .bind(checksum.as_slice())
        .execute(&mut *connection)
        .await
        .expect("record a migration in the SQLx migrations ledger");
    }
}

/// How many SQL-file migrations the main database has.
fn sql_file_migrations() -> usize {
    super::migrations()
        .iter()
        .filter(|migration| matches!(migration, MigrationSource::SqlFile(_)))
        .count()
}

/// How many of the main database's migrations are applied, through a
/// connection of its own to the test database of `options`; the database
/// has to have the migrations engine's ledger.
async fn applied_migrations(options: &sqlx::postgres::PgConnectOptions) -> Applied {
    let mut connection = connect_scoped(options, SCHEMA).await;
    let migrations = super::migrations();
    let valid_migrations =
        waymark_migrations_engine::validate_migrations(migrations.as_nonempty_slice())
            .expect("the array is in the order of its versions");

    let status = waymark_migrations_engine::migrations_status::<SqlxPostgres, super::Ledger, _, _>(
        &mut connection,
        &super::assertions(),
        valid_migrations,
    )
    .await;

    let applied = status.map(|status| match status {
        MigrationsStatus::NotSetUp { .. } => {
            panic!("the database has the migrations engine's ledger")
        }
        MigrationsStatus::SetUp(MigrationsComparison::Pending { applied, .. }) => applied,
        MigrationsStatus::SetUp(MigrationsComparison::UpToDate { applied }) => applied.get(),
    });

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");

    applied
}

/// Whether the table `table` is in `schema`, as `connection` sees it.
async fn table_exists(connection: &mut sqlx::PgConnection, schema: &str, table: &str) -> bool {
    sqlx::query_scalar(
        r#"
SELECT to_regclass(format('%I.%I', $1, $2)) IS NOT NULL
        "#,
    )
    .bind(schema)
    .bind(table)
    .fetch_one(connection)
    .await
    .expect("look the table up")
}

/// A row of the migrations engine's ledger without the time it was
/// written at: the version, the description, the revision, the source
/// digest and the state.
type LedgerRow = (i64, String, String, String, String);

/// The rows of the migrations engine's ledger in `schema`, in the order
/// of their versions.
async fn engine_ledger_rows(connection: &mut sqlx::PgConnection, schema: &str) -> Vec<LedgerRow> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        r#"
SELECT version, description, revision, applied_source_digest, state
FROM "{schema}"."{ledger}"
ORDER BY version
        "#,
        ledger = super::Ledger::NAME.as_str(),
    )))
    .fetch_all(connection)
    .await
    .expect("read the ledger")
}

/// The rows the migrations engine writes into its ledger as it applies
/// the SQL-file migrations of this build to a database, once each is
/// finished.
fn ledger_rows_of_a_migrated_database() -> Vec<LedgerRow> {
    super::migrations()
        .iter()
        .filter_map(|migration| match migration {
            MigrationSource::SqlFile(migration) => Some(migration.migration_metadata()),
            MigrationSource::RustCode(_) => None,
        })
        .map(|metadata| {
            (
                i64::from(metadata.version.to_raw()),
                metadata.description.to_owned(),
                metadata.revision.as_raw().to_owned(),
                metadata.source_digest.to_owned(),
                "finished".to_owned(),
            )
        })
        .collect()
}

/// The definition of the migrations engine's ledger table in `schema`:
/// every column, every constraint and every comment, in words.
async fn engine_ledger_definition(
    connection: &mut sqlx::PgConnection,
    schema: &str,
) -> Vec<String> {
    let tables = [super::Ledger::NAME.as_str()];

    let mut definitions: Vec<String> = sqlx::query_scalar(
        r#"
SELECT concat_ws(
    ' | ',
    'column',
    table_name,
    column_name,
    data_type,
    is_nullable,
    coalesce(column_default, '-'),
    is_identity,
    coalesce(identity_generation, '-'),
    is_generated,
    coalesce(generation_expression, '-')
)
FROM information_schema.columns
WHERE table_schema = $1
    AND table_name = ANY($2)
ORDER BY table_name, ordinal_position
        "#,
    )
    .bind(schema)
    .bind(tables.as_slice())
    .fetch_all(&mut *connection)
    .await
    .expect("read the columns");

    let constraints: Vec<String> = sqlx::query_scalar(
        r#"
SELECT concat_ws(
    ' | ',
    'constraint',
    tables.relname,
    constraints.contype::text,
    pg_get_constraintdef(constraints.oid)
)
FROM pg_constraint AS constraints
JOIN pg_class AS tables ON tables.oid = constraints.conrelid
JOIN pg_namespace AS schemas ON schemas.oid = tables.relnamespace
WHERE schemas.nspname = $1
    AND tables.relname = ANY($2)
ORDER BY 1
        "#,
    )
    .bind(schema)
    .bind(tables.as_slice())
    .fetch_all(&mut *connection)
    .await
    .expect("read the constraints");

    definitions.extend(constraints);

    // A table's own comment is under the column number 0.
    let comments: Vec<String> = sqlx::query_scalar(
        r#"
SELECT concat_ws(
    ' | ',
    'comment',
    tables.relname,
    coalesce(columns.attname::text, '-'),
    comments.description
)
FROM pg_description AS comments
JOIN pg_class AS tables
    ON tables.oid = comments.objoid
    AND comments.classoid = 'pg_class'::regclass
JOIN pg_namespace AS schemas ON schemas.oid = tables.relnamespace
LEFT JOIN pg_attribute AS columns
    ON columns.attrelid = tables.oid
    AND columns.attnum = comments.objsubid
    AND comments.objsubid <> 0
WHERE schemas.nspname = $1
    AND tables.relname = ANY($2)
ORDER BY 1
        "#,
    )
    .bind(schema)
    .bind(tables.as_slice())
    .fetch_all(&mut *connection)
    .await
    .expect("read the comments");

    definitions.extend(comments);

    definitions
}

#[tokio::test]
async fn transition_takes_the_checksums_of_a_build_on_windows() {
    let database = "waymark_test_main_ledger_transition_crlf";
    let options = fresh_database(database).await;
    let mut connection = connect(&options).await;
    plant_sqlx_migrations_ledger_with(&mut connection, LineEndings::Crlf).await;

    sqlx::raw_sql(TRANSITION)
        .execute(&mut connection)
        .await
        .expect("the transition file runs");

    assert_eq!(
        engine_ledger_rows(&mut connection, SCHEMA).await,
        ledger_rows_of_a_migrated_database()
    );
    assert!(!table_exists(&mut connection, SCHEMA, "_sqlx_migrations").await);

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");
    drop_database(database).await;
}

/// Run the transition file through `connection` where it is to stop at
/// its first error; return the message of that error. The file's
/// transaction is rolled back.
async fn run_refused_transition(connection: &mut sqlx::PgConnection) -> Option<String> {
    let refused = sqlx::raw_sql(TRANSITION).execute(&mut *connection).await;

    // The file stops at its first error with its transaction open. The
    // documented command, with `ON_ERROR_STOP`, then exits `psql`, and the
    // server rolls the transaction back as the connection closes; here the
    // connection stays, so the test rolls it back itself.
    sqlx::query(
        r#"
ROLLBACK
        "#,
    )
    .execute(&mut *connection)
    .await
    .expect("roll the file's transaction back");

    refused
        .expect_err("the file stops")
        .as_database_error()
        .map(|error| error.message().to_owned())
}

#[tokio::test]
async fn transition_changes_nothing_without_a_sqlx_migrations_ledger() {
    let database = "waymark_test_main_ledger_transition_without";
    let options = fresh_database(database).await;
    let mut connection = connect(&options).await;

    let message = run_refused_transition(&mut connection).await;

    assert_eq!(
        message.as_deref(),
        Some("_sqlx_migrations is not on the search_path: nothing to move")
    );
    assert!(!table_exists(&mut connection, SCHEMA, super::Ledger::NAME.as_str()).await);

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");
    drop_database(database).await;
}

#[tokio::test]
async fn transition_changes_nothing_when_the_sqlx_migrations_ledger_is_not_in_the_current_schema() {
    let database = "waymark_test_main_ledger_transition_search_path";
    let first_schema = "migrator";
    let options = fresh_database(database).await;
    let mut setup = connect(&options).await;
    plant_sqlx_migrations_ledger(&mut setup).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
CREATE SCHEMA "{first_schema}"
        "#
    )))
    .execute(&mut setup)
    .await
    .expect("create the schema that comes first");
    sqlx::Connection::close(setup)
        .await
        .expect("close the connection");

    // The role's `search_path` has a schema of its own before the one the
    // tables of Waymark 0.30 are in: the migrations engine would look for
    // its ledger in that first schema, so the file moves nothing.
    let search_path = format!("{first_schema},{SCHEMA}");
    let mut connection = connect_scoped(&options, &search_path).await;

    let message = run_refused_transition(&mut connection).await;

    assert_eq!(
        message,
        Some(format!(
            "_sqlx_migrations is in the schema {SCHEMA}, not in the current schema \
             {first_schema}: put {SCHEMA} first on the search_path of the role the migrations \
             run as"
        ))
    );
    assert!(table_exists(&mut connection, SCHEMA, "_sqlx_migrations").await);
    assert!(!table_exists(&mut connection, SCHEMA, super::Ledger::NAME.as_str()).await);
    assert!(!table_exists(&mut connection, first_schema, super::Ledger::NAME.as_str()).await);

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");
    drop_database(database).await;
}

#[tokio::test]
async fn transition_changes_nothing_when_the_engine_ledger_is_there_already() {
    let database = "waymark_test_main_ledger_transition_twice";
    let options = fresh_database(database).await;
    let mut connection = connect(&options).await;
    plant_sqlx_migrations_ledger(&mut connection).await;
    SqlxPostgres::create_migrations_ledger::<super::Ledger>(&mut connection)
        .await
        .expect("the ledger is created");

    let message = run_refused_transition(&mut connection).await;

    assert_eq!(
        message.as_deref(),
        Some("relation \"_waymark_main_migrations\" already exists")
    );
    assert!(table_exists(&mut connection, SCHEMA, "_sqlx_migrations").await);
    assert!(engine_ledger_rows(&mut connection, SCHEMA).await.is_empty());

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");
    drop_database(database).await;
}

#[tokio::test]
async fn transition_moves_the_sqlx_migrations_ledger_into_the_engine_ledger() {
    let database = "waymark_test_main_ledger_transition";
    let options = fresh_database(database).await;
    let mut connection = connect(&options).await;
    plant_sqlx_migrations_ledger(&mut connection).await;

    let before = applied_migrations(&options).await;

    sqlx::raw_sql(TRANSITION)
        .execute(&mut connection)
        .await
        .expect("the transition file runs");

    let after = applied_migrations(&options).await;

    // The ledger table the file made is the one the migrations engine
    // creates.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
CREATE SCHEMA "{REFERENCE_SCHEMA}"
        "#
    )))
    .execute(&mut connection)
    .await
    .expect("create the reference schema");
    let mut reference = connect_scoped(&options, REFERENCE_SCHEMA).await;
    SqlxPostgres::create_migrations_ledger::<super::Ledger>(&mut reference)
        .await
        .expect("the ledger is created");
    sqlx::Connection::close(reference)
        .await
        .expect("close the connection");
    let made_by_the_file = engine_ledger_definition(&mut connection, SCHEMA).await;
    let created_by_the_engine = engine_ledger_definition(&mut connection, REFERENCE_SCHEMA).await;

    assert!(matches!(
        before,
        Err(
            waymark_migrations_engine::migrations_status::Error::Assertions(
                waymark_migrations_engine::migrations_engine_assertions::Error::Violated { .. }
            )
        )
    ));
    let Ok(applied) = after else {
        panic!("the engine reads the ledger the file wrote: {after:?}");
    };
    assert_eq!(applied, sql_file_migrations());
    assert!(!table_exists(&mut connection, SCHEMA, "_sqlx_migrations").await);
    assert!(!made_by_the_file.is_empty());
    assert_eq!(made_by_the_file, created_by_the_engine);

    // The ledger the file wrote is the one of a database this build
    // migrated itself.
    assert_eq!(
        engine_ledger_rows(&mut connection, SCHEMA).await,
        ledger_rows_of_a_migrated_database()
    );

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");
    drop_database(database).await;
}

#[tokio::test]
async fn transition_changes_nothing_when_the_ledger_is_not_as_waymark_0_30_leaves_it() {
    let database = "waymark_test_main_ledger_transition_refused";
    let options = fresh_database(database).await;
    let mut connection = connect(&options).await;

    // Each is a statement that makes the ledger another one than Waymark
    // 0.30 leaves, and the versions the file then says differ.
    let cases = [
        (
            "a migration that did not succeed",
            r#"
UPDATE _sqlx_migrations
SET success = FALSE
WHERE version = 3
            "#,
            "3",
        ),
        (
            "a migration with another checksum",
            r#"
UPDATE _sqlx_migrations
SET checksum = '\x00'
WHERE version = 2
            "#,
            "2",
        ),
        (
            "the ledger of an earlier release, without the last migration",
            r#"
DELETE FROM _sqlx_migrations
WHERE version = 26
            "#,
            "26",
        ),
        (
            "migrations Waymark 0.30 does not have",
            r#"
INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
VALUES
    (100, 'unknown', TRUE, '\x00', 0),
    (99, 'unknown', TRUE, '\x00', 0)
            "#,
            "99, 100",
        ),
    ];

    for (case, statement, differing) in cases {
        plant_sqlx_migrations_ledger(&mut connection).await;
        sqlx::query(statement)
            .execute(&mut connection)
            .await
            .expect("make the ledger another one");

        let message = run_refused_transition(&mut connection).await;

        assert_eq!(
            message,
            Some(format!(
                "_sqlx_migrations is not as Waymark 0.30 leaves it; the migrations that differ: \
                 {differing}"
            )),
            "{case}"
        );
        assert!(
            table_exists(&mut connection, SCHEMA, "_sqlx_migrations").await,
            "{case}"
        );
        assert!(
            !table_exists(&mut connection, SCHEMA, super::Ledger::NAME.as_str()).await,
            "{case}"
        );

        sqlx::query(
            r#"
DROP TABLE _sqlx_migrations
            "#,
        )
        .execute(&mut connection)
        .await
        .expect("drop the ledger of the case");
    }

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");
    drop_database(database).await;
}
