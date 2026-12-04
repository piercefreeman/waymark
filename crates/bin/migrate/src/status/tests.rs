//! Database tests of what the tool's commands make of a database, past
//! their connections: each test in a schema of its own, with the
//! observability store's migrations, the smaller set.

use waymark_observability_store_postgres_migrations::ObservabilityStorePostgresMigrations;

use super::read;
use crate::report::{Run, Status};
use crate::run::apply;

/// The ledger table of the observability store's migrations.
const LEDGER: &str = "_waymark_observability_migrations";

/// The connect options of the test database, every connection scoped to
/// `schema`.
fn scoped_options(schema: &str) -> sqlx::postgres::PgConnectOptions {
    let options: sqlx::postgres::PgConnectOptions = waymark_support_integration::LOCAL_POSTGRES_DSN
        .expose_secret()
        .parse()
        .expect("parse test DSN");

    options.options([("search_path", schema)])
}

/// A connection of its own, scoped to `schema`.
async fn connection(schema: &str) -> sqlx::PgConnection {
    <sqlx::PgConnection as sqlx::Connection>::connect_with(&scoped_options(schema))
        .await
        .expect("connect to the test schema")
}

/// Run `statement` on the test database, outside any test schema.
async fn bootstrap(statement: String) {
    let bootstrap = waymark_support_test::postgres_setup().await;

    sqlx::query(sqlx::AssertSqlSafe(statement))
        .execute(&bootstrap)
        .await
        .expect("bootstrap statement");
}

/// Make `schema` afresh, empty.
async fn fresh_schema(schema: &str) {
    bootstrap(format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#)).await;
    bootstrap(format!(r#"CREATE SCHEMA "{schema}""#)).await;
}

/// Drop `schema` and everything in it.
async fn drop_schema(schema: &str) {
    bootstrap(format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#)).await;
}

/// The params of a whole run that sets no run lock timeout of its own.
fn whole_run() -> waymark_migrations_engine::run_flow::Params {
    waymark_migrations_engine::run_flow::Params {
        transaction_mode: waymark_migrations_engine::run_flow::TransactionMode::WholeRun,
        run_lock_timeout: waymark_migrations_engine::run_flow::RunLockTimeout::NoTimeout,
    }
}

#[tokio::test]
async fn database_whose_schema_is_not_there_reads_as_not_set_up() {
    let schema = "waymark_migrate_test_not_set_up";
    drop_schema(schema).await;

    let mut connection = connection(schema).await;
    let status = read(&mut connection, &ObservabilityStorePostgresMigrations)
        .await
        .expect("the status is read");

    let Status::NotSetUp { pending } = status else {
        panic!("the migrations engine is not set up in the database");
    };
    assert!(!pending.is_empty());
}

#[tokio::test]
async fn run_applies_every_migration_and_the_database_then_reads_as_up_to_date() {
    let schema = "waymark_migrate_test_run";
    fresh_schema(schema).await;

    let mut connection = connection(schema).await;
    let run = apply(
        &mut connection,
        &ObservabilityStorePostgresMigrations,
        whole_run(),
    )
    .await
    .expect("the run applies the migrations");
    let Run::Applied { migrations } = run else {
        panic!("every migration is pending on an empty schema");
    };

    let again = apply(
        &mut connection,
        &ObservabilityStorePostgresMigrations,
        whole_run(),
    )
    .await
    .expect("a second run succeeds");
    let status = read(&mut connection, &ObservabilityStorePostgresMigrations)
        .await
        .expect("the status is read");

    assert!(matches!(again, Run::NothingPending));
    assert!(matches!(status, Status::UpToDate { applied } if applied == migrations));

    drop_schema(schema).await;
}

#[tokio::test]
async fn started_entry_reads_as_dirty_and_a_run_is_refused() {
    let schema = "waymark_migrate_test_dirty";
    fresh_schema(schema).await;

    let mut connection = connection(schema).await;
    apply(
        &mut connection,
        &ObservabilityStorePostgresMigrations,
        whole_run(),
    )
    .await
    .expect("the run applies the migrations");
    bootstrap(format!(
        r#"UPDATE "{schema}"."{LEDGER}" SET state = 'started' WHERE version = (SELECT max(version) FROM "{schema}"."{LEDGER}")"#
    ))
    .await;

    let status = read(&mut connection, &ObservabilityStorePostgresMigrations)
        .await
        .expect("the status is read");
    let run = apply(
        &mut connection,
        &ObservabilityStorePostgresMigrations,
        whole_run(),
    )
    .await
    .expect("a refused run is what the run did");

    assert!(matches!(status, Status::Dirty { .. }));
    assert!(matches!(run, Run::Dirty { .. }));

    drop_schema(schema).await;
}
