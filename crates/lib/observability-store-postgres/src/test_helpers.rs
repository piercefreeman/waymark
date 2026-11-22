//! Harness shared by every observability subsystem's tests.

use crate::Store;

/// A store over a fresh schema of its own, so tests never share tables.
pub async fn test_store(schema: &str) -> Store {
    let bootstrap = waymark_support_test::postgres_setup().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#
    )))
    .execute(&bootstrap)
    .await
    .expect("drop leftover test schema");

    let pool = waymark_sqlx_postgres_schema_pool::connect(
        waymark_support_integration::LOCAL_POSTGRES_DSN.expose_secret(),
        schema,
    )
    .await
    .expect("schema pool comes up");
    let mut connection = pool.acquire().await.expect("a connection is acquired");
    waymark_migrations_interface::RunMigrations::run(
        &waymark_observability_store_postgres_migrations::ObservabilityStorePostgresMigrations,
        &mut connection,
        waymark_migrations_engine::run_flow::Params {
            transaction_mode: waymark_migrations_engine::run_flow::TransactionMode::WholeRun,
            run_lock_timeout: waymark_migrations_engine::run_flow::RunLockTimeout::NoTimeout,
        },
    )
    .await
    .expect("migrations run");
    drop(connection);
    Store { pool }
}
