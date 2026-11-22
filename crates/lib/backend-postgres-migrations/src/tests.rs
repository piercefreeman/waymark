//! Tests of the main database's migrations array.

use std::collections::BTreeSet;

use waymark_migrations_engine_migration::HasMigrationMetadata as _;
use waymark_migrations_interface::{
    CheckMigrations as _, MigrationsStatus, Outcome, ReadMigrationsStatus as _, RunMigrations as _,
};
use waymark_migrations_source::MigrationSource;

waymark_migrations_source::source_checksums_tests!(sql_files("migrations"));

/// The params of a whole run, with no run lock timeout.
fn whole_run() -> waymark_migrations_engine::run_flow::Params {
    waymark_migrations_engine::run_flow::Params {
        transaction_mode: waymark_migrations_engine::run_flow::TransactionMode::WholeRun,
        run_lock_timeout: waymark_migrations_engine::run_flow::RunLockTimeout::NoTimeout,
    }
}

#[test]
fn array_is_in_the_order_of_its_versions() {
    let migrations = super::migrations();

    waymark_migrations_engine::validate_migrations(migrations.as_nonempty_slice())
        .expect("each migration has a higher version than the one before it");
}

#[test]
fn array_has_every_sql_file_of_the_migrations_directory_and_no_other() {
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");

    let file_versions: BTreeSet<u32> = std::fs::read_dir(&directory)
        .expect("read the migrations directory")
        .map(|entry| {
            let file_name = entry
                .expect("read an entry of the migrations directory")
                .file_name();
            let file_name = file_name.to_str().expect("the file name is UTF-8");

            let (version, _description) = file_name
                .split_once('_')
                .expect("the file name is <version>_<description>.sql");

            version.parse().expect("the version is a number")
        })
        .collect();

    let array_sql_file_versions: BTreeSet<u32> = super::migrations()
        .iter()
        .filter_map(|migration| match migration {
            MigrationSource::SqlFile(migration) => {
                Some(migration.migration_metadata().version.to_raw())
            }
            MigrationSource::RustCode(_) => None,
        })
        .collect();

    assert_eq!(array_sql_file_versions, file_versions);
}

#[test]
fn array_has_the_rust_code_migrations() {
    let array_rust_code_versions: Vec<u32> = super::migrations()
        .iter()
        .filter_map(|migration| match migration {
            MigrationSource::SqlFile(_) => None,
            MigrationSource::RustCode(migration) => {
                Some(migration.migration_metadata().version.to_raw())
            }
        })
        .collect();

    assert_eq!(array_rust_code_versions, [27]);
}

#[tokio::test]
async fn migrations_run_on_an_empty_schema_and_then_check_as_applied() {
    let schema = "backend_postgres_migrations_run_then_check";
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

    let options: sqlx::postgres::PgConnectOptions = waymark_support_integration::LOCAL_POSTGRES_DSN
        .expose_secret()
        .parse()
        .expect("parse test DSN");
    let mut connection = <sqlx::PgConnection as sqlx::Connection>::connect_with(
        &options.options([("search_path", schema)]),
    )
    .await
    .expect("connect to the test schema");

    let migrations = super::BackendPostgresMigrations;

    let checked_before_the_run = migrations.check(&mut connection, ()).await;
    let status_before_the_run = migrations
        .status(&mut connection, ())
        .await
        .expect("the status of an empty schema is read");

    let outcome = migrations
        .run(&mut connection, whole_run())
        .await
        .expect("every migration runs, inside one transaction");

    // A second run reads the ledger the first one left: it finds the
    // database migrated exactly to the array, with nothing pending.
    let outcome_of_a_second_run = migrations
        .run(&mut connection, whole_run())
        .await
        .expect("the ledger does not conflict with the array");

    let checked_after_the_run = migrations.check(&mut connection, ()).await;
    let status_after_the_run = migrations
        .status(&mut connection, ())
        .await
        .expect("the status of the migrated schema is read");

    let Err(super::CheckError::CheckFlow(not_set_up)) = checked_before_the_run else {
        panic!("an empty schema does not check as migrated");
    };
    assert!(matches!(
        not_set_up,
        waymark_migrations_engine::check_migrations::Error::NotSetUp
    ));
    let MigrationsStatus::NotSetUp { pending } = status_before_the_run else {
        panic!("the migrations engine is not set up in an empty schema");
    };
    let pending_versions: Vec<u32> = pending
        .iter()
        .map(|migration| migration.version.to_raw())
        .collect();
    let array_versions: Vec<u32> = super::migrations()
        .iter()
        .map(|migration| migration.migration_metadata().version.to_raw())
        .collect();
    assert_eq!(pending_versions, array_versions);
    let Outcome::Applied {
        migrations: applied,
    } = outcome
    else {
        panic!("the run applies the migrations");
    };
    assert_eq!(applied, super::migrations().len());
    assert!(matches!(outcome_of_a_second_run, Outcome::NothingPending));
    checked_after_the_run.expect("the database checks as migrated exactly to the array");
    let MigrationsStatus::UpToDate {
        applied: applied_by_the_status,
    } = status_after_the_run
    else {
        panic!("every migration is applied after the run");
    };
    assert_eq!(applied_by_the_status, super::migrations().len());

    sqlx::Connection::close(connection)
        .await
        .expect("close the connection");

    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
DROP SCHEMA "{schema}" CASCADE
        "#
    )))
    .execute(&bootstrap)
    .await
    .expect("drop test schema");
}
