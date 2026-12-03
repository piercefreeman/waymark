use waymark_nonzero_duration::NonZeroDuration;

use super::*;

// No WAYMARK_MAIN_POSTGRES_* variable is set in the test environment, and
// the tests take their URLs as arguments.

/// An unmanaged run through `url` that takes the run lock only when it is
/// free.
fn run(url: &str) -> waymark_migrations_config::Run<SecretString> {
    waymark_migrations_config::Run {
        connection: url.into(),
        transaction_mode: waymark_migrations_engine::run_flow::TransactionMode::Unmanaged,
        run_lock_timeout: waymark_migrations_engine::run_flow::RunLockTimeout::Set(
            std::time::Duration::ZERO,
        ),
    }
}

#[test]
fn read_write_migrate_takes_both_urls_and_their_own_settings() {
    let config = ReadWriteMigrate::from_urls_and_env(
        DefaultsFor::Executor,
        "postgres://app@primary/waymark".into(),
        waymark_migrations_config::RunOrCheck::Run(run("postgres://owner@primary/waymark")),
    )
    .expect("the defaults are valid");
    let waymark_migrations_config::RunOrCheck::Run(migrations) = &config.migrations else {
        panic!("the migrations run");
    };

    assert_eq!(
        config.read_write.url.expose_secret(),
        "postgres://app@primary/waymark"
    );
    assert_eq!(config.read_write.max_connections.get(), 25);
    assert_eq!(
        config.read_write.acquire_timeout.get(),
        std::time::Duration::from_secs(30),
    );
    assert_eq!(
        config
            .read_write
            .statement_timeout
            .map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(60)),
    );
    assert_eq!(
        migrations.connection.url.expose_secret(),
        "postgres://owner@primary/waymark"
    );
    assert_eq!(
        migrations
            .connection
            .statement_timeout
            .map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(600)),
    );
    assert!(matches!(
        migrations.transaction_mode,
        waymark_migrations_engine::run_flow::TransactionMode::Unmanaged
    ));
    assert!(matches!(
        migrations.run_lock_timeout,
        waymark_migrations_engine::run_flow::RunLockTimeout::Set(timeout) if timeout.is_zero()
    ));
}

#[test]
fn read_write_migrate_checks_through_the_given_url_with_the_migrations_timeout() {
    let config = ReadWriteMigrate::from_urls_and_env(
        DefaultsFor::Executor,
        "postgres://app@primary/waymark".into(),
        waymark_migrations_config::RunOrCheck::Check(waymark_migrations_config::Check {
            connection: "postgres://app@primary/waymark".into(),
        }),
    )
    .expect("the defaults are valid");
    let waymark_migrations_config::RunOrCheck::Check(check) = &config.migrations else {
        panic!("the migrations are checked");
    };

    assert_eq!(
        check.connection.url.expose_secret(),
        "postgres://app@primary/waymark"
    );
    assert_eq!(
        check.connection.statement_timeout.map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(600)),
    );
}

#[test]
fn check_migrations_only_takes_the_migrations_check_connection_alone() {
    let config = CheckMigrationsOnly::from_url_and_env("postgres://app@primary/waymark".into())
        .expect("the defaults are valid");

    assert_eq!(
        config.migrations_check.url.expose_secret(),
        "postgres://app@primary/waymark"
    );
    assert_eq!(
        config
            .migrations_check
            .statement_timeout
            .map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(600)),
    );
}

#[test]
fn read_write_only_takes_the_pool_and_the_migrations_check_connection() {
    let config = ReadWriteOnly::from_url_and_env(
        DefaultsFor::Executor,
        "postgres://app@primary/waymark".into(),
    )
    .expect("the defaults are valid");

    assert_eq!(
        config.read_write.url.expose_secret(),
        "postgres://app@primary/waymark"
    );
    assert_eq!(
        config
            .read_write
            .statement_timeout
            .map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(60)),
    );
    assert_eq!(
        config.migrations_check.url.expose_secret(),
        "postgres://app@primary/waymark"
    );
    assert_eq!(
        config
            .migrations_check
            .statement_timeout
            .map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(600)),
    );
}

#[test]
fn the_bridge_defaults_its_pool_to_ten_connections() {
    let config = ReadWriteOnly::from_url_and_env(
        DefaultsFor::Bridge,
        "postgres://app@primary/waymark".into(),
    )
    .expect("the defaults are valid");

    assert_eq!(config.read_write.max_connections.get(), 10);
}

#[test]
fn migrate_only_takes_the_migrations_connection_alone() {
    let config = MigrateOnly::from_url_and_env(run("postgres://owner@primary/waymark"))
        .expect("the defaults are valid");

    assert_eq!(
        config.migrations.connection.url.expose_secret(),
        "postgres://owner@primary/waymark"
    );
    assert!(matches!(
        config.migrations.transaction_mode,
        waymark_migrations_engine::run_flow::TransactionMode::Unmanaged
    ));
    assert_eq!(
        config
            .migrations
            .connection
            .statement_timeout
            .map(NonZeroDuration::get),
        Some(std::time::Duration::from_secs(600)),
    );
}

/// The variables a pool profile reads, built by a hand copy of
/// `waymark-postgres-config`'s naming: it pins the profile's prefix only.
fn pool_variables<Profile>() -> [String; 3]
where
    Profile: waymark_postgres_config::pool::Profile,
{
    [
        format!("WAYMARK_{}_MAX_CONNECTIONS", Profile::PREFIX),
        format!("WAYMARK_{}_STATEMENT_TIMEOUT_MS", Profile::PREFIX),
        format!("WAYMARK_{}_ACQUIRE_TIMEOUT_MS", Profile::PREFIX),
    ]
}

/// The variable a connection profile reads, built by a hand copy of
/// `waymark-postgres-config`'s naming: it pins the profile's prefix only.
fn connection_variables<Profile>() -> [String; 1]
where
    Profile: waymark_postgres_config::connection::Profile,
{
    [format!("WAYMARK_{}_STATEMENT_TIMEOUT_MS", Profile::PREFIX)]
}

#[test]
fn the_urls_come_from_the_documented_variables() {
    assert_eq!(crate::DATABASE_URL_VARIABLE, "WAYMARK_MAIN_DATABASE_URL");
    assert_eq!(
        crate::MIGRATIONS_DATABASE_URL_VARIABLE,
        "WAYMARK_MAIN_MIGRATIONS_DATABASE_URL"
    );
}

#[test]
fn the_profiles_read_the_documented_variables() {
    let main_pool = [
        "WAYMARK_MAIN_POSTGRES_MAX_CONNECTIONS",
        "WAYMARK_MAIN_POSTGRES_STATEMENT_TIMEOUT_MS",
        "WAYMARK_MAIN_POSTGRES_ACQUIRE_TIMEOUT_MS",
    ];

    assert_eq!(pool_variables::<crate::profiles::ExecutorPool>(), main_pool);
    assert_eq!(pool_variables::<crate::profiles::BridgePool>(), main_pool);
    assert_eq!(
        connection_variables::<crate::profiles::Migrations>(),
        ["WAYMARK_MAIN_POSTGRES_MIGRATIONS_STATEMENT_TIMEOUT_MS"],
    );
}
