//! A Postgres observability store that is only migrated.

use waymark_secret_string::SecretString;

use crate::profiles;

/// Configuration for a Postgres observability store that is only
/// migrated.
#[derive(Debug, Clone)]
pub struct MigrateOnly {
    /// How the migrations run, through a connection of their own.
    pub migrations: waymark_migrations_config::Run<waymark_postgres_config::connection::Config>,
}

impl MigrateOnly {
    /// Create config from environment variables, for `migrations` with
    /// the URL of their connection.
    pub fn from_url_and_env(
        migrations: waymark_migrations_config::Run<SecretString>,
    ) -> Result<Self, waymark_postgres_config::connection::FromUrlAndEnvError> {
        let migrations = migrations.try_map_connection(
            waymark_postgres_config::connection::Config::from_url_and_env::<profiles::Migrations>,
        )?;

        Ok(Self { migrations })
    }
}
