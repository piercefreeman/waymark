//! The main database, migrated.

use waymark_secret_string::SecretString;

use crate::UrlFromEnvError;
use crate::profiles;

/// Configuration for the main database, migrated.
#[derive(Debug, Clone)]
pub struct MigrateOnly {
    /// How the migrations run, through a connection of their own. Its
    /// URL may carry other credentials than the database URL's, with the
    /// rights the migrations need.
    pub migrations: waymark_migrations_config::Run<waymark_postgres_config::connection::Config>,
}

/// Error returned by [`MigrateOnly::from_env`].
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The migrations database URL could not be told.
    #[error("migrations database url: {0}")]
    MigrationsDatabaseUrl(#[source] UrlFromEnvError),

    /// The migrations settings could not be read.
    #[error("migrations: {0}")]
    Migrations(#[source] waymark_migrations_config::FromEnvError),

    /// The migrations connection's config could not be read.
    #[error("migrations connection: {0}")]
    MigrationsConnection(#[source] waymark_postgres_config::connection::FromUrlAndEnvError),
}

impl MigrateOnly {
    /// Create config from environment variables. The migrations run
    /// through the first that is set of
    /// `WAYMARK_MAIN_MIGRATIONS_DATABASE_URL`, `WAYMARK_MAIN_DATABASE_URL`
    /// and the unified `WAYMARK_MIGRATIONS_DATABASE_URL` and
    /// `WAYMARK_DATABASE_URL`, with the main database's run settings, as
    /// `waymark_migrations_config` reads them; the auto-run setting is not
    /// read.
    pub fn from_env() -> Result<Self, FromEnvError> {
        let migrations_url =
            crate::migrations_url_from_env().map_err(FromEnvError::MigrationsDatabaseUrl)?;
        let migrations = waymark_migrations_config::Run::from_env(
            crate::MIGRATIONS_SETTINGS_DATABASE,
            migrations_url,
        )
        .map_err(FromEnvError::Migrations)?;

        Self::from_url_and_env(migrations).map_err(FromEnvError::MigrationsConnection)
    }

    /// Create config for `migrations` with the URL of their connection,
    /// with the rest from environment variables.
    pub fn from_url_and_env(
        migrations: waymark_migrations_config::Run<SecretString>,
    ) -> Result<Self, waymark_postgres_config::connection::FromUrlAndEnvError> {
        let migrations = migrations.try_map_connection(
            waymark_postgres_config::connection::Config::from_url_and_env::<profiles::Migrations>,
        )?;

        Ok(Self { migrations })
    }
}
