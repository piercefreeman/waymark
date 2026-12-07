//! The main database, read, written and migrated.

use waymark_secret_string::SecretString;

use crate::profiles;
use crate::{DefaultsFor, UrlFromEnvError};

/// Configuration for the main database, read, written and migrated.
#[derive(Debug, Clone)]
pub struct ReadWriteMigrate {
    /// The pool the runtime reads and writes through.
    pub read_write: waymark_postgres_config::pool::Config,

    /// What a node does with the migrations at startup, through a
    /// connection of their own. A run's connection goes to the URL the
    /// migrations run through, which may carry other credentials than the
    /// read-write pool's, with the rights the migrations need; a check's
    /// goes to the read-write pool's URL. Either has the statement timeout
    /// of the migrations connection.
    pub migrations:
        waymark_migrations_config::RunOrCheck<waymark_postgres_config::connection::Config>,
}

/// Error returned by [`ReadWriteMigrate::from_env`].
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The database URL could not be read.
    #[error("database url: {0}")]
    DatabaseUrl(#[source] UrlFromEnvError),

    /// What a node does with the migrations could not be read.
    #[error("migrations: {0}")]
    Migrations(#[source] waymark_migrations_config::RunOrCheckFromEnvError<UrlFromEnvError>),

    /// The read-write pool's config could not be read.
    #[error("read-write pool: {0}")]
    ReadWrite(#[source] waymark_postgres_config::pool::FromUrlAndEnvError),

    /// The migrations connection's config could not be read.
    #[error("migrations connection: {0}")]
    MigrationsConnection(#[source] waymark_postgres_config::connection::FromUrlAndEnvError),
}

/// Error returned by [`ReadWriteMigrate::from_urls_and_env`].
#[derive(Debug, thiserror::Error)]
pub enum FromUrlsAndEnvError {
    /// The read-write pool's config could not be read.
    #[error("read-write pool: {0}")]
    ReadWrite(#[source] waymark_postgres_config::pool::FromUrlAndEnvError),

    /// The migrations connection's config could not be read.
    #[error("migrations connection: {0}")]
    MigrationsConnection(#[source] waymark_postgres_config::connection::FromUrlAndEnvError),
}

impl ReadWriteMigrate {
    /// Create config from environment variables, the read-write pool's
    /// defaulted for `defaults_for`. The database is read and written at
    /// `WAYMARK_MAIN_DATABASE_URL`, or at the unified
    /// `WAYMARK_DATABASE_URL` when it is not set.
    ///
    /// What a node does with the migrations comes from the main
    /// database's migrations settings, as `waymark_migrations_config`
    /// reads them. A run goes through the first that is set of
    /// `WAYMARK_MAIN_MIGRATIONS_DATABASE_URL`, `WAYMARK_MAIN_DATABASE_URL`
    /// and the unified `WAYMARK_MIGRATIONS_DATABASE_URL` and
    /// `WAYMARK_DATABASE_URL`; a check reads none of them beyond the
    /// database's URL.
    pub fn from_env(defaults_for: DefaultsFor) -> Result<Self, FromEnvError> {
        let url = crate::url_from_env().map_err(FromEnvError::DatabaseUrl)?;
        let migrations = waymark_migrations_config::RunOrCheck::from_env(
            crate::MIGRATIONS_SETTINGS_DATABASE,
            crate::migrations_url_from_env,
            || Ok(url.clone()),
        )
        .map_err(FromEnvError::Migrations)?;

        let read_write = defaults_for
            .read_write_pool_from_url_and_env(url)
            .map_err(FromEnvError::ReadWrite)?;
        let migrations =
            migrations
                .try_map_connection(
                    waymark_postgres_config::connection::Config::from_url_and_env::<
                        profiles::Migrations,
                    >,
                )
                .map_err(FromEnvError::MigrationsConnection)?;

        Ok(Self {
            read_write,
            migrations,
        })
    }

    /// Create config for the database read and written at `url`, with
    /// `migrations` and the URL of its connection, and the rest from
    /// environment variables, the read-write pool's defaulted for
    /// `defaults_for`.
    pub fn from_urls_and_env(
        defaults_for: DefaultsFor,
        url: SecretString,
        migrations: waymark_migrations_config::RunOrCheck<SecretString>,
    ) -> Result<Self, FromUrlsAndEnvError> {
        let read_write = defaults_for
            .read_write_pool_from_url_and_env(url)
            .map_err(FromUrlsAndEnvError::ReadWrite)?;
        let migrations =
            migrations
                .try_map_connection(
                    waymark_postgres_config::connection::Config::from_url_and_env::<
                        profiles::Migrations,
                    >,
                )
                .map_err(FromUrlsAndEnvError::MigrationsConnection)?;

        Ok(Self {
            read_write,
            migrations,
        })
    }
}
