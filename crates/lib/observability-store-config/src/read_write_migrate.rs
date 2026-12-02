//! An observability store that is written, read and migrated.

use waymark_secret_string::SecretString;

use crate::{Backend, ReadUrlFromEnvError, UrlFromEnvError, backend, scheme};

/// An observability store that is written, read and migrated, dispatched
/// by URL scheme.
#[derive(Debug, Clone)]
pub enum ReadWriteMigrate {
    /// A Postgres store (`postgres://` / `postgresql://`).
    Postgres(waymark_observability_store_postgres_config::ReadWriteMigrate),
}

/// Error returned when reading a [`ReadWriteMigrate`] from the environment.
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The database URL could not be read.
    #[error("database url: {0}")]
    DatabaseUrl(#[source] UrlFromEnvError),

    /// The read database URL could not be read.
    #[error("read database url: {0}")]
    ReadDatabaseUrl(#[source] ReadUrlFromEnvError),

    /// What a node does with the migrations could not be read: their
    /// settings, or the URL they run through.
    #[error("migrations: {0}")]
    Migrations(#[source] waymark_migrations_config::RunOrCheckFromEnvError<UrlFromEnvError>),

    /// No supported backend uses the database URL's scheme.
    #[error("unsupported observability database scheme {scheme:?}")]
    UnsupportedScheme {
        /// The scheme found in the URL; empty when the URL had none.
        scheme: String,
    },

    /// The read database URL is for a different backend than the
    /// database URL: the reads must go to the store the writes go to.
    #[error("observability read database scheme {read:?} differs from {write:?}")]
    ReadSchemeDiffers {
        /// The scheme of the database URL.
        write: String,

        /// The scheme of the read database URL; empty when it had none.
        read: String,
    },

    /// The migrations database URL is for a different backend than the
    /// database URL: the migrations must go to the store the writes go
    /// to.
    #[error("observability migrations database scheme {migrations:?} differs from {write:?}")]
    MigrationsSchemeDiffers {
        /// The scheme of the database URL.
        write: String,

        /// The scheme of the migrations database URL; empty when it had
        /// none.
        migrations: String,
    },

    /// The Postgres store's config could not be read.
    #[error("postgres: {0}")]
    Postgres(
        #[source] waymark_observability_store_postgres_config::read_write_migrate::FromEnvError,
    ),
}

impl ReadWriteMigrate {
    /// Create config from environment variables. The unified
    /// `WAYMARK_DATABASE_URL` is used when
    /// `WAYMARK_OBSERVABILITY_DATABASE_URL` is not set, and the store's URL
    /// in turn when `WAYMARK_OBSERVABILITY_READ_DATABASE_URL` is not set.
    ///
    /// What a node does with the migrations comes from the store's
    /// migrations settings, as `waymark_migrations_config` reads them. A
    /// run goes through the first that is set of
    /// `WAYMARK_OBSERVABILITY_MIGRATIONS_DATABASE_URL`,
    /// `WAYMARK_OBSERVABILITY_DATABASE_URL` and the unified
    /// `WAYMARK_MIGRATIONS_DATABASE_URL` and `WAYMARK_DATABASE_URL`; a check
    /// goes through the store's URL and reads no migrations URL.
    pub fn from_env() -> Result<Self, FromEnvError> {
        let url = crate::url_from_env().map_err(FromEnvError::DatabaseUrl)?;
        let read_url =
            crate::read_url_from_env_with_default(&url).map_err(FromEnvError::ReadDatabaseUrl)?;
        let migrations = waymark_migrations_config::RunOrCheck::from_env(
            crate::MIGRATIONS_SETTINGS_DATABASE,
            crate::migrations_url_from_env,
            || Ok(url.clone()),
        )
        .map_err(FromEnvError::Migrations)?;

        Self::from_urls_and_env(url, read_url, migrations)
    }

    /// Create config from environment variables, for a caller that was
    /// given the unified URLs: `unified_database_url` and
    /// `unified_migrations_database_url` stand in for
    /// `WAYMARK_DATABASE_URL` and `WAYMARK_MIGRATIONS_DATABASE_URL`, which
    /// are not read. The store's own variables are read as
    /// [`ReadWriteMigrate::from_env`] reads them.
    pub fn from_env_with_unified_urls(
        unified_database_url: &SecretString,
        unified_migrations_database_url: &SecretString,
    ) -> Result<Self, FromEnvError> {
        let url = waymark_postgres_config::database_url::from_env_or_unified(
            crate::DATABASE_URL_VARIABLE,
            unified_database_url,
        )
        .map_err(FromEnvError::DatabaseUrl)?;
        let read_url =
            crate::read_url_from_env_with_default(&url).map_err(FromEnvError::ReadDatabaseUrl)?;
        let migrations = waymark_migrations_config::RunOrCheck::from_env(
            crate::MIGRATIONS_SETTINGS_DATABASE,
            || {
                waymark_postgres_config::database_url::migrations_from_env_or_unified(
                    crate::MIGRATIONS_DATABASE_URL_VARIABLE,
                    crate::DATABASE_URL_VARIABLE,
                    unified_migrations_database_url,
                )
            },
            || Ok(url.clone()),
        )
        .map_err(FromEnvError::Migrations)?;

        Self::from_urls_and_env(url, read_url, migrations)
    }

    /// Dispatch a database URL to its backend by scheme, with the URL the
    /// backend is read through, and `migrations` with the URL of their
    /// connection, reading the backend's own variables from the
    /// environment.
    pub fn from_urls_and_env(
        url: SecretString,
        read_url: SecretString,
        migrations: waymark_migrations_config::RunOrCheck<SecretString>,
    ) -> Result<Self, FromEnvError> {
        let write_scheme = scheme(&url);
        let read_scheme = scheme(&read_url);
        let migrations_scheme = scheme(match &migrations {
            waymark_migrations_config::RunOrCheck::Run(run) => &run.connection,
            waymark_migrations_config::RunOrCheck::Check(check) => &check.connection,
        });

        let Some(write_backend) = backend(&write_scheme) else {
            return Err(FromEnvError::UnsupportedScheme {
                scheme: write_scheme,
            });
        };

        match (
            write_backend,
            backend(&read_scheme),
            backend(&migrations_scheme),
        ) {
            (Backend::Postgres, Some(Backend::Postgres), Some(Backend::Postgres)) => {
                let config =
                    waymark_observability_store_postgres_config::ReadWriteMigrate::from_urls_and_env(
                        url,
                        read_url,
                        migrations,
                    )
                    .map_err(FromEnvError::Postgres)?;
                Ok(Self::Postgres(config))
            }
            (Backend::Postgres, None, _) => Err(FromEnvError::ReadSchemeDiffers {
                write: write_scheme,
                read: read_scheme,
            }),
            (Backend::Postgres, Some(Backend::Postgres), None) => {
                Err(FromEnvError::MigrationsSchemeDiffers {
                    write: write_scheme,
                    migrations: migrations_scheme,
                })
            }
        }
    }
}
