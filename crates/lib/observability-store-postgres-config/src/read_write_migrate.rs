//! A Postgres observability store that is written, read and migrated.

use waymark_migrations_config::RunOrCheck;
use waymark_secret_string::SecretString;

use waymark_postgres_config::{connection, pool};

use crate::profiles;

/// Configuration for a Postgres observability store that is written,
/// read and migrated.
#[derive(Debug, Clone)]
pub struct ReadWriteMigrate {
    /// The pool the sinks and the retention sweeps write through.
    pub write: pool::Config,

    /// The pool the query backends read through. Its URL may point at the
    /// same database as the write pool's, or at a read replica of it.
    pub read: pool::Config,

    /// What a node does with the migrations at startup, through a
    /// connection of their own. A run's connection goes to the URL the
    /// migrations run through, which may carry other credentials than the
    /// write pool's, with the rights the migrations need; a check's goes
    /// to the write pool's URL. Either has the statement timeout of the
    /// migrations connection.
    pub migrations: RunOrCheck<waymark_postgres_config::connection::Config>,
}

/// Error returned when reading a [`ReadWriteMigrate`] from the environment.
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The write pool's config could not be read.
    #[error("write pool: {0}")]
    Write(#[source] pool::FromUrlAndEnvError),

    /// The read pool's config could not be read.
    #[error("read pool: {0}")]
    Read(#[source] pool::FromUrlAndEnvError),

    /// The migrations connection's config could not be read.
    #[error("migrations connection: {0}")]
    MigrationsConnection(#[source] connection::FromUrlAndEnvError),
}

impl ReadWriteMigrate {
    /// Create config from environment variables, for the store written
    /// at `write_url` and read at `read_url`, with `migrations` and the URL
    /// of their connection.
    pub fn from_urls_and_env(
        write_url: SecretString,
        read_url: SecretString,
        migrations: RunOrCheck<SecretString>,
    ) -> Result<Self, FromEnvError> {
        let write = pool::Config::from_url_and_env::<profiles::WritePool>(write_url)
            .map_err(FromEnvError::Write)?;
        let read = pool::Config::from_url_and_env::<profiles::ReadPool>(read_url)
            .map_err(FromEnvError::Read)?;
        let migrations =
            migrations
                .try_map_connection(
                    waymark_postgres_config::connection::Config::from_url_and_env::<
                        profiles::Migrations,
                    >,
                )
                .map_err(FromEnvError::MigrationsConnection)?;

        Ok(Self {
            write,
            read,
            migrations,
        })
    }
}
