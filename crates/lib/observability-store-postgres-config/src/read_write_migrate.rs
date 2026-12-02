//! A Postgres observability store that is written, read and migrated.

use waymark_secret_string::SecretString;

use crate::profiles;

/// Configuration for a Postgres observability store that is written,
/// read and migrated.
#[derive(Debug, Clone)]
pub struct ReadWriteMigrate {
    /// The pool the sinks and the retention sweeps write through.
    pub write: waymark_postgres_config::pool::Config,

    /// The pool the query backends read through. Its URL may point at the
    /// same database as the write pool's, or at a read replica of it.
    pub read: waymark_postgres_config::pool::Config,

    /// What a node does with the migrations at startup, through a
    /// connection of their own. A run's connection goes to the URL the
    /// migrations run through, which may carry other credentials than the
    /// write pool's, with the rights the migrations need; a check's goes
    /// to the write pool's URL. Either has the statement timeout of the
    /// migrations connection.
    pub migrations:
        waymark_migrations_config::RunOrCheck<waymark_postgres_config::connection::Config>,
}

/// Error returned when reading a [`ReadWriteMigrate`] from the environment.
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The write pool's config could not be read.
    #[error("write pool: {0}")]
    Write(#[source] waymark_postgres_config::pool::FromUrlAndEnvError),

    /// The read pool's config could not be read.
    #[error("read pool: {0}")]
    Read(#[source] waymark_postgres_config::pool::FromUrlAndEnvError),

    /// The migrations connection's config could not be read.
    #[error("migrations connection: {0}")]
    MigrationsConnection(#[source] waymark_postgres_config::connection::FromUrlAndEnvError),
}

impl ReadWriteMigrate {
    /// Create config from environment variables, for the store written
    /// at `write_url` and read at `read_url`, with `migrations` and the URL
    /// of their connection.
    pub fn from_urls_and_env(
        write_url: SecretString,
        read_url: SecretString,
        migrations: waymark_migrations_config::RunOrCheck<SecretString>,
    ) -> Result<Self, FromEnvError> {
        let write = waymark_postgres_config::pool::Config::from_url_and_env::<profiles::WritePool>(
            write_url,
        )
        .map_err(FromEnvError::Write)?;
        let read =
            waymark_postgres_config::pool::Config::from_url_and_env::<profiles::ReadPool>(read_url)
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
