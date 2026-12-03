//! The main database, whose migrations are only checked.

use waymark_secret_string::SecretString;

use crate::UrlFromEnvError;
use crate::profiles;

/// Configuration for the main database, whose migrations are only checked:
/// the connection its migrations check runs through, and nothing else.
#[derive(Debug, Clone)]
pub struct CheckMigrationsOnly {
    /// The connection the migrations check runs through, to the database's
    /// URL; its statement timeout is the migrations connection's.
    pub migrations_check: waymark_postgres_config::connection::Config,
}

/// Error returned by [`CheckMigrationsOnly::from_env`].
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The database URL could not be read.
    #[error("database url: {0}")]
    DatabaseUrl(#[source] UrlFromEnvError),

    /// The migrations check connection's config could not be read.
    #[error("migrations check connection: {0}")]
    MigrationsCheck(#[source] waymark_postgres_config::connection::FromUrlAndEnvError),
}

impl CheckMigrationsOnly {
    /// Create config from environment variables.
    pub fn from_env() -> Result<Self, FromEnvError> {
        let url = crate::url_from_env().map_err(FromEnvError::DatabaseUrl)?;

        Self::from_url_and_env(url).map_err(FromEnvError::MigrationsCheck)
    }

    /// Create config for the database at `url`, with the rest from
    /// environment variables. [`ReadWriteOnly`](crate::ReadWriteOnly) makes
    /// its migrations check connection here too, so it and `waymark-migrate`
    /// check through the same one.
    pub fn from_url_and_env(
        url: SecretString,
    ) -> Result<Self, waymark_postgres_config::connection::FromUrlAndEnvError> {
        let migrations_check = waymark_postgres_config::connection::Config::from_url_and_env::<
            profiles::Migrations,
        >(url)?;

        Ok(Self { migrations_check })
    }
}
