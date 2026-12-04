//! The main database, only checked.

use waymark_postgres_config::connection;
use waymark_secret_string::SecretString;

use crate::UrlFromEnvError;
use crate::profiles;

/// Configuration for the main database, only checked: the connection its
/// migrations check runs through, and nothing else.
#[derive(Debug, Clone)]
pub struct CheckOnly {
    /// The connection the migrations check runs through, to the database's
    /// URL; its statement timeout is the migrations connection's.
    pub migrations_check: connection::Config,
}

/// Error returned by [`CheckOnly::from_env`].
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// The database URL could not be read.
    #[error("database url: {0}")]
    DatabaseUrl(#[source] UrlFromEnvError),

    /// The migrations check connection's config could not be read.
    #[error("migrations check connection: {0}")]
    MigrationsCheck(#[source] connection::FromUrlAndEnvError),
}

impl CheckOnly {
    /// Create config from environment variables.
    pub fn from_env() -> Result<Self, FromEnvError> {
        let url = crate::url_from_env().map_err(FromEnvError::DatabaseUrl)?;

        Self::from_url_and_env(url).map_err(FromEnvError::MigrationsCheck)
    }

    /// Create config for the database at `url`, with the rest from
    /// environment variables. [`ReadWriteOnly`](crate::ReadWriteOnly) makes
    /// its migrations check connection here too, so it and `waymark-migrate`
    /// check through the same one.
    pub fn from_url_and_env(url: SecretString) -> Result<Self, connection::FromUrlAndEnvError> {
        let migrations_check = connection::Config::from_url_and_env::<profiles::Migrations>(url)?;

        Ok(Self { migrations_check })
    }
}
