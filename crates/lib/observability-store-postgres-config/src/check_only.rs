//! A Postgres observability store that is only checked.

use waymark_secret_string::SecretString;

use waymark_postgres_config::connection;

use crate::profiles;

/// Configuration for a Postgres observability store that is only checked:
/// the connection its migrations check runs through, and nothing else.
#[derive(Debug, Clone)]
pub struct CheckOnly {
    /// The connection the migrations check runs through, to the store's
    /// URL; its statement timeout is the migrations connection's.
    pub migrations_check: connection::Config,
}

impl CheckOnly {
    /// Create config from environment variables, for the store at `url`.
    /// [`WriteOnly`](crate::WriteOnly) and [`ReadWrite`](crate::ReadWrite)
    /// make their migrations check connection here too, so they and
    /// `waymark-migrate` check through the same one.
    pub fn from_url_and_env(url: SecretString) -> Result<Self, connection::FromUrlAndEnvError> {
        let migrations_check = connection::Config::from_url_and_env::<profiles::Migrations>(url)?;

        Ok(Self { migrations_check })
    }
}
