//! A Postgres observability store whose migrations are only checked.

use waymark_secret_string::SecretString;

use crate::profiles;

/// Configuration for a Postgres observability store whose migrations are
/// only checked: the connection its migrations check runs through, and
/// nothing else.
#[derive(Debug, Clone)]
pub struct CheckMigrationsOnly {
    /// The connection the migrations check runs through, to the store's
    /// URL; its statement timeout is the migrations connection's.
    pub migrations_check: waymark_postgres_config::connection::Config,
}

impl CheckMigrationsOnly {
    /// Create config from environment variables, for the store at `url`.
    /// [`WriteOnly`](crate::WriteOnly) and [`ReadWrite`](crate::ReadWrite)
    /// make their migrations check connection here too, so they and
    /// `waymark-migrate` check through the same one.
    pub fn from_url_and_env(
        url: SecretString,
    ) -> Result<Self, waymark_postgres_config::connection::FromUrlAndEnvError> {
        let migrations_check = waymark_postgres_config::connection::Config::from_url_and_env::<
            profiles::Migrations,
        >(url)?;

        Ok(Self { migrations_check })
    }
}
