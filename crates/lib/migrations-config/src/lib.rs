//! What a node does with a database's migrations at startup, and how they
//! run, as the database's variables have it.
//!
//! Each setting comes from the database's own variable,
//! `WAYMARK_<DATABASE>_MIGRATIONS_<SETTING>`, and from the shared
//! `WAYMARK_MIGRATIONS_<SETTING>` when that is not set; a setting set in
//! neither has its default:
//!
//! | Setting | Values | Default |
//! | --- | --- | --- |
//! | `AUTO_RUN` | `true`: a node runs the migrations; `false`: it checks them | `true` |
//! | `TRANSACTION_MODE` | `whole-run`, `unmanaged` | `whole-run` |
//! | `RUN_LOCK_TIMEOUT_MS` | `no-timeout`, or a number of milliseconds; `0` takes the run lock only when it is free | `no-timeout` |
//!
//! The connections are not this crate's: the config of each database
//! gives them, for the backend the database is on.

#![warn(missing_docs)]

use waymark_migrations_engine::run_flow::{Params, RunLockTimeout, TransactionMode};

/// The setting of whether a node runs the migrations.
const AUTO_RUN: &str = "AUTO_RUN";

/// The setting of the run's transaction mode.
const TRANSACTION_MODE: &str = "TRANSACTION_MODE";

/// The setting of the run's run lock timeout.
const RUN_LOCK_TIMEOUT_MS: &str = "RUN_LOCK_TIMEOUT_MS";

/// The value of the run lock timeout setting that sets no timeout of the
/// run's own.
const NO_TIMEOUT: &str = "no-timeout";

/// How a database's migrations run: at a node's startup, or in a run of
/// the migrations tool.
#[derive(Debug, Clone)]
pub struct Run<Connection> {
    /// The connection the migrations run through.
    pub connection: Connection,

    /// What the run does about transactions.
    pub transaction_mode: TransactionMode,

    /// How long the run waits at most for the run lock.
    pub run_lock_timeout: RunLockTimeout,
}

/// How a node checks a database's migrations instead of running them.
#[derive(Debug, Clone)]
pub struct Check<Connection> {
    /// The connection the migrations are checked through.
    pub connection: Connection,
}

/// What a node does with a database's migrations at startup.
#[derive(Debug, Clone)]
pub enum RunOrCheck<Connection> {
    /// It runs the pending migrations.
    Run(Run<Connection>),

    /// It checks that the database is migrated exactly to its build's
    /// migrations, and refuses to start otherwise.
    Check(Check<Connection>),
}

/// The error of reading one variable from the environment.
pub type ReadError = envfury::Error<envfury::ValueError<core::convert::Infallible>>;

/// The error of reading one flag variable, `true` or `false`, from the
/// environment.
pub type ReadFlagError = envfury::Error<envfury::ValueError<core::str::ParseBoolError>>;

/// Error of reading the migrations settings of a database.
#[derive(Debug, thiserror::Error)]
pub enum FromEnvError {
    /// A variable could not be read.
    #[error("reading a migrations variable: {0}")]
    Read(#[source] ReadError),

    /// The auto-run setting could not be read: its value is not `true` or
    /// `false`, or is not Unicode.
    #[error("reading the auto-run setting: {0}")]
    AutoRun(#[source] ReadFlagError),

    /// The transaction mode setting is not one of its values.
    #[error("{variable} is `whole-run` or `unmanaged`, not {value:?}")]
    TransactionMode {
        /// The variable the value came from.
        variable: String,

        /// The value.
        value: String,
    },

    /// The run lock timeout setting is not one of its values.
    #[error("{variable} is `no-timeout` or a number of milliseconds, not {value:?}: {error}")]
    RunLockTimeout {
        /// The variable the value came from.
        variable: String,

        /// The value.
        value: String,

        /// Why it is not a number of milliseconds.
        #[source]
        error: std::num::ParseIntError,
    },
}

/// Error returned by [`RunOrCheck::from_env`].
#[derive(Debug, thiserror::Error)]
pub enum RunOrCheckFromEnvError<ConnectionError> {
    /// The migrations settings could not be read.
    #[error("settings: {0}")]
    Settings(#[source] FromEnvError),

    /// The connection the migrations run through could not be told.
    #[error("the connection the migrations run through: {0}")]
    RunConnection(#[source] ConnectionError),

    /// The connection the migrations are checked through could not be
    /// told.
    #[error("the connection the migrations are checked through: {0}")]
    CheckConnection(#[source] ConnectionError),
}

/// The variables of the setting `setting` of the database `database`, in
/// the order they are looked at: the database's own, then the shared one.
fn variables(database: &str, setting: &str) -> [String; 2] {
    [
        format!("WAYMARK_{database}_MIGRATIONS_{setting}"),
        format!("WAYMARK_MIGRATIONS_{setting}"),
    ]
}

/// The first of the variables of the setting `setting` of the database
/// `database` that `read` finds set, with its value; `None` when neither
/// is. The variable after it is not read.
fn read_setting(
    database: &str,
    setting: &str,
    read: &mut impl FnMut(String) -> Result<Option<String>, ReadError>,
) -> Result<Option<(String, String)>, FromEnvError> {
    for variable in variables(database, setting) {
        if let Some(value) = read(variable.clone()).map_err(FromEnvError::Read)? {
            return Ok(Some((variable, value)));
        }
    }

    Ok(None)
}

/// Whether a node runs the migrations of the database `database`, as
/// `read_flag` finds the auto-run setting: the first of its variables that
/// is set, and `true` when neither is.
fn auto_run(
    database: &str,
    read_flag: &mut impl FnMut(String) -> Result<Option<bool>, ReadFlagError>,
) -> Result<bool, FromEnvError> {
    for variable in variables(database, AUTO_RUN) {
        if let Some(auto_run) = read_flag(variable).map_err(FromEnvError::AutoRun)? {
            return Ok(auto_run);
        }
    }

    Ok(true)
}

/// The transaction mode `value` spells, the value of `variable`.
fn parse_transaction_mode(
    variable: String,
    value: String,
) -> Result<TransactionMode, FromEnvError> {
    match value.as_str() {
        "whole-run" => Ok(TransactionMode::WholeRun),
        "unmanaged" => Ok(TransactionMode::Unmanaged),
        _ => Err(FromEnvError::TransactionMode { variable, value }),
    }
}

/// The run lock timeout `value` spells, the value of `variable`.
fn parse_run_lock_timeout(variable: String, value: String) -> Result<RunLockTimeout, FromEnvError> {
    if value == NO_TIMEOUT {
        return Ok(RunLockTimeout::NoTimeout);
    }

    match value.parse() {
        Ok(millis) => Ok(RunLockTimeout::Set(std::time::Duration::from_millis(
            millis,
        ))),
        Err(error) => Err(FromEnvError::RunLockTimeout {
            variable,
            value,
            error,
        }),
    }
}

/// The run of the database `database` through `connection`, as `read`
/// finds its settings.
fn run<Connection>(
    database: &str,
    connection: Connection,
    read: &mut impl FnMut(String) -> Result<Option<String>, ReadError>,
) -> Result<Run<Connection>, FromEnvError> {
    let transaction_mode = match read_setting(database, TRANSACTION_MODE, read)? {
        Some((variable, value)) => parse_transaction_mode(variable, value)?,
        None => TransactionMode::WholeRun,
    };

    let run_lock_timeout = match read_setting(database, RUN_LOCK_TIMEOUT_MS, read)? {
        Some((variable, value)) => parse_run_lock_timeout(variable, value)?,
        None => RunLockTimeout::NoTimeout,
    };

    Ok(Run {
        connection,
        transaction_mode,
        run_lock_timeout,
    })
}

impl<Connection> Run<Connection> {
    /// The run of the database `database`, `MAIN` or `OBSERVABILITY`,
    /// through `connection`, with its settings from environment
    /// variables.
    pub fn from_env(database: &str, connection: Connection) -> Result<Self, FromEnvError> {
        run(database, connection, &mut envfury::maybe)
    }

    /// The params the engine's run flow takes for this run.
    pub fn params(&self) -> Params {
        Params {
            transaction_mode: self.transaction_mode,
            run_lock_timeout: self.run_lock_timeout.clone(),
        }
    }

    /// The run with `map` of its connection.
    pub fn try_map_connection<Mapped, Error>(
        self,
        map: impl FnOnce(Connection) -> Result<Mapped, Error>,
    ) -> Result<Run<Mapped>, Error> {
        let Self {
            connection,
            transaction_mode,
            run_lock_timeout,
        } = self;

        Ok(Run {
            connection: map(connection)?,
            transaction_mode,
            run_lock_timeout,
        })
    }
}

/// What a node does with the migrations of the database `database`, as
/// `read` and `read_flag` find its settings; the connection comes from
/// `run_connection` or from `check_connection`, and the other one is not
/// called.
fn run_or_check<Connection, ConnectionError>(
    database: &str,
    run_connection: impl FnOnce() -> Result<Connection, ConnectionError>,
    check_connection: impl FnOnce() -> Result<Connection, ConnectionError>,
    read: &mut impl FnMut(String) -> Result<Option<String>, ReadError>,
    read_flag: &mut impl FnMut(String) -> Result<Option<bool>, ReadFlagError>,
) -> Result<RunOrCheck<Connection>, RunOrCheckFromEnvError<ConnectionError>> {
    if !auto_run(database, read_flag).map_err(RunOrCheckFromEnvError::Settings)? {
        let connection = check_connection().map_err(RunOrCheckFromEnvError::CheckConnection)?;

        return Ok(RunOrCheck::Check(Check { connection }));
    }

    let connection = run_connection().map_err(RunOrCheckFromEnvError::RunConnection)?;
    let run = run(database, connection, read).map_err(RunOrCheckFromEnvError::Settings)?;

    Ok(RunOrCheck::Run(run))
}

impl<Connection> RunOrCheck<Connection> {
    /// What a node does with the migrations of the database `database`,
    /// `MAIN` or `OBSERVABILITY`, with its settings from environment
    /// variables.
    ///
    /// The auto-run setting is read first. When it is `true`, the
    /// connection comes from `run_connection` and the run's settings are
    /// read; when it is `false`, the connection comes from
    /// `check_connection`, and nothing else of the migrations is read:
    /// neither the run's settings nor what `run_connection` would read.
    pub fn from_env<ConnectionError>(
        database: &str,
        run_connection: impl FnOnce() -> Result<Connection, ConnectionError>,
        check_connection: impl FnOnce() -> Result<Connection, ConnectionError>,
    ) -> Result<Self, RunOrCheckFromEnvError<ConnectionError>> {
        run_or_check(
            database,
            run_connection,
            check_connection,
            &mut envfury::maybe,
            &mut envfury::maybe,
        )
    }

    /// The same with `map` of its connection.
    pub fn try_map_connection<Mapped, Error>(
        self,
        map: impl FnOnce(Connection) -> Result<Mapped, Error>,
    ) -> Result<RunOrCheck<Mapped>, Error> {
        match self {
            Self::Run(run) => run.try_map_connection(map).map(RunOrCheck::Run),
            Self::Check(Check { connection }) => Ok(RunOrCheck::Check(Check {
                connection: map(connection)?,
            })),
        }
    }
}

#[cfg(test)]
mod tests;
