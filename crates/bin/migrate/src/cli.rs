//! The command line of the tool.

/// Inspect and run the migrations of one Waymark database.
#[derive(Debug, clap::Parser)]
#[command(name = "waymark-migrate")]
pub struct Cli {
    /// The database to act on.
    #[arg(value_enum)]
    pub database: Database,

    /// What to do with its migrations.
    #[command(subcommand)]
    pub command: Command,
}

/// The databases the tool acts on, one per invocation.
// `Clone` is what `clap::ValueEnum` asks of an argument's value.
#[derive(Debug, Clone, clap::ValueEnum)]
pub enum Database {
    /// The main database.
    MainDatabase,

    /// The observability store.
    ObservabilityStore,
}

impl Database {
    /// The database as the command line and the report spell it.
    pub fn label(&self) -> &'static str {
        match self {
            Self::MainDatabase => "main-database",
            Self::ObservabilityStore => "observability-store",
        }
    }
}

/// What the tool does with the migrations of the database.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Report how the database stands against this build's migrations.
    /// Nothing is written.
    Status,

    /// Report the same, and exit with a code that tells whether the
    /// database is migrated exactly to this build's migrations. Nothing
    /// is written.
    Check,

    /// Apply the pending migrations, as the database's run settings have
    /// it: `WAYMARK_<DATABASE>_MIGRATIONS_TRANSACTION_MODE` and
    /// `WAYMARK_<DATABASE>_MIGRATIONS_RUN_LOCK_TIMEOUT_MS`, with the
    /// shared `WAYMARK_MIGRATIONS_*` behind them. `whole-run`, the
    /// default, applies every pending migration in one transaction, and
    /// fails before applying any of them when one cannot run in a
    /// transaction; `unmanaged` runs each migration with no transaction
    /// around it.
    Run,
}

impl Command {
    /// The command as the command line and the report spell it.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::Check => "check",
            Self::Run => "run",
        }
    }
}

#[cfg(test)]
mod tests;
