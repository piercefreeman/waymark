//! What the migrations of a database refuse to go on with, told apart
//! from what fails.

use waymark_migrations_engine::migrations_comparison::ConflictError;

/// A database the migrations do not go on with: it was reached and read,
/// and it is not as the migrations need it.
#[derive(Debug)]
pub enum Refusal {
    /// The database does not meet an assertion of the migrations engine.
    AssertionViolated {
        /// Which assertion the database does not meet.
        assertion: &'static str,

        /// What is wrong, in the assertion's words.
        message: String,
    },

    /// A migration is marked as started and not as finished.
    Dirty {
        /// The version of the migration.
        version: u32,
    },

    /// The migrations ledger conflicts with the migrations of this build.
    LedgerMismatch {
        /// The conflict, in words.
        detail: String,
    },
}

/// An error of a database's migrations that is a refusal or a failure.
pub trait ToRefusal {
    /// The refusal the error is; `None` when it is a failure.
    fn to_refusal(&self) -> Option<Refusal>;
}

/// The refusal a conflict of the migrations ledger with the migrations is.
fn conflict_refusal(conflict: &ConflictError) -> Refusal {
    match conflict {
        ConflictError::Dirty { version } => Refusal::Dirty {
            version: version.to_raw(),
        },
        ConflictError::UnknownApplied { .. }
        | ConflictError::RevisionMismatch { .. }
        | ConflictError::AppliedOutOfOrder { .. } => Refusal::LedgerMismatch {
            detail: conflict.to_string(),
        },
    }
}

impl<CheckError> ToRefusal
    for waymark_migrations_engine::migrations_engine_assertions::Error<CheckError>
{
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::Violated(violation) => Some(Refusal::AssertionViolated {
                assertion: violation.assertion,
                message: violation.message.clone(),
            }),
            Self::Check(_) => None,
        }
    }
}

impl<
    AssertionError,
    TakeRunLockError,
    TakeRunLockWithTimeoutError,
    ReleaseRunLockError,
    ReadLedgerError,
    CreateLedgerError,
    BeginError,
    CommitError,
    RunMigrationsError,
> ToRefusal
    for waymark_migrations_engine::run_flow::Error<
        AssertionError,
        TakeRunLockError,
        TakeRunLockWithTimeoutError,
        ReleaseRunLockError,
        ReadLedgerError,
        CreateLedgerError,
        BeginError,
        CommitError,
        RunMigrationsError,
    >
{
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::Assertions(error) => error.to_refusal(),
            Self::Conflict(conflict) => Some(conflict_refusal(conflict)),
            Self::TakeRunLock(_)
            | Self::TakeRunLockWithTimeout(_)
            | Self::ReadLedger(_)
            | Self::CreateLedger(_)
            | Self::TransactionUnsupported { .. }
            | Self::Begin(_)
            | Self::RunMigrations(_)
            | Self::Commit(_)
            | Self::ReleaseRunLock(_) => None,
        }
    }
}

impl<AssertionError, ReadLedgerError> ToRefusal
    for waymark_migrations_engine::migrations_status::Error<AssertionError, ReadLedgerError>
{
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::Assertions(error) => error.to_refusal(),
            Self::Conflict(conflict) => Some(conflict_refusal(conflict)),
            Self::ReadLedger(_) => None,
        }
    }
}

impl ToRefusal for waymark_backend_postgres_migrations::RunError {
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::RunFlow(error) => error.to_refusal(),
            Self::MigrationsOrder(_) => None,
        }
    }
}

impl ToRefusal for waymark_backend_postgres_migrations::StatusError {
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::StatusFlow(error) => error.to_refusal(),
            Self::MigrationsOrder(_) => None,
        }
    }
}

impl ToRefusal for waymark_observability_store_postgres_migrations::RunError {
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::RunFlow(error) => error.to_refusal(),
            Self::MigrationsOrder(_) => None,
        }
    }
}

impl ToRefusal for waymark_observability_store_postgres_migrations::StatusError {
    fn to_refusal(&self) -> Option<Refusal> {
        match self {
            Self::StatusFlow(error) => error.to_refusal(),
            Self::MigrationsOrder(_) => None,
        }
    }
}

#[cfg(test)]
mod tests;
