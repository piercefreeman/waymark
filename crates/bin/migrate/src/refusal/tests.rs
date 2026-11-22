//! Tests of telling a refusal from a failure.

use waymark_migrations_engine::migrations_comparison::{ConflictError, MigrationsOrderError};
use waymark_migrations_engine_migration::MigrationVersion;

use super::{Refusal, ToRefusal as _};

/// A status flow error none of whose parts can fail.
type StatusFlowError = waymark_migrations_engine::migrations_status::Error<
    core::convert::Infallible,
    core::convert::Infallible,
>;

/// A status flow error whose reading of the ledger can fail.
type StatusFlowReadError =
    waymark_migrations_engine::migrations_status::Error<core::convert::Infallible, &'static str>;

/// A run flow error whose reading of the ledger can fail.
type RunFlowError = waymark_migrations_engine::run_flow::Error<
    core::convert::Infallible,
    core::convert::Infallible,
    core::convert::Infallible,
    core::convert::Infallible,
    &'static str,
    core::convert::Infallible,
    core::convert::Infallible,
    core::convert::Infallible,
    core::convert::Infallible,
>;

/// A conflict that is not a migration marked as started.
fn unknown_applied() -> ConflictError {
    ConflictError::UnknownApplied {
        version: MigrationVersion::from_raw(9),
    }
}

#[test]
fn violated_assertion_is_a_refusal_with_the_words_of_the_assertion() {
    let error: StatusFlowError = waymark_migrations_engine::migrations_status::Error::Assertions(
        waymark_migrations_engine::migrations_engine_assertions::Error::Violated(
            waymark_migrations_engine_assertion::Violation {
                assertion: "ours",
                message: "the database is theirs".to_owned(),
            },
        ),
    );

    let Some(Refusal::AssertionViolated { assertion, message }) = error.to_refusal() else {
        panic!("a violated assertion is a refusal");
    };
    assert_eq!(assertion, "ours");
    assert_eq!(message, "the database is theirs");
}

#[test]
fn assertion_that_could_not_be_checked_is_a_failure() {
    let error: waymark_migrations_engine::migrations_engine_assertions::Error<&'static str> =
        waymark_migrations_engine::migrations_engine_assertions::Error::Check("no connection");

    assert!(error.to_refusal().is_none());
}

#[test]
fn migration_marked_as_started_is_a_dirty_refusal() {
    let error: StatusFlowError =
        waymark_migrations_engine::migrations_status::Error::Conflict(ConflictError::Dirty {
            version: MigrationVersion::from_raw(4),
        });

    let Some(Refusal::Dirty { version }) = error.to_refusal() else {
        panic!("a migration marked as started is a refusal");
    };
    assert_eq!(version, 4);
}

#[test]
fn other_conflict_is_a_ledger_mismatch_refusal_with_the_words_of_the_conflict() {
    let error: StatusFlowError =
        waymark_migrations_engine::migrations_status::Error::Conflict(unknown_applied());

    let Some(Refusal::LedgerMismatch { detail }) = error.to_refusal() else {
        panic!("a conflict is a refusal");
    };
    assert_eq!(detail, unknown_applied().to_string());
}

#[test]
fn ledger_that_could_not_be_read_is_a_failure() {
    let of_a_status: StatusFlowReadError =
        waymark_migrations_engine::migrations_status::Error::ReadLedger("no connection");
    let of_a_run: RunFlowError =
        waymark_migrations_engine::run_flow::Error::ReadLedger("no connection");

    assert!(of_a_status.to_refusal().is_none());
    assert!(of_a_run.to_refusal().is_none());
}

#[test]
fn run_flow_errors_are_told_apart_the_same_way() {
    let violated: RunFlowError = waymark_migrations_engine::run_flow::Error::Assertions(
        waymark_migrations_engine::migrations_engine_assertions::Error::Violated(
            waymark_migrations_engine_assertion::Violation {
                assertion: "ours",
                message: "the database is theirs".to_owned(),
            },
        ),
    );
    let conflicting: RunFlowError =
        waymark_migrations_engine::run_flow::Error::Conflict(unknown_applied());
    let unsupported: RunFlowError =
        waymark_migrations_engine::run_flow::Error::TransactionUnsupported {
            version: MigrationVersion::from_raw(3),
        };

    assert!(matches!(
        violated.to_refusal(),
        Some(Refusal::AssertionViolated { .. })
    ));
    assert!(matches!(
        conflicting.to_refusal(),
        Some(Refusal::LedgerMismatch { .. })
    ));
    assert!(unsupported.to_refusal().is_none());
}

#[test]
fn errors_of_each_database_are_told_apart_by_their_flow_errors() {
    let dirty = || ConflictError::Dirty {
        version: MigrationVersion::from_raw(4),
    };
    let unordered = || MigrationsOrderError {
        version: MigrationVersion::from_raw(2),
        previous: MigrationVersion::from_raw(3),
    };

    let main_status = waymark_backend_postgres_migrations::StatusError::StatusFlow(
        waymark_migrations_engine::migrations_status::Error::Conflict(dirty()),
    );
    let main_run = waymark_backend_postgres_migrations::RunError::RunFlow(
        waymark_migrations_engine::run_flow::Error::Conflict(dirty()),
    );
    let store_status = waymark_observability_store_postgres_migrations::StatusError::StatusFlow(
        waymark_migrations_engine::migrations_status::Error::Conflict(dirty()),
    );
    let store_run = waymark_observability_store_postgres_migrations::RunError::RunFlow(
        waymark_migrations_engine::run_flow::Error::Conflict(dirty()),
    );

    assert!(matches!(
        main_status.to_refusal(),
        Some(Refusal::Dirty { version: 4 })
    ));
    assert!(matches!(
        main_run.to_refusal(),
        Some(Refusal::Dirty { version: 4 })
    ));
    assert!(matches!(
        store_status.to_refusal(),
        Some(Refusal::Dirty { version: 4 })
    ));
    assert!(matches!(
        store_run.to_refusal(),
        Some(Refusal::Dirty { version: 4 })
    ));
    assert!(
        waymark_backend_postgres_migrations::StatusError::MigrationsOrder(unordered())
            .to_refusal()
            .is_none()
    );
    assert!(
        waymark_backend_postgres_migrations::RunError::MigrationsOrder(unordered())
            .to_refusal()
            .is_none()
    );
    assert!(
        waymark_observability_store_postgres_migrations::StatusError::MigrationsOrder(unordered())
            .to_refusal()
            .is_none()
    );
    assert!(
        waymark_observability_store_postgres_migrations::RunError::MigrationsOrder(unordered())
            .to_refusal()
            .is_none()
    );
}
