use super::*;

/// `body` as the one line the tool writes for it.
fn line(command: &'static str, body: Body) -> String {
    serde_json::to_string(&Report {
        database: "main-database",
        command,
        body,
    })
    .expect("the report serializes")
}

/// The exit code `exit` stands for.
fn code(exit: Exit) -> u8 {
    exit.code()
}

#[test]
fn a_pending_status_lists_the_migrations_that_are_not_applied() {
    let line = line(
        "status",
        Body::Status(Status::Pending {
            applied: 26,
            pending: vec![PendingMigration {
                version: 27,
                description: "id map tables".to_owned(),
            }],
        }),
    );

    assert_eq!(
        line,
        r#"{"database":"main-database","command":"status","status":"pending","applied":26,"pending":[{"version":27,"description":"id map tables"}]}"#
    );
}

#[test]
fn a_run_reports_its_outcome_beside_the_database_and_the_command() {
    assert_eq!(
        line("run", Body::Run(Run::NothingPending)),
        r#"{"database":"main-database","command":"run","outcome":"nothing_pending"}"#
    );
    assert_eq!(
        line("run", Body::Run(Run::Applied { migrations: 2 })),
        r#"{"database":"main-database","command":"run","outcome":"applied","migrations":2}"#
    );
    assert_eq!(
        line("run", Body::Run(Run::Dirty { version: 3 })),
        r#"{"database":"main-database","command":"run","outcome":"dirty","version":3}"#
    );
}

#[test]
fn a_failed_command_reports_its_error() {
    assert_eq!(
        line(
            "check",
            Body::Error {
                error: "config: main database: database url: missing".to_owned(),
            }
        ),
        r#"{"database":"main-database","command":"check","error":"config: main database: database url: missing"}"#
    );
}

#[test]
fn check_exits_with_what_keeps_the_database_from_being_migrated_exactly() {
    let pending = || {
        vec![PendingMigration {
            version: 2,
            description: "two".to_owned(),
        }]
    };

    assert_eq!(code(check_exit(&Status::UpToDate { applied: 2 })), 0);
    assert_eq!(
        code(check_exit(&Status::NotSetUp { pending: pending() })),
        3
    );
    assert_eq!(
        code(check_exit(&Status::Pending {
            applied: 1,
            pending: pending(),
        })),
        3
    );
    assert_eq!(code(check_exit(&Status::Dirty { version: 2 })), 4);
    assert_eq!(
        code(check_exit(&Status::LedgerMismatch {
            detail: "another revision".to_owned(),
        })),
        5
    );
}

#[test]
fn run_exits_with_what_kept_it_from_applying() {
    assert_eq!(code(run_exit(&Run::NothingPending)), 0);
    assert_eq!(code(run_exit(&Run::Applied { migrations: 1 })), 0);
    assert_eq!(code(run_exit(&Run::Dirty { version: 2 })), 4);
    assert_eq!(
        code(run_exit(&Run::LedgerMismatch {
            detail: "another revision".to_owned(),
        })),
        5
    );
    assert_eq!(
        code(run_exit(&Run::AssertionViolated {
            assertion: "ours",
            message: "it is theirs".to_owned(),
        })),
        6
    );
}

#[test]
fn violated_assertion_is_reported_with_the_assertion_and_its_message() {
    let status = Status::AssertionViolated {
        assertion: "ours",
        message: "it is theirs".to_owned(),
    };

    assert_eq!(code(check_exit(&status)), 6);
    assert_eq!(
        line("check", Body::Status(status)),
        r#"{"database":"main-database","command":"check","status":"assertion_violated","assertion":"ours","message":"it is theirs"}"#
    );
    assert_eq!(
        line(
            "run",
            Body::Run(Run::AssertionViolated {
                assertion: "ours",
                message: "it is theirs".to_owned(),
            })
        ),
        r#"{"database":"main-database","command":"run","outcome":"assertion_violated","assertion":"ours","message":"it is theirs"}"#
    );
}
