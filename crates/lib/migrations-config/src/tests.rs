//! Tests of reading the migrations settings, with a map standing in for
//! the environment.

use std::cell::RefCell;
use std::collections::BTreeMap;

use waymark_migrations_engine::run_flow::{RunLockTimeout, TransactionMode};

use super::{
    FromEnvError, ReadError, ReadFlagError, RunOrCheck, RunOrCheckFromEnvError, run, run_or_check,
};

/// A reader of `set`, standing in for the environment, that records the
/// variables it reads into `read`.
fn reader<'a>(
    set: &'a BTreeMap<&'static str, &'static str>,
    read: &'a RefCell<Vec<String>>,
) -> impl FnMut(String) -> Result<Option<String>, ReadError> + 'a {
    move |variable| {
        let value = set.get(variable.as_str()).map(|value| (*value).to_owned());
        read.borrow_mut().push(variable);

        Ok(value)
    }
}

/// A reader of the flags of `set`, parsing them as `envfury` does, that
/// records the variables it reads into `read`.
fn flag_reader<'a>(
    set: &'a BTreeMap<&'static str, &'static str>,
    read: &'a RefCell<Vec<String>>,
) -> impl FnMut(String) -> Result<Option<bool>, ReadFlagError> + 'a {
    move |variable| {
        let value = set.get(variable.as_str()).copied();
        read.borrow_mut().push(variable.clone());

        value
            .map(str::parse)
            .transpose()
            .map_err(|error| envfury::Error::new(variable, envfury::ValueError::Parse(error)))
    }
}

/// What a node does with the main database's migrations with `set`
/// standing in for the environment, the connections being `"run"` and
/// `"check"`; and the variables read.
fn main_database(
    set: &[(&'static str, &'static str)],
) -> (
    Result<RunOrCheck<&'static str>, RunOrCheckFromEnvError<core::convert::Infallible>>,
    Vec<String>,
) {
    let set: BTreeMap<_, _> = set.iter().copied().collect();
    let read = RefCell::new(Vec::new());

    let run_or_check = run_or_check(
        "MAIN",
        || Ok("run"),
        || Ok("check"),
        &mut reader(&set, &read),
        &mut flag_reader(&set, &read),
    );

    (run_or_check, read.into_inner())
}

#[test]
fn nothing_set_runs_in_one_transaction_waiting_for_the_run_lock() {
    let (run_or_check, _read) = main_database(&[]);

    let Ok(RunOrCheck::Run(run)) = run_or_check else {
        panic!("the migrations run");
    };
    assert_eq!(run.connection, "run");
    assert!(matches!(run.transaction_mode, TransactionMode::WholeRun));
    assert!(matches!(run.run_lock_timeout, RunLockTimeout::NoTimeout));
}

#[test]
fn auto_run_off_checks_and_reads_nothing_else() {
    let (run_or_check, read) = main_database(&[
        ("WAYMARK_MAIN_MIGRATIONS_AUTO_RUN", "false"),
        // Not read: a value no setting has.
        ("WAYMARK_MAIN_MIGRATIONS_TRANSACTION_MODE", "sometimes"),
    ]);

    let Ok(RunOrCheck::Check(check)) = run_or_check else {
        panic!("the migrations are checked");
    };
    assert_eq!(check.connection, "check");
    assert_eq!(read, ["WAYMARK_MAIN_MIGRATIONS_AUTO_RUN"]);
}

#[test]
fn auto_run_off_does_not_tell_the_run_connection() {
    let set = BTreeMap::from([("WAYMARK_MIGRATIONS_AUTO_RUN", "false")]);
    let read = RefCell::new(Vec::new());

    let run_or_check = run_or_check(
        "MAIN",
        || Err("the migrations URL is not set"),
        || Ok("check"),
        &mut reader(&set, &read),
        &mut flag_reader(&set, &read),
    );

    assert!(matches!(run_or_check, Ok(RunOrCheck::Check(_))));
}

#[test]
fn database_setting_comes_before_the_shared_one() {
    let (run_or_check, _read) = main_database(&[
        ("WAYMARK_MAIN_MIGRATIONS_TRANSACTION_MODE", "unmanaged"),
        ("WAYMARK_MIGRATIONS_TRANSACTION_MODE", "whole-run"),
        ("WAYMARK_MIGRATIONS_RUN_LOCK_TIMEOUT_MS", "1500"),
    ]);

    let Ok(RunOrCheck::Run(run)) = run_or_check else {
        panic!("the migrations run");
    };
    assert!(matches!(run.transaction_mode, TransactionMode::Unmanaged));
    assert!(matches!(
        run.run_lock_timeout,
        RunLockTimeout::Set(timeout) if timeout == std::time::Duration::from_millis(1500)
    ));
}

#[test]
fn every_value_can_be_set_explicitly() {
    for (set, transaction_mode, run_lock_timeout) in [
        (
            [
                ("WAYMARK_MIGRATIONS_AUTO_RUN", "true"),
                ("WAYMARK_MIGRATIONS_TRANSACTION_MODE", "whole-run"),
                ("WAYMARK_MIGRATIONS_RUN_LOCK_TIMEOUT_MS", "no-timeout"),
            ],
            "whole-run",
            None,
        ),
        (
            [
                ("WAYMARK_MIGRATIONS_AUTO_RUN", "true"),
                ("WAYMARK_MIGRATIONS_TRANSACTION_MODE", "unmanaged"),
                ("WAYMARK_MIGRATIONS_RUN_LOCK_TIMEOUT_MS", "0"),
            ],
            "unmanaged",
            Some(0),
        ),
    ] {
        let (run_or_check, _read) = main_database(&set);

        let Ok(RunOrCheck::Run(run)) = run_or_check else {
            panic!("the migrations run: {set:?}");
        };
        assert_eq!(
            match run.transaction_mode {
                TransactionMode::WholeRun => "whole-run",
                TransactionMode::Unmanaged => "unmanaged",
            },
            transaction_mode
        );
        assert_eq!(
            match run.run_lock_timeout {
                RunLockTimeout::NoTimeout => None,
                RunLockTimeout::Set(timeout) => Some(timeout.as_millis()),
            },
            run_lock_timeout
        );
    }
}

#[test]
fn values_out_of_their_settings_are_refused_with_the_variable() {
    for (set, message) in [
        (
            ("WAYMARK_MAIN_MIGRATIONS_AUTO_RUN", "yes"),
            "settings: reading the auto-run setting: error reading \
             WAYMARK_MAIN_MIGRATIONS_AUTO_RUN env var: unable to parse: provided string was not \
             `true` or `false`",
        ),
        (
            ("WAYMARK_MIGRATIONS_TRANSACTION_MODE", "whole_run"),
            "settings: WAYMARK_MIGRATIONS_TRANSACTION_MODE is `whole-run` or `unmanaged`, not \
             \"whole_run\"",
        ),
        (
            ("WAYMARK_MAIN_MIGRATIONS_RUN_LOCK_TIMEOUT_MS", "forever"),
            "settings: WAYMARK_MAIN_MIGRATIONS_RUN_LOCK_TIMEOUT_MS is `no-timeout` or a number of \
             milliseconds, not \"forever\": invalid digit found in string",
        ),
    ] {
        let (run_or_check, _read) = main_database(&[set]);

        let Err(error) = run_or_check else {
            panic!("{set:?} is refused");
        };
        assert_eq!(error.to_string(), message);
    }
}

#[test]
fn run_of_the_tool_reads_the_run_settings_alone() {
    let set = BTreeMap::from([
        ("WAYMARK_OBSERVABILITY_MIGRATIONS_AUTO_RUN", "false"),
        (
            "WAYMARK_OBSERVABILITY_MIGRATIONS_TRANSACTION_MODE",
            "unmanaged",
        ),
    ]);
    let read = RefCell::new(Vec::new());

    let run = run("OBSERVABILITY", "run", &mut reader(&set, &read)).expect("the settings are read");

    assert!(matches!(run.transaction_mode, TransactionMode::Unmanaged));
    assert!(
        !read
            .into_inner()
            .iter()
            .any(|variable| variable.ends_with("AUTO_RUN"))
    );
}

#[test]
fn transaction_mode_spellings_are_the_ones_documented() {
    for (value, unmanaged) in [("whole-run", false), ("unmanaged", true)] {
        let mode = super::parse_transaction_mode("V".to_owned(), value.to_owned())
            .expect("the value is a transaction mode");

        assert_eq!(matches!(mode, TransactionMode::Unmanaged), unmanaged);
    }

    assert!(matches!(
        super::parse_transaction_mode("V".to_owned(), "Unmanaged".to_owned()),
        Err(FromEnvError::TransactionMode { .. })
    ));
}
