//! Tests that the labels the report carries are the spellings the command
//! line takes.

use clap::Parser as _;

use super::{Cli, Command, Database};

/// The command line of the tool with `database` and `command`, as parsed.
fn parse(database: &str, command: &[&str]) -> Cli {
    let arguments = ["waymark-migrate", database]
        .into_iter()
        .chain(command.iter().copied());

    Cli::try_parse_from(arguments).expect("the command line parses")
}

#[test]
fn database_labels_are_the_spellings_the_command_line_takes() {
    for (spelling, database) in [
        ("main-database", Database::MainDatabase),
        ("observability-store", Database::ObservabilityStore),
    ] {
        let parsed = parse(spelling, &["status"]);

        assert_eq!(parsed.database.label(), spelling);
        assert_eq!(database.label(), spelling);
    }
}

#[test]
fn command_labels_are_the_spellings_the_command_line_takes() {
    for (command, label) in [
        (&["status"][..], "status"),
        (&["check"][..], "check"),
        (&["run"][..], "run"),
    ] {
        let parsed = parse("main-database", command);

        assert_eq!(parsed.command.label(), label);
        assert!(matches!(
            (&parsed.command, label),
            (Command::Status, "status") | (Command::Check, "check") | (Command::Run, "run")
        ));
    }
}
