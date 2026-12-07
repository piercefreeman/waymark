//! Tests of reading the metadata header of an SQL file.

use super::{ParseError, TransactionSupport, parse};

#[test]
fn file_with_a_byte_order_mark_is_refused() {
    let Err(error) = parse("\u{feff}-- revision: widgets-1\n\nCREATE TABLE widgets (id INT);\n")
    else {
        panic!("the file starts with a byte-order mark");
    };

    assert!(matches!(error, ParseError::ByteOrderMark));
    assert_eq!(
        error.to_string(),
        "the file starts with a UTF-8 byte-order mark: save it without one"
    );
}

#[test]
fn header_with_a_revision_alone_runs_inside_a_transaction() {
    let metadata = parse("-- revision: widgets-1\n\nCREATE TABLE widgets (id INT);\n")
        .expect("the header is read");

    assert_eq!(metadata.revision, "widgets-1");
    assert!(matches!(
        metadata.transaction_support,
        TransactionSupport::Supported
    ));
}

#[test]
fn transaction_support_is_read_before_or_after_the_revision() {
    for (sql, unsupported) in [
        (
            "-- revision: widgets-label-1\n-- transaction-support: unsupported\n\nCREATE INDEX \
             CONCURRENTLY i ON t (c);\n",
            true,
        ),
        (
            "-- transaction-support: unsupported\n-- revision: widgets-label-1\n\nCREATE INDEX \
             CONCURRENTLY i ON t (c);\n",
            true,
        ),
        (
            "-- revision: widgets-label-1\n-- transaction-support:  supported \n\nSELECT 1;\n",
            false,
        ),
    ] {
        let metadata = parse(sql).expect("the header is read");

        assert_eq!(metadata.revision, "widgets-label-1");
        assert_eq!(
            matches!(
                metadata.transaction_support,
                TransactionSupport::Unsupported
            ),
            unsupported,
            "{sql:?}"
        );
    }
}

#[test]
fn header_stops_at_the_first_empty_line() {
    let metadata = parse(
        "-- revision: widgets-1\n\n-- What the migration is for.\n-- transaction-support: \
         unsupported\nSELECT 1;\n",
    )
    .expect("the header is read");

    assert_eq!(metadata.revision, "widgets-1");
    assert!(matches!(
        metadata.transaction_support,
        TransactionSupport::Supported
    ));
}

#[test]
fn header_of_a_file_without_an_empty_line_is_all_of_it() {
    let metadata = parse("-- revision: nothing-1").expect("the header is read");

    assert_eq!(metadata.revision, "nothing-1");
}

#[test]
fn revision_is_any_text_without_the_whitespace_around_it() {
    let metadata = parse("-- revision:   second take: the widgets  \r\n\r\nSELECT 1;\r\n")
        .expect("the header is read");

    assert_eq!(metadata.revision, "second take: the widgets");
}

#[test]
fn file_without_a_revision_is_refused() {
    for sql in [
        "",
        "\n-- revision: widgets-1\n",
        "-- transaction-support: unsupported\n\nSELECT 1;\n",
    ] {
        assert!(matches!(parse(sql), Err(ParseError::NoRevision)));
    }
}

#[test]
fn annotation_without_a_value_is_refused() {
    for (sql, key) in [
        ("-- revision\n", "revision"),
        ("-- revision:\n", "revision"),
        ("-- revision:   \n", "revision"),
        (
            "-- revision: widgets-1\n-- transaction-support\n",
            "transaction-support",
        ),
        (
            "-- revision: widgets-1\n-- transaction-support:\n",
            "transaction-support",
        ),
    ] {
        let Err(error @ ParseError::NoValue { .. }) = parse(sql) else {
            panic!("the annotation has no value");
        };

        let line = if key == "revision" { 1 } else { 2 };
        assert_eq!(
            error.to_string(),
            format!("line {line}: the `{key}` annotation has no value")
        );
    }
}

#[test]
fn transaction_support_of_another_value_is_refused() {
    for value in ["yes", "Unsupported", "no-transaction"] {
        let Err(error @ ParseError::UnknownTransactionSupport { .. }) = parse(&format!(
            "-- revision: widgets-1\n-- transaction-support: {value}\n"
        )) else {
            panic!("the value is not one the annotation has");
        };

        assert_eq!(
            error.to_string(),
            format!(
                "line 2: the `transaction-support` annotation is `supported` or `unsupported`, \
                 not `{value}`"
            )
        );
    }
}

#[test]
fn annotation_written_twice_is_refused() {
    let Err(revision_again @ ParseError::RepeatedAnnotation { .. }) =
        parse("-- revision: widgets-1\n-- revision: widgets-2\n")
    else {
        panic!("the revision is there twice");
    };
    let Err(transaction_support_again @ ParseError::RepeatedAnnotation { .. }) = parse(
        "-- transaction-support: unsupported\n-- revision: widgets-1\n-- transaction-support: \
         unsupported\n",
    ) else {
        panic!("the annotation is there twice");
    };

    assert_eq!(
        revision_again.to_string(),
        "line 2: the metadata header has the `revision` annotation more than once"
    );
    assert_eq!(
        transaction_support_again.to_string(),
        "line 3: the metadata header has the `transaction-support` annotation more than once"
    );
}

#[test]
fn comment_in_the_header_that_is_not_an_annotation_is_refused() {
    for sql in [
        "-- revision: widgets-1\n-- The widgets.\n\nSELECT 1;\n",
        "-- revision: widgets-1\n-- no-transaction\n\nSELECT 1;\n",
    ] {
        assert!(matches!(
            parse(sql),
            Err(ParseError::UnknownAnnotation { line: 2, .. })
        ));
    }

    let Err(error @ ParseError::UnknownAnnotation { .. }) =
        parse("-- revision: widgets-1\n-- The widgets.\n\nSELECT 1;\n")
    else {
        panic!("the comment is not an annotation the header can have");
    };

    assert_eq!(
        error.to_string(),
        "line 2: the metadata header has no `The widgets.` annotation: it is every line down \
         to the first empty one, each `-- revision: <revision>` or `-- transaction-support: \
         supported|unsupported`"
    );
}

#[test]
fn line_in_the_header_that_is_not_a_comment_is_refused() {
    for sql in [
        "-- revision: widgets-1\nCREATE TABLE widgets (id INT);\n",
        "--revision: widgets-1\n",
        "#!/usr/bin/env psql\n-- revision: widgets-1\n",
    ] {
        assert!(matches!(
            parse(sql),
            Err(ParseError::NotAnAnnotation { .. })
        ));
    }

    let Err(error) = parse("-- revision: widgets-1\nCREATE TABLE widgets (id INT);\n") else {
        panic!("the statement is not an annotation");
    };
    assert_eq!(
        error.to_string(),
        "line 2 is in the metadata header and is not an annotation: the header is every line \
         down to the first empty one, each `-- revision: <revision>` or `-- transaction-support: \
         supported|unsupported`"
    );
}
