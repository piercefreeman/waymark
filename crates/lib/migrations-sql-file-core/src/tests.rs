//! Tests of reading the SQL files checksums, over a scratch directory.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::{ReadSqlFilesChecksumsError, SQL_FILES_CHECKSUMS_FILE, read_sql_files_checksums};

/// A scratch directory of its own for the test `test` in this process,
/// emptied first: two runs of the tests at once, or two users of one
/// temporary directory, each have their own.
fn scratch_dir(test: &str) -> PathBuf {
    let dir = std::env::temp_dir()
        .join(format!(
            "waymark-migrations-sql-file-core-tests-{}",
            std::process::id()
        ))
        .join(test);

    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("empty the scratch directory");
    }
    std::fs::create_dir_all(&dir).expect("create the scratch directory");

    dir
}

#[test]
fn checksums_are_read_out_of_their_file() {
    let dir = scratch_dir("read");
    std::fs::write(
        dir.join(SQL_FILES_CHECKSUMS_FILE),
        "{\"files\": {\"migrations/0001_init.sql\": \"sha256:aa\"}}",
    )
    .expect("write the file");

    let checksums = read_sql_files_checksums(&dir).expect("the checksums are read");

    assert_eq!(
        checksums.files,
        BTreeMap::from([(
            "migrations/0001_init.sql".to_owned(),
            "sha256:aa".to_owned()
        )])
    );
}

#[test]
fn file_that_is_not_there_is_told_apart() {
    let dir = scratch_dir("not-found");

    let Err(error @ ReadSqlFilesChecksumsError::NotFound { .. }) = read_sql_files_checksums(&dir)
    else {
        panic!("the file is not there");
    };

    assert_eq!(
        error.to_string(),
        format!(
            "{} is not there",
            dir.join(SQL_FILES_CHECKSUMS_FILE).display()
        )
    );
}

#[test]
fn text_that_is_not_checksums_is_refused() {
    let dir = scratch_dir("parse");

    for text in [
        b"not json".as_slice(),
        b"{}",
        b"{\"files\": {\"migrations/0001_init.sql\": 7}}",
        b"{\"files\": {}, \"dependencies\": []}",
        // The file saved as UTF-16, as an editor on Windows may do.
        b"\xff\xfe{\0}\0",
    ] {
        std::fs::write(dir.join(SQL_FILES_CHECKSUMS_FILE), text).expect("write the file");

        assert!(
            matches!(
                read_sql_files_checksums(&dir),
                Err(ReadSqlFilesChecksumsError::Parse { .. })
            ),
            "{text:?} is refused"
        );
    }
}

#[test]
fn file_that_cannot_be_read_is_told_apart() {
    let dir = scratch_dir("read-error");
    // A directory where the file goes cannot be read as one.
    std::fs::create_dir(dir.join(SQL_FILES_CHECKSUMS_FILE)).expect("make the directory");

    assert!(matches!(
        read_sql_files_checksums(&dir),
        Err(ReadSqlFilesChecksumsError::Read { .. })
    ));
}

#[test]
fn path_out_of_form_is_refused() {
    let dir = scratch_dir("path-out-of-form");
    std::fs::write(
        dir.join(SQL_FILES_CHECKSUMS_FILE),
        "{\"files\": {\"../outside.sql\": \"sha256:aa\"}}",
    )
    .expect("write the file");

    let Err(ReadSqlFilesChecksumsError::PathOutOfForm { error, .. }) =
        read_sql_files_checksums(&dir)
    else {
        panic!("the path is out of form");
    };
    assert_eq!(error.path, "../outside.sql");
}
