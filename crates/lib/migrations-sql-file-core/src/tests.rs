//! Tests of reading the SQL files checksums, over a scratch directory.

use std::collections::BTreeMap;
use std::path::PathBuf;

use waymark_migrations_source_checksums_core::CrateRelativePath;

use super::{ReadSqlFilesChecksumsError, SQL_FILES_CHECKSUMS_FILE, read_sql_files_checksums};

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, and removed when the returned guard is dropped: two runs
/// of the tests at once, or two users of one temporary directory, each have
/// their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-sql-file-core-tests-{}-{test}",
        std::process::id()
    ));

    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("empty the scratch directory");
    }
    std::fs::create_dir_all(&dir).expect("create the scratch directory");

    std::mem::DropGuard::new(dir, remove_scratch_dir)
}

/// Remove the scratch directory `dir`. No other test shares it or a
/// directory above it, so its removal races no other test.
fn remove_scratch_dir(dir: PathBuf) {
    // What cannot be removed is left behind: a panic here would abort a
    // test that is failing already.
    let _ = std::fs::remove_dir_all(&dir);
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
            CrateRelativePath::new("migrations/0001_init.sql").expect("a crate-relative path"),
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
fn path_that_is_not_crate_relative_is_refused_by_the_parse() {
    let dir = scratch_dir("not-crate-relative");
    std::fs::write(
        dir.join(SQL_FILES_CHECKSUMS_FILE),
        "{\"files\": {\"../outside.sql\": \"sha256:aa\"}}",
    )
    .expect("write the file");

    let Err(ReadSqlFilesChecksumsError::Parse { error, .. }) = read_sql_files_checksums(&dir)
    else {
        panic!("the path leaves the manifest's directory");
    };
    assert!(
        error
            .to_string()
            .starts_with(r#""../outside.sql" is not a crate-relative path"#),
        "{error}"
    );
}
