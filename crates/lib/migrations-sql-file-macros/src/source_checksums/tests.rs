//! Tests of the check of an SQL file against the SQL files checksums of
//! its crate, over a scratch directory.

use std::path::PathBuf;

use waymark_migrations_sql_file_core::SQL_FILES_CHECKSUMS_FILE;

use super::{Difference, compare};

/// The path the tests' SQL file has in the checksums.
const PATH: &str = "migrations/0001_init.sql";

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, and removed when the returned guard is dropped: two runs
/// of the tests at once, or two users of one temporary directory, each have
/// their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-sql-file-macros-tests-{}-{test}",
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

/// [`PATH`] as a crate-relative path.
fn path() -> waymark_migrations_source_checksums_core::CrateRelativePath {
    waymark_migrations_source_checksums_core::CrateRelativePath::new(PATH)
        .expect("a crate-relative path")
}

/// Write the checksums of the crate at `dir`: `path` under `digest`.
fn write_checksums(dir: &std::path::Path, path: &str, digest: &str) {
    std::fs::write(
        dir.join(SQL_FILES_CHECKSUMS_FILE),
        format!("{{\"files\": {{\"{path}\": \"{digest}\"}}}}"),
    )
    .expect("write the checksums");
}

#[test]
fn file_the_checksums_have_with_its_digest_matches_and_the_checksums_are_watched() {
    let dir = scratch_dir("matches");
    write_checksums(&dir, PATH, "sha256:aa");

    let compared = compare(&dir, &path(), "sha256:aa");

    assert!(compared.difference.is_none());
    assert_eq!(compared.watched, Some(dir.join(SQL_FILES_CHECKSUMS_FILE)));
}

#[test]
fn crate_without_checksums_differs_and_watches_nothing() {
    let dir = scratch_dir("no-checksums");

    let compared = compare(&dir, &path(), "sha256:aa");

    let Some(difference) = compared.difference else {
        panic!("the file differs");
    };
    assert!(matches!(difference, Difference::NoChecksums));
    assert_eq!(
        difference.to_string(),
        "the crate has no migrations-engine-sql-files-checksums.json"
    );
    assert!(compared.watched.is_none());
}

#[test]
fn checksums_that_are_not_checksums_differ_and_are_watched() {
    let dir = scratch_dir("unparsable-checksums");
    std::fs::write(dir.join(SQL_FILES_CHECKSUMS_FILE), "not json").expect("write the checksums");

    let compared = compare(&dir, &path(), "sha256:aa");

    assert!(matches!(
        compared.difference,
        Some(Difference::UnreadableChecksums { .. })
    ));
    assert_eq!(compared.watched, Some(dir.join(SQL_FILES_CHECKSUMS_FILE)));
}

#[test]
fn checksums_that_cannot_be_read_differ_and_are_not_watched() {
    let dir = scratch_dir("unreadable-checksums");
    // A directory where the file goes cannot be read as one, nor included.
    std::fs::create_dir(dir.join(SQL_FILES_CHECKSUMS_FILE)).expect("make the directory");

    let compared = compare(&dir, &path(), "sha256:aa");

    assert!(matches!(
        compared.difference,
        Some(Difference::UnreadableChecksums { .. })
    ));
    assert!(compared.watched.is_none());
}

#[test]
fn file_the_checksums_do_not_have_differs_with_the_path_looked_for() {
    let dir = scratch_dir("not-listed");
    write_checksums(&dir, "migrations/0002_other.sql", "sha256:aa");

    let Some(difference) = compare(&dir, &path(), "sha256:aa").difference else {
        panic!("the file differs");
    };

    assert!(matches!(&difference, Difference::NotListed { path } if path == PATH));
    assert_eq!(
        difference.to_string(),
        "migrations-engine-sql-files-checksums.json does not have \"migrations/0001_init.sql\": it \
         has the files of the directory the crate's checksums test is given"
    );
}

#[test]
fn file_with_another_digest_than_the_checksums_have_differs() {
    let dir = scratch_dir("changed");
    write_checksums(&dir, PATH, "sha256:aa");

    let Some(difference) = compare(&dir, &path(), "sha256:bb").difference else {
        panic!("the file differs");
    };

    let Difference::Changed { expected, actual } = &difference else {
        panic!("the file is changed");
    };
    assert_eq!(expected, "sha256:aa");
    assert_eq!(actual, "sha256:bb");
    assert_eq!(difference.to_string(), "expected sha256:aa, got sha256:bb");
}
