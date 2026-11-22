//! Tests of computing, writing and comparing the SQL files checksums,
//! over a scratch directory.

use std::collections::BTreeMap;
use std::path::PathBuf;

use waymark_migrations_source_checksums_core::{CrateRelativePath, source_digest};
use waymark_migrations_sql_file_core::{
    SQL_FILES_CHECKSUMS_FILE, SqlFilesChecksums, read_sql_files_checksums,
};

use super::{
    CheckOrUpdateError, ComputeSqlFilesChecksumsError, Difference, MAX_DIRECTORIES_LISTED,
    check_or_update, compute_sql_files_checksums, differences, write_sql_files_checksums,
};

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, and removed when the returned guard is dropped: two runs
/// of the tests at once, or two users of one temporary directory, each have
/// their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-sql-file-tests-{}-{test}",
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

/// `path` as a crate-relative path.
fn crate_relative(path: &str) -> CrateRelativePath {
    CrateRelativePath::new(path).expect("a crate-relative path")
}

/// Checksums with `files`.
fn checksums(files: &[(&str, &str)]) -> SqlFilesChecksums {
    SqlFilesChecksums {
        files: files
            .iter()
            .map(|(path, digest)| (crate_relative(path), (*digest).to_owned()))
            .collect::<BTreeMap<CrateRelativePath, String>>(),
    }
}

/// `differences`, each as its line.
fn lines(differences: &[Difference]) -> Vec<String> {
    differences.iter().map(ToString::to_string).collect()
}

#[test]
fn sql_files_under_the_directory_are_computed_at_any_depth() {
    let dir = scratch_dir("any-depth");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(migrations.join("older")).expect("create the directories");
    std::fs::write(migrations.join("0002_second.sql"), "SELECT 2;").expect("write a file");
    std::fs::write(migrations.join("older").join("0001_first.sql"), "SELECT 1;")
        .expect("write a file");

    let computed = compute_sql_files_checksums(&dir, "migrations").expect("the files are read");

    assert_eq!(
        computed.files,
        BTreeMap::from([
            (
                crate_relative("migrations/0002_second.sql"),
                source_digest(b"SELECT 2;")
            ),
            (
                crate_relative("migrations/older/0001_first.sql"),
                source_digest(b"SELECT 1;")
            ),
        ])
    );
}

#[test]
fn files_that_are_not_sql_files_and_files_outside_the_directory_are_left_out() {
    let dir = scratch_dir("left-out");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::create_dir_all(dir.join("transitions")).expect("create the directory");
    std::fs::write(migrations.join("0001_first.sql"), "SELECT 1;").expect("write a file");
    std::fs::write(migrations.join("README.md"), "not SQL").expect("write a file");
    std::fs::write(dir.join("transitions").join("ledger.sql"), "SELECT 0;").expect("write a file");

    let computed = compute_sql_files_checksums(&dir, "migrations").expect("the files are read");

    assert_eq!(
        computed
            .files
            .keys()
            .map(CrateRelativePath::as_str)
            .collect::<Vec<&str>>(),
        ["migrations/0001_first.sql"]
    );
}

#[test]
fn directory_that_is_not_there_is_an_error() {
    let dir = scratch_dir("not-there");

    let Err(error @ ComputeSqlFilesChecksumsError::ListDirectory { .. }) =
        compute_sql_files_checksums(&dir, "migrations")
    else {
        panic!("the directory cannot be listed");
    };

    assert!(
        error.to_string().starts_with(&format!(
            "listing the directory {}",
            dir.join("migrations").display()
        )),
        "{error}"
    );
}

#[test]
fn directory_that_is_not_crate_relative_is_refused_before_it_is_listed() {
    let dir = scratch_dir("directory-not-crate-relative");
    std::fs::create_dir_all(dir.join("migrations")).expect("create the directory");

    for migrations_dir in [
        "./migrations",
        "migrations/",
        "migrations\\older",
        "../migrations",
    ] {
        let Err(ComputeSqlFilesChecksumsError::NotCrateRelative(error)) =
            compute_sql_files_checksums(&dir, migrations_dir)
        else {
            panic!("{migrations_dir:?} is not a crate-relative path");
        };

        assert_eq!(error.path, migrations_dir);
    }
}

#[cfg(unix)]
#[test]
fn link_to_nothing_is_left_out() {
    let dir = scratch_dir("link-to-nothing");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::write(migrations.join("0001_first.sql"), "SELECT 1;").expect("write a file");
    // The lock link an editor leaves next to a file with unsaved changes:
    // a symbolic link to nowhere.
    std::os::unix::fs::symlink(
        "someone@host.1234:1700000000",
        migrations.join(".#0001_first.sql"),
    )
    .expect("make the lock link");

    let computed =
        compute_sql_files_checksums(&dir, "migrations").expect("the checksums are computed");

    assert_eq!(
        computed.files,
        BTreeMap::from([(
            crate_relative("migrations/0001_first.sql"),
            source_digest(b"SELECT 1;")
        )])
    );
}

#[cfg(unix)]
#[test]
fn link_to_a_file_is_read_through_as_migration_reads_it() {
    let dir = scratch_dir("link-to-a-file");
    let migrations = dir.join("migrations");
    let shared = dir.join("shared");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::create_dir_all(&shared).expect("create the shared directory");
    std::fs::write(shared.join("0001_first.sql"), "SELECT 1;").expect("write the file");
    std::os::unix::fs::symlink(
        "../shared/0001_first.sql",
        migrations.join("0001_first.sql"),
    )
    .expect("make the link");

    let computed =
        compute_sql_files_checksums(&dir, "migrations").expect("the checksums are computed");

    assert_eq!(
        computed.files,
        BTreeMap::from([(
            crate_relative("migrations/0001_first.sql"),
            source_digest(b"SELECT 1;")
        )])
    );
}

#[cfg(unix)]
#[test]
fn link_to_a_directory_is_gone_into_as_migration_reads_through_it() {
    let dir = scratch_dir("link-to-a-directory");
    let migrations = dir.join("migrations");
    let shared = dir.join("shared");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::create_dir_all(&shared).expect("create the shared directory");
    std::fs::write(shared.join("0001_first.sql"), "SELECT 1;").expect("write the file");
    std::os::unix::fs::symlink("../shared", migrations.join("linked")).expect("make the link");

    let computed =
        compute_sql_files_checksums(&dir, "migrations").expect("the checksums are computed");

    assert_eq!(
        computed.files,
        BTreeMap::from([(
            crate_relative("migrations/linked/0001_first.sql"),
            source_digest(b"SELECT 1;")
        )])
    );
}

#[cfg(unix)]
#[test]
fn link_back_to_a_directory_above_is_an_error() {
    let dir = scratch_dir("link-back");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::write(migrations.join("0001_first.sql"), "SELECT 1;").expect("write a file");
    std::os::unix::fs::symlink("..", migrations.join("up")).expect("make the link");

    // The system refuses a path with more links than it follows at most, so
    // the walk fails there before it lists its most.
    let Err(ComputeSqlFilesChecksumsError::ReadFile { path, error: _ }) =
        compute_sql_files_checksums(&dir, "migrations")
    else {
        panic!("the link cannot be followed once the path has too many links");
    };

    assert!(path.ends_with("up"), "{}", path.display());
}

#[test]
fn walk_that_would_list_more_directories_than_its_most_is_an_error() {
    let dir = scratch_dir("too-many-directories");
    let migrations = dir.join("migrations");
    for directory in 0..MAX_DIRECTORIES_LISTED {
        std::fs::create_dir_all(migrations.join(format!("{directory:04}")))
            .expect("create a directory");
    }

    let Err(error @ ComputeSqlFilesChecksumsError::TooManyDirectories { .. }) =
        compute_sql_files_checksums(&dir, "migrations")
    else {
        panic!("the walk stops at the most directories it lists");
    };

    assert_eq!(
        error.to_string(),
        format!(
            "more than {MAX_DIRECTORIES_LISTED} directories under {}, the most the walk lists",
            migrations.display()
        )
    );
}

// On Linux alone: the file systems of macOS refuse a file name that is not
// Unicode, so the test cannot make its files there.
#[cfg(target_os = "linux")]
#[test]
fn name_that_is_not_unicode_is_looked_at_only_for_directories_and_sql_files() {
    use std::os::unix::ffi::OsStrExt as _;

    let dir = scratch_dir("name-not-unicode");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::write(migrations.join("0001_first.sql"), "SELECT 1;").expect("write a file");
    let not_unicode = std::ffi::OsStr::from_bytes(b"notes-\xff.bak");
    std::fs::write(migrations.join(not_unicode), "").expect("write a file");

    // An editor's lock link next to a file whose name is not Unicode: its
    // name ends in `.sql`, yet it is not an SQL file.
    let not_unicode_lock = std::ffi::OsStr::from_bytes(b".#0003_\xff.sql");
    std::os::unix::fs::symlink(
        "someone@host.1234:1700000000",
        migrations.join(not_unicode_lock),
    )
    .expect("make the lock link");

    let computed = compute_sql_files_checksums(&dir, "migrations")
        .expect("an entry that is not an SQL file is left out whatever its name");
    assert_eq!(computed.files.len(), 1);

    let not_unicode_sql = std::ffi::OsStr::from_bytes(b"0002_\xff.sql");
    std::fs::write(migrations.join(not_unicode_sql), "SELECT 2;").expect("write a file");

    let refused = compute_sql_files_checksums(&dir, "migrations");
    assert!(matches!(
        refused,
        Err(ComputeSqlFilesChecksumsError::FileNameNotUtf8 { .. })
    ));
}

#[cfg(unix)]
#[test]
fn file_whose_name_makes_its_path_not_crate_relative_is_refused() {
    let dir = scratch_dir("file-not-crate-relative");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::write(migrations.join("0001_a:b.sql"), "SELECT 1;").expect("write a file");

    let Err(ComputeSqlFilesChecksumsError::NotCrateRelative(error)) =
        compute_sql_files_checksums(&dir, "migrations")
    else {
        panic!("the file's path has a `:`");
    };

    assert_eq!(error.path, "migrations/0001_a:b.sql");
}

#[test]
fn checksums_with_a_path_that_is_not_crate_relative_differ_and_are_written_anew_on_update() {
    let dir = scratch_dir("stored-not-crate-relative");
    let migrations = dir.join("migrations");
    std::fs::create_dir_all(&migrations).expect("create the directory");
    std::fs::write(migrations.join("0001_first.sql"), "SELECT 1;").expect("write a file");
    std::fs::write(
        dir.join(SQL_FILES_CHECKSUMS_FILE),
        "{\"files\": {\"migrations/../migrations/0001_first.sql\": \"sha256:aa\"}}",
    )
    .expect("write the checksums");

    let Err(CheckOrUpdateError::OutOfDate { differences }) =
        check_or_update(&dir, "migrations", false)
    else {
        panic!("the checksums are out of date");
    };
    assert!(matches!(
        differences.as_slice(),
        [Difference::UnreadableChecksums(_)]
    ));

    check_or_update(&dir, "migrations", true).expect("the checksums are written anew");

    assert_eq!(
        read_sql_files_checksums(&dir)
            .expect("the checksums are read")
            .files,
        BTreeMap::from([(
            crate_relative("migrations/0001_first.sql"),
            source_digest(b"SELECT 1;")
        )])
    );
}

#[test]
fn written_checksums_are_one_file_to_a_line_and_read_back_the_same() {
    let dir = scratch_dir("written");
    let written = checksums(&[
        ("migrations/0002_second.sql", "sha256:bb"),
        ("migrations/0001_first.sql", "sha256:aa"),
    ]);

    write_sql_files_checksums(&dir, &written).expect("the checksums are written");

    assert_eq!(
        std::fs::read_to_string(dir.join(SQL_FILES_CHECKSUMS_FILE)).expect("read the file"),
        "{\n  \"files\": {\n    \"migrations/0001_first.sql\": \"sha256:aa\",\n    \
         \"migrations/0002_second.sql\": \"sha256:bb\"\n  }\n}\n"
    );
    assert_eq!(
        read_sql_files_checksums(&dir)
            .expect("the checksums are read")
            .files,
        written.files
    );
}

#[test]
fn same_checksums_do_not_differ() {
    let stored = checksums(&[("migrations/0001_first.sql", "sha256:aa")]);
    let computed = checksums(&[("migrations/0001_first.sql", "sha256:aa")]);

    assert!(differences(&stored, &computed).is_empty());
}

#[test]
fn files_added_changed_and_removed_are_each_a_difference() {
    let stored = checksums(&[
        ("migrations/0001_gone.sql", "sha256:aa"),
        ("migrations/0002_kept.sql", "sha256:bb"),
    ]);
    let computed = checksums(&[
        ("migrations/0002_kept.sql", "sha256:cc"),
        ("migrations/0003_new.sql", "sha256:dd"),
    ]);

    assert_eq!(
        lines(&differences(&stored, &computed)),
        [
            "file changed: migrations/0002_kept.sql",
            "file added: migrations/0003_new.sql",
            "file removed: migrations/0001_gone.sql",
        ]
    );
}

#[test]
fn out_of_date_error_lists_the_differences() {
    let error = CheckOrUpdateError::OutOfDate {
        differences: vec![
            Difference::NoChecksums,
            Difference::FileChanged(crate_relative("migrations/0002_kept.sql")),
        ],
    };

    assert_eq!(
        error.to_string(),
        "migrations-engine-sql-files-checksums.json is not what the SQL files make it:\n    the \
         crate has no migrations-engine-sql-files-checksums.json\n    file changed: \
         migrations/0002_kept.sql"
    );
}
