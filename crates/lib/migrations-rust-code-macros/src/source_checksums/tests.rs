//! Tests of the check of a migration's source against its crate capture,
//! over a scratch directory.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use waymark_migrations_rust_code_core::CRATE_CAPTURE_FILE;
use waymark_migrations_source_checksums_core::source_digest;

use super::{Compared, Difference, compare};

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, with a `src` directory, and removed when the returned
/// guard is dropped: two runs of the tests at once, or two users of one
/// temporary directory, each have their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-rust-code-macros-tests-{}-{test}",
        std::process::id()
    ));

    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("empty the scratch directory");
    }
    std::fs::create_dir_all(dir.join("src")).expect("create the scratch directory");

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
fn crate_relative(path: &str) -> waymark_migrations_source_checksums_core::CrateRelativePath {
    waymark_migrations_source_checksums_core::CrateRelativePath::new(path)
        .expect("a crate-relative path")
}

/// The text of a capture with `files` and a dependency the check does not
/// look at.
fn capture_text(files: &[(&str, &str)]) -> String {
    let entries: Vec<String> = files
        .iter()
        .map(|(path, digest)| format!("{path:?}: {digest:?}"))
        .collect();

    format!(
        "{{\"files\": {{{}}}, \"dependencies\": [\"rmpv 1.3.1\"]}}",
        entries.join(", ")
    )
}

#[test]
fn source_that_is_what_the_capture_has_matches_and_is_watched() {
    let dir = scratch_dir("matches");
    std::fs::write(dir.join("src").join("lib.rs"), "the code").expect("write a file");
    std::fs::write(dir.join("not-captured.txt"), "not in the capture").expect("write a file");
    std::fs::write(
        dir.join(CRATE_CAPTURE_FILE),
        capture_text(&[("src/lib.rs", &source_digest(b"the code"))]),
    )
    .expect("write the capture");

    let Compared {
        differences,
        as_the_files_make_it,
        watched,
    } = compare(&dir);

    assert!(differences.is_empty());
    assert_eq!(
        as_the_files_make_it.files,
        BTreeMap::from([(crate_relative("src/lib.rs"), source_digest(b"the code"))])
    );
    assert_eq!(
        as_the_files_make_it.dependencies,
        BTreeSet::from(["rmpv 1.3.1".to_owned()])
    );
    assert_eq!(
        watched,
        [dir.join(CRATE_CAPTURE_FILE), dir.join("src/lib.rs")]
    );
}

#[test]
fn crate_without_a_capture_differs_and_watches_nothing() {
    let dir = scratch_dir("no-capture");

    let Compared {
        differences,
        as_the_files_make_it,
        watched,
    } = compare(&dir);

    assert!(matches!(differences.as_slice(), [Difference::NoCapture]));
    assert!(as_the_files_make_it.files.is_empty());
    assert!(as_the_files_make_it.dependencies.is_empty());
    assert!(watched.is_empty());
}

#[test]
fn changed_and_missing_files_are_each_a_difference_and_only_files_read_are_watched() {
    let dir = scratch_dir("changed-and-missing");
    std::fs::write(dir.join("src").join("lib.rs"), "the code, edited").expect("write a file");
    std::fs::write(
        dir.join(CRATE_CAPTURE_FILE),
        capture_text(&[
            ("src/gone.rs", "sha256:00"),
            ("src/lib.rs", &source_digest(b"the code")),
        ]),
    )
    .expect("write the capture");

    let Compared {
        differences,
        as_the_files_make_it,
        watched,
    } = compare(&dir);

    let [
        Difference::UnreadableFile { path: gone, .. },
        Difference::Changed {
            path,
            expected,
            actual,
        },
    ] = differences.as_slice()
    else {
        panic!("one file is gone and one is changed");
    };
    assert_eq!(gone, "src/gone.rs");
    assert_eq!(path, "src/lib.rs");
    assert_eq!(expected, &source_digest(b"the code"));
    assert_eq!(actual, &source_digest(b"the code, edited"));

    // The file that is gone has no digest now; the changed one has its
    // new one.
    assert_eq!(
        as_the_files_make_it.files,
        BTreeMap::from([(
            crate_relative("src/lib.rs"),
            source_digest(b"the code, edited")
        )])
    );
    assert_eq!(
        watched,
        [dir.join(CRATE_CAPTURE_FILE), dir.join("src/lib.rs")]
    );
}

#[test]
fn captured_file_that_cannot_be_read_differs_and_is_not_watched() {
    let dir = scratch_dir("unreadable-file");
    // A directory where the file goes cannot be read as one, nor included.
    std::fs::create_dir(dir.join("src").join("lib.rs")).expect("make the directory");
    std::fs::write(
        dir.join(CRATE_CAPTURE_FILE),
        capture_text(&[("src/lib.rs", "sha256:00")]),
    )
    .expect("write the capture");

    let Compared {
        differences,
        watched,
        ..
    } = compare(&dir);

    assert!(matches!(
        differences.as_slice(),
        [Difference::UnreadableFile { .. }]
    ));
    assert_eq!(watched, [dir.join(CRATE_CAPTURE_FILE)]);
}

#[test]
fn capture_that_is_not_a_capture_differs_and_is_watched() {
    let dir = scratch_dir("unparsable-capture");
    std::fs::write(dir.join(CRATE_CAPTURE_FILE), "not json").expect("write the capture");

    let Compared {
        differences,
        watched,
        ..
    } = compare(&dir);

    assert!(matches!(
        differences.as_slice(),
        [Difference::UnreadableCapture { .. }]
    ));
    assert_eq!(watched, [dir.join(CRATE_CAPTURE_FILE)]);
}

#[test]
fn capture_that_cannot_be_read_differs_and_is_not_watched() {
    let dir = scratch_dir("unreadable-capture");
    std::fs::create_dir(dir.join(CRATE_CAPTURE_FILE)).expect("make the directory");

    let Compared {
        differences,
        watched,
        ..
    } = compare(&dir);

    assert!(matches!(
        differences.as_slice(),
        [Difference::UnreadableCapture { .. }]
    ));
    assert!(watched.is_empty());
}
