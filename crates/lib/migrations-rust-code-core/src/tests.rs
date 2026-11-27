//! Tests of reading and rendering a crate capture, over a scratch
//! directory.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use waymark_migrations_source_checksums_core::CrateRelativePath;

use super::{
    CRATE_CAPTURE_FILE, CrateCapture, ReadCrateCaptureError, read_crate_capture,
    render_crate_capture,
};

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, and removed when the returned guard is dropped: two runs
/// of the tests at once, or two users of one temporary directory, each have
/// their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-rust-code-core-tests-{}-{test}",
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

/// A capture of two files and two dependencies.
fn capture() -> CrateCapture {
    CrateCapture {
        files: BTreeMap::from([
            (crate_relative("src/lib.rs"), "sha256:aa".to_owned()),
            (crate_relative("Cargo.toml"), "sha256:bb".to_owned()),
        ]),
        dependencies: BTreeSet::from([
            "uuid 1.23.0 [default, std]".to_owned(),
            "rmpv 1.3.1 [std]".to_owned(),
        ]),
    }
}

#[test]
fn capture_is_rendered_with_its_entries_in_order_one_to_a_line() {
    assert_eq!(
        render_crate_capture(&capture()),
        "{\n  \"files\": {\n    \"Cargo.toml\": \"sha256:bb\",\n    \"src/lib.rs\": \
         \"sha256:aa\"\n  },\n  \"dependencies\": [\n    \"rmpv 1.3.1 [std]\",\n    \"uuid 1.23.0 \
         [default, std]\"\n  ]\n}\n"
    );
}

#[test]
fn rendered_capture_reads_back_as_the_same_capture() {
    let dir = scratch_dir("read-back");
    std::fs::write(
        dir.join(CRATE_CAPTURE_FILE),
        render_crate_capture(&capture()),
    )
    .expect("write the file");

    let read = read_crate_capture(&dir).expect("the capture is read");

    assert_eq!(read.files, capture().files);
    assert_eq!(read.dependencies, capture().dependencies);
}

#[test]
fn file_that_is_not_there_is_told_apart() {
    let dir = scratch_dir("not-found");

    let Err(error @ ReadCrateCaptureError::NotFound { .. }) = read_crate_capture(&dir) else {
        panic!("the file is not there");
    };

    assert_eq!(
        error.to_string(),
        format!("{} is not there", dir.join(CRATE_CAPTURE_FILE).display())
    );
}

#[test]
fn file_that_cannot_be_read_is_told_apart() {
    let dir = scratch_dir("read-error");
    // A directory where the file goes cannot be read as one.
    std::fs::create_dir(dir.join(CRATE_CAPTURE_FILE)).expect("make the directory");

    assert!(matches!(
        read_crate_capture(&dir),
        Err(ReadCrateCaptureError::Read { .. })
    ));
}

#[test]
fn text_that_is_not_a_capture_is_refused() {
    let dir = scratch_dir("parse");

    for text in [
        b"not json".as_slice(),
        b"{}",
        b"{\"files\": {}}",
        b"{\"dependencies\": []}",
        b"{\"files\": {\"src/lib.rs\": 7}, \"dependencies\": []}",
        b"{\"files\": {}, \"dependencies\": [7]}",
        b"{\"files\": {}, \"dependencies\": [], \"more\": true}",
        // The file saved as UTF-16, as an editor on Windows may do.
        b"\xff\xfe{\0}\0",
    ] {
        std::fs::write(dir.join(CRATE_CAPTURE_FILE), text).expect("write the file");

        assert!(
            matches!(
                read_crate_capture(&dir),
                Err(ReadCrateCaptureError::Parse { .. })
            ),
            "{text:?} is refused"
        );
    }
}

#[test]
fn path_that_is_not_crate_relative_is_refused_by_the_parse() {
    let dir = scratch_dir("not-crate-relative");
    std::fs::write(
        dir.join(CRATE_CAPTURE_FILE),
        "{\"files\": {\"src\\\\lib.rs\": \"sha256:aa\"}, \"dependencies\": []}",
    )
    .expect("write the file");

    let Err(ReadCrateCaptureError::Parse { error, .. }) = read_crate_capture(&dir) else {
        panic!("the path has a `\\`");
    };
    assert!(
        error
            .to_string()
            .starts_with(r#""src\\lib.rs" is not a crate-relative path"#),
        "{error}"
    );
}
