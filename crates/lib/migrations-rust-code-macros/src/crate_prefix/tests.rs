//! Tests of reading the crate prefix, over scratch cargo projects.

use std::path::{Path, PathBuf};

use super::{ReadError, read};

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, and removed when the returned guard is dropped: two runs
/// of the tests at once, or two users of one temporary directory, each have
/// their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-rust-code-macros-crate-prefix-tests-{}-{test}",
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

/// Write the package `dir` with the manifest lines `metadata` after its
/// `[package]` table, and a library to build.
fn write_package(dir: &Path, workspace: &str, metadata: &str) {
    std::fs::create_dir_all(dir.join("src")).expect("create the package");
    std::fs::write(dir.join("src").join("lib.rs"), "").expect("write the library");
    std::fs::write(
        dir.join("Cargo.toml"),
        format!(
            "[package]\nname = \"scratch-migration-1-init\"\nversion = \"0.1.0\"\nedition = \
             \"2024\"\n\n{metadata}\n\n{workspace}\n"
        ),
    )
    .expect("write the manifest");
}

#[test]
fn crate_prefix_of_the_package_is_read() {
    let dir = scratch_dir("package");
    write_package(
        &dir,
        "[workspace]",
        "[package.metadata.waymark-migration]\ncrate-prefix = \"scratch-migration-\"",
    );

    let crate_prefix = read(&dir).expect("the crate prefix is read");

    assert_eq!(crate_prefix.prefix, "scratch-migration-");
    assert!(crate_prefix.workspace_manifest.is_none());
}

#[test]
fn crate_prefix_of_the_workspace_is_taken_with_workspace_true() {
    let dir = scratch_dir("workspace");
    std::fs::write(
        dir.join("Cargo.toml"),
        "[workspace]\nmembers = [\"member\"]\nresolver = \"3\"\n\n\
         [workspace.metadata.waymark-migration]\ncrate-prefix = \"scratch-migration-\"\n",
    )
    .expect("write the workspace's manifest");
    write_package(
        &dir.join("member"),
        "",
        "[package.metadata.waymark-migration]\ncrate-prefix.workspace = true",
    );

    let crate_prefix = read(&dir.join("member")).expect("the crate prefix is read");

    assert_eq!(crate_prefix.prefix, "scratch-migration-");
    assert_eq!(
        crate_prefix
            .workspace_manifest
            .map(|path| path.canonicalize().expect("the manifest is there")),
        Some(
            dir.join("Cargo.toml")
                .canonicalize()
                .expect("the manifest is there")
        )
    );
}

#[test]
fn workspace_true_without_a_crate_prefix_in_the_workspace_is_refused() {
    let dir = scratch_dir("workspace-without");
    write_package(
        &dir,
        "[workspace]",
        "[package.metadata.waymark-migration]\ncrate-prefix.workspace = true",
    );

    assert!(matches!(read(&dir), Err(ReadError::NoWorkspaceCratePrefix)));
}

#[test]
fn manifest_without_a_crate_prefix_is_refused() {
    let dir = scratch_dir("none");
    write_package(&dir, "[workspace]", "");

    assert!(matches!(read(&dir), Err(ReadError::NoCratePrefix)));
}

#[test]
fn crate_prefix_of_another_shape_is_refused() {
    for value in [
        "crate-prefix = 7",
        "crate-prefix.workspace = false",
        "crate-prefix = { workspace = true, more = 1 }",
    ] {
        let dir = scratch_dir("shape");
        write_package(
            &dir,
            "[workspace]",
            &format!("[package.metadata.waymark-migration]\n{value}"),
        );

        assert!(
            matches!(read(&dir), Err(ReadError::CratePrefixOutOfShape { .. })),
            "{value} is refused"
        );
    }
}

#[test]
fn manifest_cargo_cannot_read_is_an_error() {
    let dir = scratch_dir("broken");
    std::fs::write(dir.join("Cargo.toml"), "not a manifest").expect("write the manifest");

    assert!(matches!(read(&dir), Err(ReadError::Metadata(_))));
}
