//! Tests of the captured dependencies of a migration and of the walk over
//! its dependency graph.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use super::{
    CapturedDependency, CapturedDependencyError, NormalEdges, OfPackageError, RefusedPackage,
    of_package,
};

/// The source of a package from crates.io.
const CRATES_IO: &str = "registry+https://github.com/rust-lang/crates.io-index";

#[test]
fn crates_io_package_is_its_name_and_version() {
    let captured = CapturedDependency::of("rmpv", "1.3.1", Some(CRATES_IO))
        .expect("the package can be captured");

    assert!(matches!(captured, CapturedDependency::CratesIo { .. }));
    assert_eq!(captured.to_string(), "rmpv 1.3.1");
}

#[test]
fn git_package_has_its_source_with_the_commit() {
    let source = "git+https://github.com/transact-rs/sqlx?rev=5d3787e#5d3787ef9d69947065085f46b58767a50b3d8e25";

    let captured =
        CapturedDependency::of("sqlx", "0.9.0", Some(source)).expect("the package can be captured");

    assert!(matches!(captured, CapturedDependency::Git { .. }));
    assert_eq!(captured.to_string(), format!("sqlx 0.9.0 ({source})"));
}

#[test]
fn git_package_without_its_commit_is_refused() {
    for source in [
        "git+https://github.com/transact-rs/sqlx?branch=main",
        "git+https://github.com/transact-rs/sqlx?branch=main#",
    ] {
        assert!(
            matches!(
                CapturedDependency::of("sqlx", "0.9.0", Some(source)),
                Err(CapturedDependencyError::GitWithoutCommit { .. })
            ),
            "{source} is refused"
        );
    }
}

#[test]
fn package_from_another_registry_is_refused() {
    assert!(matches!(
        CapturedDependency::of(
            "rmpv",
            "1.3.1",
            Some("registry+https://example.com/another-index")
        ),
        Err(CapturedDependencyError::OtherSource { .. })
    ));
}

#[test]
fn migrations_engine_crate_is_its_name_alone() {
    let captured = CapturedDependency::of("waymark-migrations-rust-code", "0.1.0", None)
        .expect("the package can be captured");

    assert!(matches!(captured, CapturedDependency::EngineCrate { .. }));
    assert_eq!(captured.to_string(), "waymark-migrations-rust-code (path)");
}

#[test]
fn any_other_path_dependency_is_refused() {
    assert!(matches!(
        CapturedDependency::of("waymark-vm-runtime", "0.1.0", None),
        Err(CapturedDependencyError::PathDependency)
    ));
}

#[test]
fn reached_packages_are_what_the_root_depends_on_through_others_too() {
    let edges = NormalEdges {
        target: BTreeMap::from([
            ("migration", vec!["rmpv", "sqlx"]),
            ("rmpv", vec!["rmp"]),
            ("sqlx", vec!["rmp"]),
            ("not-depended-on", vec!["rmpv"]),
        ]),
        proc_macros: BTreeMap::new(),
        host: BTreeMap::new(),
    };

    let reached: Vec<(&str, bool)> = edges.reached_from("migration").into_iter().collect();

    assert_eq!(reached, [("rmp", false), ("rmpv", false), ("sqlx", false)]);
}

#[test]
fn proc_macros_bring_their_host_dependencies_and_build_dependencies_do_not() {
    let edges = NormalEdges {
        target: BTreeMap::from([("migration", vec!["thiserror"])]),
        proc_macros: BTreeMap::from([("thiserror", vec!["thiserror-impl"])]),
        host: BTreeMap::from([
            ("thiserror-impl", vec!["syn"]),
            // Brought to the host by a build dependency alone: its own
            // host edges are not followed from the target.
            ("cc", vec!["shlex"]),
        ]),
    };

    let reached: Vec<(&str, bool)> = edges.reached_from("migration").into_iter().collect();

    assert_eq!(
        reached,
        [
            ("syn", true),
            ("thiserror", false),
            ("thiserror-impl", true)
        ]
    );
}

#[test]
fn package_reached_for_the_target_does_not_follow_its_host_edges() {
    // `syn` is a target dependency of the migration, and a host one of a
    // proc macro elsewhere: only its target edges count from here.
    let edges = NormalEdges {
        target: BTreeMap::from([("migration", vec!["syn"]), ("syn", vec!["unicode-ident"])]),
        proc_macros: BTreeMap::new(),
        host: BTreeMap::from([("syn", vec!["quote"])]),
    };

    let reached: Vec<(&str, bool)> = edges.reached_from("migration").into_iter().collect();

    assert_eq!(reached, [("syn", false), ("unicode-ident", false)]);
}

#[test]
fn refused_packages_are_listed_one_to_a_line() {
    let error = OfPackageError::Refused(vec![
        RefusedPackage {
            name: "waymark-vm-runtime".to_owned(),
            version: "0.1.0".to_owned(),
            error: CapturedDependencyError::PathDependency,
        },
        RefusedPackage {
            name: "rmpv".to_owned(),
            version: "1.3.1".to_owned(),
            error: CapturedDependencyError::OtherSource {
                source_text: "registry+https://example.com/another-index".to_owned(),
            },
        },
    ]);

    assert_eq!(
        error.to_string(),
        "the migration cannot depend on:\n    waymark-vm-runtime 0.1.0: a path dependency \
         outside the migrations engine\n    rmpv 1.3.1: a dependency from neither crates.io nor \
         a git repository: registry+https://example.com/another-index"
    );
}

/// A scratch directory of its own for the test `test` in this process,
/// emptied first, and removed when the returned guard is dropped: two runs
/// of the tests at once, or two users of one temporary directory, each have
/// their own.
fn scratch_dir(test: &str) -> std::mem::DropGuard<PathBuf, fn(PathBuf)> {
    let dir = std::env::temp_dir().join(format!(
        "waymark-migrations-rust-code-dependencies-tests-{}-{test}",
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

/// Write the file `path` under `dir` with `text`, making its directories.
fn write_file(dir: &Path, path: &str, text: &str) {
    let path = dir.join(path);
    std::fs::create_dir_all(path.parent().expect("the file is in a directory"))
        .expect("create the file's directory");
    std::fs::write(path, text).expect("write the file");
}

/// Write a workspace at `dir` whose member `migration` uses the proc macro
/// `pm`, which has `helper` as an optional normal dependency behind its
/// feature `helper`, and as a build dependency. The member `switcher`
/// turns the feature on when `switched` is `true`; the lock file is made.
fn write_workspace(dir: &Path, switched: bool) {
    let switch = if switched {
        r#", features = ["helper"]"#
    } else {
        ""
    };

    write_file(
        dir,
        "Cargo.toml",
        "[workspace]\nresolver = \"3\"\nmembers = [\"migration\", \"pm\", \"helper\", \"switcher\"]\n",
    );
    write_file(
        dir,
        "migration/Cargo.toml",
        "[package]\nname = \"migration\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n\
         [dependencies]\npm = { path = \"../pm\" }\n",
    );
    write_file(dir, "migration/src/lib.rs", "");
    write_file(
        dir,
        "pm/Cargo.toml",
        "[package]\nname = \"pm\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[lib]\n\
         proc-macro = true\n\n[features]\nhelper = [\"dep:helper\"]\n\n[dependencies]\n\
         helper = { path = \"../helper\", optional = true }\n\n[build-dependencies]\n\
         helper = { path = \"../helper\" }\n",
    );
    write_file(dir, "pm/src/lib.rs", "");
    write_file(dir, "pm/build.rs", "fn main() {}\n");
    write_file(
        dir,
        "helper/Cargo.toml",
        "[package]\nname = \"helper\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    );
    write_file(dir, "helper/src/lib.rs", "");
    write_file(
        dir,
        "switcher/Cargo.toml",
        &format!(
            "[package]\nname = \"switcher\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n\
             [dependencies]\npm = {{ path = \"../pm\"{switch} }}\n"
        ),
    );
    write_file(dir, "switcher/src/lib.rs", "");

    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let locked = std::process::Command::new(cargo)
        .args(["generate-lockfile", "--offline"])
        .current_dir(dir)
        .status()
        .expect("run cargo");
    assert!(locked.success(), "the lock file is made");
}

/// The names of the packages [`of_package`] refuses for the crate at
/// `manifest_dir`: here, the path dependencies it captures.
fn refused_names(manifest_dir: &Path) -> Vec<String> {
    let Err(OfPackageError::Refused(refused)) = of_package(manifest_dir) else {
        panic!("the workspace's path dependencies are refused");
    };

    refused.into_iter().map(|package| package.name).collect()
}

#[test]
fn proc_macro_build_dependency_is_captured_only_when_its_optional_normal_side_is_on() {
    let dir = scratch_dir("optional-normal-side");

    write_workspace(&dir, false);
    let off = refused_names(&dir.join("migration"));

    write_workspace(&dir, true);
    let on = refused_names(&dir.join("migration"));

    assert_eq!(off, ["pm"]);
    // Another member of the workspace turns the feature on.
    assert_eq!(on, ["helper", "pm"]);
}
