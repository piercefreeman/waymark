//! The crate prefix of a Rust-code migration's crate: what its crate
//! identifier begins with, before `<version>-<description>`. The crate's
//! manifest carries it:
//!
//! ```toml
//! [package.metadata.waymark-migration]
//! crate-prefix = "waymark-backend-postgres-migration-"
//! ```
//!
//! or takes the workspace's, as cargo spells that for its own keys:
//!
//! ```toml
//! [package.metadata.waymark-migration]
//! crate-prefix.workspace = true
//!
//! # In the workspace's manifest:
//! [workspace.metadata.waymark-migration]
//! crate-prefix = "waymark-backend-postgres-migration-"
//! ```
//!
//! Cargo leaves both tables to the tools that read them, so the manifest
//! is read through `cargo metadata`, and the workspace's value is looked
//! up here.

use std::path::{Path, PathBuf};

/// The table of the manifest's metadata the migration's keys are in.
const TABLE: &str = "waymark-migration";

/// The key of the crate prefix.
const KEY: &str = "crate-prefix";

/// The crate prefix of a migration's crate, and where it came from.
#[derive(Debug)]
pub struct CratePrefix {
    /// The crate prefix.
    pub prefix: String,

    /// The workspace's manifest, when the prefix is the workspace's: the
    /// compiler has to watch it, as it watches no file of the workspace on
    /// its own. It watches the whole file, so any edit of the workspace's
    /// manifest compiles the migration's crate again, and every crate that
    /// depends on it; a crate that has a prefix of its own has none of this.
    pub workspace_manifest: Option<PathBuf>,
}

/// Error returned by [`read`].
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// `cargo metadata` failed.
    #[error("reading the manifest through `cargo metadata`: {0}")]
    Metadata(#[source] cargo_metadata::Error),

    /// The output of `cargo metadata` has no package with the manifest.
    #[error("`cargo metadata` has no package with the manifest {}", .manifest_path.display())]
    PackageNotFound {
        /// The manifest.
        manifest_path: PathBuf,
    },

    /// The manifest has no crate prefix.
    #[error(
        "the manifest has no `[package.metadata.{TABLE}] {KEY}`: a string, or `{KEY}.workspace = \
         true` for the workspace's `[workspace.metadata.{TABLE}] {KEY}`"
    )]
    NoCratePrefix,

    /// The manifest's crate prefix is neither a string nor
    /// `workspace = true`.
    #[error(
        "`[package.metadata.{TABLE}] {KEY}` is a string, or `{KEY}.workspace = true`, not \
         {value}"
    )]
    CratePrefixOutOfShape {
        /// The value, as `cargo metadata` gives it.
        value: String,
    },

    /// The manifest takes the workspace's crate prefix, and the workspace
    /// has none that is a string.
    #[error(
        "`{KEY}.workspace = true` takes the workspace's `[workspace.metadata.{TABLE}] {KEY}`, \
         which is not a string there"
    )]
    NoWorkspaceCratePrefix,
}

/// Read the crate prefix out of the manifest of the crate at
/// `manifest_dir`, through `cargo metadata`, with `--frozen`: it reads
/// the manifests and nothing else.
pub fn read(manifest_dir: &Path) -> Result<CratePrefix, ReadError> {
    let manifest_path = manifest_dir.join("Cargo.toml");

    let metadata = cargo_metadata::MetadataCommand::new()
        .manifest_path(&manifest_path)
        .no_deps()
        .other_options(vec!["--frozen".to_owned()])
        .exec()
        .map_err(ReadError::Metadata)?;

    let Some(package) = metadata
        .packages
        .iter()
        .find(|package| package.manifest_path.as_std_path() == manifest_path)
    else {
        return Err(ReadError::PackageNotFound { manifest_path });
    };

    let Some(value) = package.metadata.get(TABLE).and_then(|table| table.get(KEY)) else {
        return Err(ReadError::NoCratePrefix);
    };

    if let Some(prefix) = value.as_str() {
        return Ok(CratePrefix {
            prefix: prefix.to_owned(),
            workspace_manifest: None,
        });
    }

    let takes_the_workspaces = value.as_object().is_some_and(|object| {
        object.len() == 1 && object.get("workspace").and_then(|value| value.as_bool()) == Some(true)
    });
    if !takes_the_workspaces {
        return Err(ReadError::CratePrefixOutOfShape {
            value: value.to_string(),
        });
    }

    let Some(prefix) = metadata
        .workspace_metadata
        .get(TABLE)
        .and_then(|table| table.get(KEY))
        .and_then(|value| value.as_str())
    else {
        return Err(ReadError::NoWorkspaceCratePrefix);
    };

    Ok(CratePrefix {
        prefix: prefix.to_owned(),
        workspace_manifest: Some(
            metadata
                .workspace_root
                .join("Cargo.toml")
                .into_std_path_buf(),
        ),
    })
}

#[cfg(test)]
mod tests;
