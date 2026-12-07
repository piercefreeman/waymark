//! The crate capture of a Rust-code migration: what the files of its
//! crate and the packages it depends on were when the migration was
//! approved.

#![warn(missing_docs)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// The file of a migration's crate capture, beside the crate's manifest.
pub const CRATE_CAPTURE_FILE: &str = "migrations-engine-crate-capture.json";

/// The crate capture of a Rust-code migration.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrateCapture {
    /// The digest of each file of the crate, by the file's path.
    pub files: BTreeMap<waymark_migrations_source_checksums_core::CrateRelativePath, String>,

    /// The packages the crate depends on, one line each; a package built for
    /// the target and for the host with other features has two.
    pub dependencies: BTreeSet<String>,
}

/// Error returned by [`read_crate_capture`].
#[derive(Debug, thiserror::Error)]
pub enum ReadCrateCaptureError {
    /// The file is not there.
    #[error("{} is not there", .path.display())]
    NotFound {
        /// The file.
        path: PathBuf,
    },

    /// The file could not be read.
    #[error("reading {}: {error}", .path.display())]
    Read {
        /// The file.
        path: PathBuf,

        /// Why it could not be read.
        #[source]
        error: std::io::Error,
    },

    /// The file is not a crate capture, a key that is not a crate-relative
    /// path included.
    #[error("{} is not a crate capture: {error}", .path.display())]
    Parse {
        /// The file.
        path: PathBuf,

        /// Why it is not.
        #[source]
        error: serde_json::Error,
    },
}

/// Read the crate capture of the crate whose manifest is in
/// `manifest_dir`.
pub fn read_crate_capture(manifest_dir: &Path) -> Result<CrateCapture, ReadCrateCaptureError> {
    let path = manifest_dir.join(CRATE_CAPTURE_FILE);

    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ReadCrateCaptureError::NotFound { path });
        }
        Err(error) => return Err(ReadCrateCaptureError::Read { path, error }),
    };

    // The file is read raw so that bytes that are not UTF-8 fail the parse,
    // as `Parse`, which writing the capture anew mends, and not the read.
    match serde_json::from_slice(&bytes) {
        Ok(capture) => Ok(capture),
        Err(error) => Err(ReadCrateCaptureError::Parse { path, error }),
    }
}

/// The text of the file of `capture`: each file with its digest, in their
/// order, then the dependencies in theirs, one to a line.
pub fn render_crate_capture(capture: &CrateCapture) -> String {
    let mut text = serde_json::to_string_pretty(capture).expect(
        "a capture renders: its maps have string keys, and the text is written into memory",
    );

    text.push('\n');

    text
}

#[cfg(test)]
mod tests;
