//! The SQL files checksums of a crate with SQL-file migrations: the digest
//! each of its SQL files had when the migrations were approved.

#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The file of a crate's SQL files checksums, beside the crate's manifest.
pub const SQL_FILES_CHECKSUMS_FILE: &str = "migrations-engine-sql-files-checksums.json";

/// The SQL files checksums of a crate.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlFilesChecksums {
    /// The digest of each SQL file, by the file's path from the manifest's
    /// directory with `/` between its parts.
    pub files: BTreeMap<String, String>,
}

/// Error returned by [`read_sql_files_checksums`].
#[derive(Debug, thiserror::Error)]
pub enum ReadSqlFilesChecksumsError {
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

    /// The file is not SQL files checksums.
    #[error("{} is not SQL files checksums: {error}", .path.display())]
    Parse {
        /// The file.
        path: PathBuf,

        /// Why it is not.
        #[source]
        error: serde_json::Error,
    },

    /// A path the file keeps is not in the form a checksums file keeps.
    #[error("{} keeps a path out of form: {error}", .path.display())]
    PathOutOfForm {
        /// The file.
        path: PathBuf,

        /// The path out of form.
        #[source]
        error: waymark_migrations_source_checksums_core::NotARelativePathError,
    },
}

/// Read the SQL files checksums of the crate whose manifest is in
/// `manifest_dir`.
pub fn read_sql_files_checksums(
    manifest_dir: &Path,
) -> Result<SqlFilesChecksums, ReadSqlFilesChecksumsError> {
    let path = manifest_dir.join(SQL_FILES_CHECKSUMS_FILE);

    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(ReadSqlFilesChecksumsError::NotFound { path });
        }
        Err(error) => return Err(ReadSqlFilesChecksumsError::Read { path, error }),
    };

    // Bytes that are not UTF-8 are not checksums, as other text is not.
    let checksums: SqlFilesChecksums = match serde_json::from_slice(&bytes) {
        Ok(checksums) => checksums,
        Err(error) => return Err(ReadSqlFilesChecksumsError::Parse { path, error }),
    };

    for file in checksums.files.keys() {
        if let Err(error) = waymark_migrations_source_checksums_core::check_relative_path(file) {
            return Err(ReadSqlFilesChecksumsError::PathOutOfForm { path, error });
        }
    }

    Ok(checksums)
}

#[cfg(test)]
mod tests;
