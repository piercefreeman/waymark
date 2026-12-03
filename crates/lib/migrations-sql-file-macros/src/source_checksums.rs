//! The check of an SQL file against the SQL files checksums of its crate,
//! done when the crate is compiled.
//!
//! The checksums are written by the test the crate has for them; see
//! `waymark_migrations_sql_file::source_checksums`.

use std::path::{Path, PathBuf};

use waymark_migrations_source_checksums_core::CrateRelativePath;

use waymark_migrations_sql_file_core::{
    ReadSqlFilesChecksumsError, SQL_FILES_CHECKSUMS_FILE, read_sql_files_checksums,
};

/// The way an SQL file does not match the SQL files checksums of its
/// crate. It shows as a line of the compiler's message.
#[derive(Debug)]
pub enum Difference {
    /// The crate has no checksums.
    NoChecksums,

    /// The checksums cannot be read.
    UnreadableChecksums {
        /// Why they cannot be read.
        error: String,
    },

    /// The checksums do not have the file.
    NotListed {
        /// The path the file was looked for under.
        path: String,
    },

    /// The file has another digest than the checksums have for it.
    Changed {
        /// The digest the checksums have.
        expected: String,

        /// The digest of the file as it is.
        actual: String,
    },
}

impl std::fmt::Display for Difference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoChecksums => write!(formatter, "the crate has no {SQL_FILES_CHECKSUMS_FILE}"),
            Self::UnreadableChecksums { error } => {
                write!(
                    formatter,
                    "{SQL_FILES_CHECKSUMS_FILE} cannot be read: {error}"
                )
            }
            Self::NotListed { path } => {
                write!(
                    formatter,
                    "{SQL_FILES_CHECKSUMS_FILE} does not have {path:?}: it has the files of the \
                     directory the crate's checksums test is given"
                )
            }
            Self::Changed { expected, actual } => {
                write!(formatter, "expected {expected}, got {actual}")
            }
        }
    }
}

/// What the comparison of an SQL file with the checksums of its crate
/// came to.
#[derive(Debug)]
pub struct Compared {
    /// How the file differs from the checksums; nothing when they have the
    /// file with its digest.
    pub difference: Option<Difference>,

    /// The checksums file, when the comparison read its bytes: the
    /// compiler has to watch it for the check to run again when it
    /// changes. A file that is not there, or that cannot be read, is not
    /// watched: the compiler could not read it either.
    pub watched: Option<PathBuf>,
}

/// Compare the SQL file with the digest `digest`, which the checksums
/// have under `path`, with the SQL files checksums of the crate at
/// `manifest_dir`.
pub fn compare(manifest_dir: &Path, path: &CrateRelativePath, digest: &str) -> Compared {
    let checksums_path = manifest_dir.join(SQL_FILES_CHECKSUMS_FILE);

    let checksums = match read_sql_files_checksums(manifest_dir) {
        Ok(checksums) => checksums,
        Err(ReadSqlFilesChecksumsError::NotFound { path: _ }) => {
            return Compared {
                difference: Some(Difference::NoChecksums),
                watched: None,
            };
        }
        Err(error @ ReadSqlFilesChecksumsError::Read { .. }) => {
            return Compared {
                difference: Some(Difference::UnreadableChecksums {
                    error: error.to_string(),
                }),
                watched: None,
            };
        }
        Err(error @ ReadSqlFilesChecksumsError::Parse { .. }) => {
            return Compared {
                difference: Some(Difference::UnreadableChecksums {
                    error: error.to_string(),
                }),
                watched: Some(checksums_path),
            };
        }
    };

    let difference = match checksums.files.get(path) {
        None => Some(Difference::NotListed {
            path: path.as_str().to_owned(),
        }),
        Some(expected) if digest != expected => Some(Difference::Changed {
            expected: expected.clone(),
            actual: digest.to_owned(),
        }),
        Some(_) => None,
    };

    Compared {
        difference,
        watched: Some(checksums_path),
    }
}

#[cfg(test)]
mod tests;
