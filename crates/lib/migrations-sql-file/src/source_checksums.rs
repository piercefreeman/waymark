//! The check and the update of the SQL files checksums of a crate with
//! SQL-file migrations, run by the test [`crate::source_checksums_test!`]
//! adds to the crate.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use waymark_migrations_source_checksums_core::{
    CrateRelativePath, NotACrateRelativePathError, source_digest,
};
use waymark_migrations_sql_file_core::{
    ReadSqlFilesChecksumsError, SQL_FILES_CHECKSUMS_FILE, SqlFilesChecksums,
    read_sql_files_checksums,
};

/// The extension of an SQL-file migration's file.
const SQL_EXTENSION: &str = ".sql";

/// The most directories the walk lists, `migrations_dir` included: it
/// bounds the walk whatever the tree under it holds, symbolic links
/// included, even on a system with no limit on the links one path follows.
const MAX_DIRECTORIES_LISTED: usize = 1024;

/// Error returned by [`compute_sql_files_checksums`].
#[derive(Debug, thiserror::Error)]
pub enum ComputeSqlFilesChecksumsError {
    /// A directory could not be listed.
    #[error("listing the directory {}: {error}", .path.display())]
    ListDirectory {
        /// The directory.
        path: PathBuf,

        /// Why it could not be listed.
        #[source]
        error: std::io::Error,
    },

    /// The walk would list more directories than it lists at most.
    #[error(
        "more than {limit} directories under {}, the most the walk lists",
        .migrations_dir.display()
    )]
    TooManyDirectories {
        /// The directory of the migrations.
        migrations_dir: PathBuf,

        /// The most directories the walk lists.
        limit: usize,
    },

    /// A directory has a directory or an SQL file whose name is not
    /// Unicode.
    #[error(
        "the directory {} has a directory or an SQL file whose name is not valid UTF-8",
        .directory.display()
    )]
    FileNameNotUtf8 {
        /// The directory.
        directory: PathBuf,
    },

    /// A path from the manifest's directory is not a crate-relative path:
    /// `migrations_dir` itself, or a path under it with a name that has a
    /// `\` or a `:`.
    #[error("{0}")]
    NotCrateRelative(#[source] NotACrateRelativePathError),

    /// An SQL file could not be read, or a symbolic link could not be
    /// followed.
    #[error("reading {}: {error}", .path.display())]
    ReadFile {
        /// The file or the link.
        path: PathBuf,

        /// Why it could not be read.
        #[source]
        error: std::io::Error,
    },
}

/// Compute the SQL files checksums the SQL files under `migrations_dir`
/// make: read every SQL file under it, at any depth, and give the digest
/// of each by the file's path from `manifest_dir`.
///
/// `migrations_dir` is a directory from `manifest_dir`, as a
/// crate-relative path. A symbolic link under it is followed, as
/// `migration!` reads through it, and a link to nothing (an editor's lock
/// link next to a file included) is left out. A directory is gone into and
/// a regular file whose name ends in `.sql` is read, either one through a
/// link too; every other entry is left out. A directory or an SQL file
/// whose name is not UTF-8 is an error; any other entry's name is not
/// looked at. The walk lists a bounded number of directories, and a link
/// back to a directory above it is an error, as is a directory that is not
/// there. Nothing is written.
pub fn compute_sql_files_checksums(
    manifest_dir: &Path,
    migrations_dir: &str,
) -> Result<SqlFilesChecksums, ComputeSqlFilesChecksumsError> {
    CrateRelativePath::new(migrations_dir)
        .map_err(ComputeSqlFilesChecksumsError::NotCrateRelative)?;

    let mut files = BTreeMap::new();

    // The directories still to list, each by its path from the manifest's
    // directory.
    let mut pending = vec![migrations_dir.to_owned()];

    // The directories listed so far.
    let mut listed = 0;

    while let Some(listed_directory) = pending.pop() {
        if listed == MAX_DIRECTORIES_LISTED {
            return Err(ComputeSqlFilesChecksumsError::TooManyDirectories {
                migrations_dir: manifest_dir.join(migrations_dir),
                limit: MAX_DIRECTORIES_LISTED,
            });
        }
        listed += 1;

        let directory = manifest_dir.join(&listed_directory);

        let entries = std::fs::read_dir(&directory).map_err(|error| {
            ComputeSqlFilesChecksumsError::ListDirectory {
                path: directory.clone(),
                error,
            }
        })?;

        for entry in entries {
            let entry = entry.map_err(|error| ComputeSqlFilesChecksumsError::ListDirectory {
                path: directory.clone(),
                error,
            })?;

            let file_type = entry.file_type().map_err(|error| {
                ComputeSqlFilesChecksumsError::ListDirectory {
                    path: directory.clone(),
                    error,
                }
            })?;

            let path = entry.path();

            // A symbolic link is followed, as `migration!` reads through it;
            // one to nothing is an editor's lock link, neither a directory
            // nor an SQL file.
            let file_type = if file_type.is_symlink() {
                match std::fs::metadata(&path) {
                    Ok(metadata) => metadata.file_type(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        return Err(ComputeSqlFilesChecksumsError::ReadFile { path, error });
                    }
                }
            } else {
                file_type
            };

            let file_name = entry.file_name();
            let is_dir = file_type.is_dir();

            // Any other entry is left out by its kind and its name alone,
            // which need not be Unicode.
            if !is_dir
                && !(file_type.is_file()
                    && file_name
                        .as_encoded_bytes()
                        .ends_with(SQL_EXTENSION.as_bytes()))
            {
                continue;
            }

            let Ok(name) = file_name.into_string() else {
                return Err(ComputeSqlFilesChecksumsError::FileNameNotUtf8 { directory });
            };
            let listed_path = format!("{listed_directory}/{name}");

            if is_dir {
                CrateRelativePath::new(&listed_path)
                    .map_err(ComputeSqlFilesChecksumsError::NotCrateRelative)?;
                pending.push(listed_path);

                continue;
            }

            let file = CrateRelativePath::new(&listed_path)
                .map_err(ComputeSqlFilesChecksumsError::NotCrateRelative)?;

            let bytes = std::fs::read(&path)
                .map_err(|error| ComputeSqlFilesChecksumsError::ReadFile { path, error })?;

            files.insert(file, source_digest(&bytes));
        }
    }

    Ok(SqlFilesChecksums { files })
}

/// Error returned by [`write_sql_files_checksums`].
#[derive(Debug, thiserror::Error)]
pub enum WriteSqlFilesChecksumsError {
    /// The checksums could not be put into the text of their file.
    #[error("rendering the checksums: {0}")]
    Render(#[source] serde_json::Error),

    /// The file could not be written.
    #[error("writing {}: {error}", .path.display())]
    Write {
        /// The file.
        path: PathBuf,

        /// Why it could not be written.
        #[source]
        error: std::io::Error,
    },
}

/// Write `checksums` as the SQL files checksums of the crate whose
/// manifest is in `manifest_dir`: the files' paths in their order, one to
/// a line.
pub fn write_sql_files_checksums(
    manifest_dir: &Path,
    checksums: &SqlFilesChecksums,
) -> Result<(), WriteSqlFilesChecksumsError> {
    let mut text =
        serde_json::to_string_pretty(checksums).map_err(WriteSqlFilesChecksumsError::Render)?;
    text.push('\n');

    let path = manifest_dir.join(SQL_FILES_CHECKSUMS_FILE);

    std::fs::write(&path, text).map_err(|error| WriteSqlFilesChecksumsError::Write { path, error })
}

/// One way the SQL files checksums of a crate are not what its SQL files
/// make them.
#[derive(Debug)]
pub enum Difference {
    /// The crate has no checksums.
    NoChecksums,

    /// The file of the checksums is not SQL files checksums.
    UnreadableChecksums(serde_json::Error),

    /// The crate has an SQL file the checksums do not.
    FileAdded(CrateRelativePath),

    /// The checksums have an SQL file the crate does not.
    FileRemoved(CrateRelativePath),

    /// An SQL file has another digest than the checksums have for it.
    FileChanged(CrateRelativePath),
}

impl std::fmt::Display for Difference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoChecksums => write!(formatter, "the crate has no {SQL_FILES_CHECKSUMS_FILE}"),
            Self::UnreadableChecksums(error) => {
                write!(
                    formatter,
                    "{SQL_FILES_CHECKSUMS_FILE} cannot be read: {error}"
                )
            }
            Self::FileAdded(path) => write!(formatter, "file added: {}", path.as_str()),
            Self::FileRemoved(path) => write!(formatter, "file removed: {}", path.as_str()),
            Self::FileChanged(path) => write!(formatter, "file changed: {}", path.as_str()),
        }
    }
}

/// The lines of `differences`, one difference to a line.
fn difference_lines(differences: &[Difference]) -> String {
    let mut lines = String::new();

    for difference in differences {
        lines.push_str(&format!("\n    {difference}"));
    }

    lines
}

/// How `stored`, the checksums as their file has them, differ from
/// `computed`, the checksums the SQL files make: nothing when they are
/// the same.
fn differences(stored: &SqlFilesChecksums, computed: &SqlFilesChecksums) -> Vec<Difference> {
    let mut differences = Vec::new();

    for (path, digest) in &computed.files {
        match stored.files.get(path) {
            None => differences.push(Difference::FileAdded(path.clone())),
            Some(stored_digest) if stored_digest != digest => {
                differences.push(Difference::FileChanged(path.clone()));
            }
            Some(_) => {}
        }
    }

    for path in stored.files.keys() {
        if !computed.files.contains_key(path) {
            differences.push(Difference::FileRemoved(path.clone()));
        }
    }

    differences
}

/// Error returned by [`check_or_update`].
#[derive(Debug, thiserror::Error)]
pub enum CheckOrUpdateError {
    /// The checksums the SQL files make could not be computed.
    #[error("computing the SQL files checksums: {0}")]
    ComputeSqlFilesChecksums(#[source] ComputeSqlFilesChecksumsError),

    /// The checksums could not be read.
    #[error("reading the SQL files checksums: {0}")]
    ReadSqlFilesChecksums(#[source] ReadSqlFilesChecksumsError),

    /// The checksums could not be written.
    #[error("writing the SQL files checksums: {0}")]
    WriteSqlFilesChecksums(#[source] WriteSqlFilesChecksumsError),

    /// The checksums are not what the SQL files make them.
    #[error(
        "{SQL_FILES_CHECKSUMS_FILE} is not what the SQL files make it:{}",
        difference_lines(.differences)
    )]
    OutOfDate {
        /// How the checksums differ.
        differences: Vec<Difference>,
    },
}

/// Check the SQL files checksums of the crate whose manifest is in
/// `manifest_dir` against the SQL files under `migrations_dir`. When they
/// differ and `update` is `true`, write the checksums the SQL files make
/// instead.
///
/// `migrations_dir` is the directory of the crate's SQL-file migrations,
/// from the manifest's directory, as a crate-relative path.
pub fn check_or_update(
    manifest_dir: &Path,
    migrations_dir: &str,
    update: bool,
) -> Result<(), CheckOrUpdateError> {
    let computed = compute_sql_files_checksums(manifest_dir, migrations_dir)
        .map_err(CheckOrUpdateError::ComputeSqlFilesChecksums)?;

    // Checksums that are not there or are not checksums are differences:
    // writing them anew is what mends each.
    let differences = match read_sql_files_checksums(manifest_dir) {
        Ok(stored) => differences(&stored, &computed),
        Err(ReadSqlFilesChecksumsError::NotFound { path: _ }) => vec![Difference::NoChecksums],
        Err(ReadSqlFilesChecksumsError::Parse { path: _, error }) => {
            vec![Difference::UnreadableChecksums(error)]
        }
        Err(error @ ReadSqlFilesChecksumsError::Read { .. }) => {
            return Err(CheckOrUpdateError::ReadSqlFilesChecksums(error));
        }
    };

    if differences.is_empty() {
        return Ok(());
    }

    if !update {
        return Err(CheckOrUpdateError::OutOfDate { differences });
    }

    write_sql_files_checksums(manifest_dir, &computed)
        .map_err(CheckOrUpdateError::WriteSqlFilesChecksums)
}

/// Add to a crate with SQL-file migrations the test of its SQL files
/// checksums.
///
/// ```ignore
/// waymark_migrations_sql_file::source_checksums_test!("migrations");
/// ```
///
/// The argument is the directory of the crate's SQL-file migrations, from
/// the directory of the crate's manifest, spelled as [`migration!`] takes
/// a path: any other path does not compile.
///
/// [`migration!`]: crate::migration!
///
/// The test checks `migrations-engine-sql-files-checksums.json`, the file
/// beside the crate's manifest, against the SQL files under that
/// directory. When the file is out of date, the test says how to write it
/// anew.
///
/// The test writes the file anew itself when, as it runs,
/// `WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS` is `true`, or
/// `WAYMARK_MIGRATIONS_TESTS_WRITE_SOURCE_CHECKSUMS` is. The second is
/// read by the tests alone: turning it on or off compiles nothing again.
#[macro_export]
macro_rules! source_checksums_test {
    ($migrations_dir:literal $(,)?) => {
        $crate::macro_support::source_checksums_test_at!($crate, $migrations_dir);
    };
}

#[cfg(test)]
mod tests;
