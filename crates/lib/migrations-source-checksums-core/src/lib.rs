//! The spelling of a migration source's digest, and the crate-relative
//! paths a checksums file or a crate capture keeps.

#![warn(missing_docs)]

use sha2::Digest as _;

/// The SHA-256 digest of `bytes` in hex, after `sha256:`.
pub fn source_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(sha2::Sha256::digest(bytes)))
}

/// A path relative to the directory of a crate's manifest, in the one
/// spelling the checksums files and the crate captures keep: `/` between
/// its parts, none of them empty, `.` or `..`, and no `\` or `:` anywhere.
///
/// The check is of the text alone: no part of the path leaves the
/// manifest's directory, and under these rules a path has one spelling
/// only. Whether a file is there, and where a symbolic link on the way
/// leads, are not checked.
#[derive(Debug)]
pub struct CrateRelativePath(String);

/// Error returned by [`CrateRelativePath::new`]: the text is not a
/// crate-relative path.
#[derive(Debug, thiserror::Error)]
#[error(
    "{path:?} is not a crate-relative path with `/` between its parts: no empty, `.` or `..` \
     part, and no `\\` or `:`"
)]
pub struct NotACrateRelativePathError {
    /// The text.
    pub path: String,
}

impl CrateRelativePath {
    /// `path` as a crate-relative path, when it is one.
    pub fn new(path: &str) -> Result<Self, NotACrateRelativePathError> {
        let crate_relative = !path.contains(['\\', ':'])
            && path
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != "..");

        if !crate_relative {
            return Err(NotACrateRelativePathError {
                path: path.to_owned(),
            });
        }

        Ok(Self(path.to_owned()))
    }

    /// The path as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Clone for CrateRelativePath {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl PartialEq for CrateRelativePath {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for CrateRelativePath {}

impl PartialOrd for CrateRelativePath {
    fn partial_cmp(&self, other: &Self) -> Option<core::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CrateRelativePath {
    fn cmp(&self, other: &Self) -> core::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

impl serde::Serialize for CrateRelativePath {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for CrateRelativePath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let path = String::deserialize(deserializer)?;

        Self::new(&path).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests;
