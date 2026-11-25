//! The spelling of a migration source's digest, and the form of the paths
//! a checksums file or a crate capture keeps.

#![warn(missing_docs)]

use sha2::Digest as _;

/// The SHA-256 digest of `bytes` in hex, after `sha256:`.
pub fn source_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(sha2::Sha256::digest(bytes)))
}

/// Error returned by [`check_relative_path`]: the path is not in the form
/// a checksums file keeps.
#[derive(Debug, thiserror::Error)]
#[error(
    "{path:?} is not a relative path with `/` between its parts: no empty, `.` or `..` part, and \
     no `\\` or `:`"
)]
pub struct NotARelativePathError {
    /// The path.
    pub path: String,
}

/// Check that `path` is in the one form the paths of a crate's checksums
/// files, captures and path literals have: relative to the crate's
/// manifest, with `/` between its parts, none of them empty, `.` or `..`,
/// and no `\` or `:` anywhere. A path in that form refers to a file inside
/// the crate, the same one on every platform, and is spelled one way only.
pub fn check_relative_path(path: &str) -> Result<(), NotARelativePathError> {
    let in_form = !path.contains(['\\', ':'])
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..");

    if !in_form {
        return Err(NotARelativePathError {
            path: path.to_owned(),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests;
