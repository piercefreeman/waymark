//! The spelling of a migration source's digest.

#![warn(missing_docs)]

use sha2::Digest as _;

/// The SHA-256 digest of `bytes` in hex, after `sha256:`.
pub fn source_digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(sha2::Sha256::digest(bytes)))
}

#[cfg(test)]
mod tests;
