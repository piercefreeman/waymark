//! The version and the description in the identifier of a Rust-code
//! migration's crate: `<crate prefix><version>-<description>`.

/// What the identifier of a Rust-code migration's crate says.
#[derive(Debug)]
pub struct Parsed {
    /// The migration's version.
    pub version: u32,

    /// The migration's description.
    pub description: String,
}

/// Error returned by [`parse`].
#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    /// The identifier does not begin with the crate prefix.
    #[error("the crate identifier does not begin with the crate prefix {prefix:?}")]
    NoPrefix {
        /// The crate prefix.
        prefix: String,
    },

    /// Nothing separates a version from a description after the prefix.
    #[error("the crate identifier is not <crate prefix><version>-<description>")]
    NoSeparator,

    /// What is after the prefix, up to the next dash, is not digits alone.
    #[error("the version {version:?} is not made of digits alone")]
    VersionNotDigits {
        /// What is between the prefix and the next dash.
        version: String,
    },

    /// The digits are a number no migration version can be.
    #[error("the version {version:?} is not a number a migration version can be: {error}")]
    VersionOutOfRange {
        /// What is between the prefix and the next dash.
        version: String,

        /// Why it is not a version.
        #[source]
        error: std::num::ParseIntError,
    },

    /// Nothing comes after the version's dash.
    #[error("the description is empty")]
    EmptyDescription,

    /// The description begins or ends with a dash, or has two in a row:
    /// one of its words is empty.
    #[error("the description has an empty word: `{description}`; separate its words with one `-`")]
    EmptyWord {
        /// The description, as the crate identifier has it.
        description: String,
    },
}

/// Read `<prefix><version>-<description>` out of `crate_name`: the
/// version is the digits after `prefix`, up to the next dash, and the
/// description is the rest, with its dashes as spaces. Each word of the
/// description is at least one character long.
pub fn parse(crate_name: &str, prefix: &str) -> Result<Parsed, ParseError> {
    let Some(migration) = crate_name.strip_prefix(prefix) else {
        return Err(ParseError::NoPrefix {
            prefix: prefix.to_owned(),
        });
    };

    let Some((version, description)) = migration.split_once('-') else {
        return Err(ParseError::NoSeparator);
    };

    if version.is_empty() || !version.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ParseError::VersionNotDigits {
            version: version.to_owned(),
        });
    }

    let parsed_version: u32 = version
        .parse()
        .map_err(|error| ParseError::VersionOutOfRange {
            version: version.to_owned(),
            error,
        })?;

    if description.is_empty() {
        return Err(ParseError::EmptyDescription);
    }

    if description.split('-').any(str::is_empty) {
        return Err(ParseError::EmptyWord {
            description: description.to_owned(),
        });
    }

    Ok(Parsed {
        version: parsed_version,
        description: description.replace('-', " "),
    })
}

#[cfg(test)]
mod tests;
