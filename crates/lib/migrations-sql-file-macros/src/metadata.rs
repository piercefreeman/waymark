//! The metadata header of an SQL file: its lines from the top down to the
//! first empty one, each an annotation.

/// What every line of the header begins with.
const ANNOTATION_PREFIX: &str = "-- ";

/// What is between an annotation's key and its value.
const VALUE_SEPARATOR: char = ':';

/// The key of the annotation with the migration's revision.
const REVISION: &str = "revision";

/// The key of the annotation with whether the migration can run inside a
/// transaction.
const TRANSACTION_SUPPORT: &str = "transaction-support";

/// The value of the transaction support annotation of a migration that
/// can run inside a transaction.
const SUPPORTED: &str = "supported";

/// The value of the transaction support annotation of a migration that
/// cannot run inside a transaction.
const UNSUPPORTED: &str = "unsupported";

/// The annotations the header can have, for the messages.
const ANNOTATIONS: &str =
    "each `-- revision: <revision>` or `-- transaction-support: supported|unsupported`";

/// Whether a migration can run inside a transaction, as its header says.
#[derive(Debug)]
pub enum TransactionSupport {
    /// The migration can run inside a transaction.
    Supported,

    /// The migration cannot run inside a transaction.
    Unsupported,
}

/// What the metadata header of an SQL file says.
#[derive(Debug)]
pub struct Metadata {
    /// The migration's revision.
    pub revision: String,

    /// Whether the migration can run inside a transaction.
    pub transaction_support: TransactionSupport,
}

/// Error returned by [`parse`].
#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    /// The file starts with a UTF-8 byte-order mark, which the header's
    /// first line cannot begin with.
    #[error("the file starts with a UTF-8 byte-order mark: save it without one")]
    ByteOrderMark,

    /// A line of the header is not an annotation.
    #[error(
        "line {line} is in the metadata header and is not an annotation: the header is every \
         line down to the first empty one, {ANNOTATIONS}"
    )]
    NotAnAnnotation {
        /// The line's number, from 1.
        line: usize,
    },

    /// A line of the header is an annotation the header cannot have.
    #[error(
        "line {line}: the metadata header has no `{key}` annotation: it is every line down to \
         the first empty one, {ANNOTATIONS}"
    )]
    UnknownAnnotation {
        /// The line's number, from 1.
        line: usize,

        /// The annotation's key.
        key: String,
    },

    /// The header has an annotation more than once.
    #[error("line {line}: the metadata header has the `{key}` annotation more than once")]
    RepeatedAnnotation {
        /// The number, from 1, of the line that has it again.
        line: usize,

        /// The annotation's key.
        key: &'static str,
    },

    /// An annotation is written without its value.
    #[error("line {line}: the `{key}` annotation has no value")]
    NoValue {
        /// The line's number, from 1.
        line: usize,

        /// The annotation's key.
        key: &'static str,
    },

    /// The transaction support annotation has a value it cannot have.
    #[error(
        "line {line}: the `{TRANSACTION_SUPPORT}` annotation is `{SUPPORTED}` or \
         `{UNSUPPORTED}`, not `{value}`"
    )]
    UnknownTransactionSupport {
        /// The line's number, from 1.
        line: usize,

        /// The value the annotation has.
        value: String,
    },

    /// The header has no revision.
    #[error("the metadata header has no `-- revision: <revision>` line")]
    NoRevision,
}

/// An annotation as its line has it: the key, and the value when the line
/// has the separator. Both are without the whitespace around them.
fn annotation(line: &str) -> Option<(&str, Option<&str>)> {
    let annotation = line.strip_prefix(ANNOTATION_PREFIX)?;

    match annotation.split_once(VALUE_SEPARATOR) {
        Some((key, value)) => Some((key.trim(), Some(value.trim()))),
        None => Some((annotation.trim(), None)),
    }
}

/// Read the metadata header of the SQL file with the content `sql`.
///
/// The header is every line from the top down to the first empty one, or
/// to the last line of a file that has no empty one. Each is one of:
///
/// - `-- revision: <revision>`, once: the migration's revision, which is
///   not empty;
/// - `-- transaction-support: supported` or `unsupported`, at most once:
///   whether the migration can run inside a transaction; without it, it
///   can.
///
/// A file that starts with a UTF-8 byte-order mark is refused: the file is
/// embedded as it is, so the mark is not read past.
pub fn parse(sql: &str) -> Result<Metadata, ParseError> {
    if sql.starts_with('\u{feff}') {
        return Err(ParseError::ByteOrderMark);
    }

    let mut revision: Option<String> = None;
    let mut transaction_support: Option<TransactionSupport> = None;

    let header = sql
        .lines()
        .map(str::trim_end)
        .take_while(|line| !line.is_empty());

    for (index, text) in header.enumerate() {
        let line = index + 1;

        let Some((key, value)) = annotation(text) else {
            return Err(ParseError::NotAnAnnotation { line });
        };

        if key == REVISION {
            if revision.is_some() {
                return Err(ParseError::RepeatedAnnotation {
                    line,
                    key: REVISION,
                });
            }

            let Some(value) = value.filter(|value| !value.is_empty()) else {
                return Err(ParseError::NoValue {
                    line,
                    key: REVISION,
                });
            };

            revision = Some(value.to_owned());
        } else if key == TRANSACTION_SUPPORT {
            if transaction_support.is_some() {
                return Err(ParseError::RepeatedAnnotation {
                    line,
                    key: TRANSACTION_SUPPORT,
                });
            }

            let Some(value) = value.filter(|value| !value.is_empty()) else {
                return Err(ParseError::NoValue {
                    line,
                    key: TRANSACTION_SUPPORT,
                });
            };

            transaction_support = Some(match value {
                SUPPORTED => TransactionSupport::Supported,
                UNSUPPORTED => TransactionSupport::Unsupported,
                _ => {
                    return Err(ParseError::UnknownTransactionSupport {
                        line,
                        value: value.to_owned(),
                    });
                }
            });
        } else {
            return Err(ParseError::UnknownAnnotation {
                line,
                key: key.to_owned(),
            });
        }
    }

    let Some(revision) = revision else {
        return Err(ParseError::NoRevision);
    };

    Ok(Metadata {
        revision,
        transaction_support: transaction_support.unwrap_or(TransactionSupport::Supported),
    })
}

#[cfg(test)]
mod tests;
