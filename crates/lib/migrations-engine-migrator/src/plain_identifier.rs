//! Plain identifiers: the form a ledger table's identifier has.

/// A plain identifier: lowercase ASCII letters, digits and `_`, not
/// starting with a digit, and not empty.
///
/// It is a `str` underneath, so a constant one is a
/// `&'static PlainIdentifier`; [`plain_identifier!`](macro@crate::plain_identifier)
/// makes one out of a literal, checked when the compiler evaluates it: used
/// in a `const` item, a literal that is not plain does not compile. It has
/// no `"`, so quote-wrapped it needs no escaping.
#[derive(Debug)]
#[repr(transparent)]
pub struct PlainIdentifier(str);

/// Error returned by [`PlainIdentifier::new`]: the text is not a plain
/// identifier.
#[derive(Debug, thiserror::Error)]
#[error(
    "not a plain identifier: it has to be lowercase ASCII letters, digits and `_`, not starting with a digit, and not empty"
)]
pub struct NotPlainIdentifierError;

impl PlainIdentifier {
    /// `value` as a plain identifier, when it is one.
    pub const fn new(value: &str) -> Result<&PlainIdentifier, NotPlainIdentifierError> {
        let bytes = value.as_bytes();

        let [first, ..] = bytes else {
            return Err(NotPlainIdentifierError);
        };

        if first.is_ascii_digit() {
            return Err(NotPlainIdentifierError);
        }

        let mut index = 0;

        while index < bytes.len() {
            let byte = bytes[index];

            if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_') {
                return Err(NotPlainIdentifierError);
            }

            index += 1;
        }

        // SAFETY: `PlainIdentifier` is `repr(transparent)` over `str`, so a
        // `&str` and a `&PlainIdentifier` have the same layout and the same
        // metadata; the lifetime is the one of `value`.
        Ok(unsafe { &*(value as *const str as *const PlainIdentifier) })
    }

    /// The identifier as text.
    pub const fn as_str(&self) -> &str {
        &self.0
    }
}

/// A `&'static` [`PlainIdentifier`] out of a string literal, checked when
/// the compiler evaluates it: used in a `const` item, a literal that is not
/// a plain identifier does not compile.
///
/// ```
/// const LEDGER: &waymark_migrations_engine_migrator::PlainIdentifier =
///     waymark_migrations_engine_migrator::plain_identifier!("migrations_ledger");
/// ```
///
/// ```compile_fail
/// const LEDGER: &waymark_migrations_engine_migrator::PlainIdentifier =
///     waymark_migrations_engine_migrator::plain_identifier!("Migrations-Ledger");
/// ```
#[macro_export]
macro_rules! plain_identifier {
    ($value:literal) => {
        const {
            match $crate::PlainIdentifier::new($value) {
                ::core::result::Result::Ok(identifier) => identifier,
                ::core::result::Result::Err(_) => {
                    ::core::panic!(::core::concat!("not a plain identifier: ", $value))
                }
            }
        }
    };
}

#[cfg(test)]
mod tests;
