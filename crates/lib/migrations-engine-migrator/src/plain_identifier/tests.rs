//! Tests of plain identifiers.

use super::PlainIdentifier;

#[test]
fn lowercase_letters_digits_and_underscores_are_a_plain_identifier() {
    for value in ["waymark_migrations", "_ledger", "a", "ledger_2"] {
        let identifier = PlainIdentifier::new(value).expect("a plain identifier");

        assert_eq!(identifier.as_str(), value);
    }
}

#[test]
fn anything_else_is_not_a_plain_identifier() {
    for value in [
        "", "2ledger", "Ledger", "led-ger", "led ger", "ledger\"", "lédger",
    ] {
        assert!(PlainIdentifier::new(value).is_err(), "{value:?} is refused");
    }
}

#[test]
fn the_macro_gives_a_static_plain_identifier() {
    const LEDGER: &PlainIdentifier = crate::plain_identifier!("waymark_test_ledger");

    assert_eq!(LEDGER.as_str(), "waymark_test_ledger");
}
