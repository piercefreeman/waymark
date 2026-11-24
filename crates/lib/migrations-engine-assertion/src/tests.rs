//! Tests of the assertion interface's own types.

use super::{Assertion as _, NoAssertions, Outcome};
use crate::test_helpers::ready;

#[test]
fn no_assertions_always_hold() {
    let mut connection = Vec::<&str>::new();

    let no_assertions = NoAssertions {
        connection_type: core::marker::PhantomData,
    };

    let checked = ready(no_assertions.check(&mut connection));

    assert!(matches!(checked, Ok(Outcome::Holds)));
    assert!(connection.is_empty());
}
