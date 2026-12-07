//! How strict the order of an [`Ordered`](crate::Ordered) collection is.

/// How strict an order is: whether an item that follows another one is in
/// order after it.
///
/// The trait is sealed: the two markers of this module are the only
/// strictnesses there are.
pub trait Strictness: sealed::Sealed {
    /// Whether `value`, following `previous`, is in order after it.
    fn in_order<OrderBy>(previous: &OrderBy, value: &OrderBy) -> bool
    where
        OrderBy: Ord;
}

/// Each item comes strictly after the one before it: no two of them are
/// equal.
#[derive(Debug)]
pub enum Strict {}

/// No item comes before the one before it: equal items may follow each
/// other.
#[derive(Debug)]
pub enum NonStrict {}

impl Strictness for Strict {
    fn in_order<OrderBy>(previous: &OrderBy, value: &OrderBy) -> bool
    where
        OrderBy: Ord,
    {
        previous < value
    }
}

impl Strictness for NonStrict {
    fn in_order<OrderBy>(previous: &OrderBy, value: &OrderBy) -> bool
    where
        OrderBy: Ord,
    {
        previous <= value
    }
}

/// What keeps [`Strictness`] to the markers of this module.
mod sealed {
    /// A strictness of this module.
    pub trait Sealed {}

    impl Sealed for super::Strict {}

    impl Sealed for super::NonStrict {}
}
