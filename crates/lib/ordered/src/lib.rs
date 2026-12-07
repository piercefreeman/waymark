//! Collections whose items are known to be in order.

#![warn(missing_docs)]

pub mod strictness;

/// A collection whose items are in order by the `OrderBy` each of them
/// gives, in the order iterating `&Collection` gives them.
///
/// How strict the order is comes from `Strictness`.
/// [`strictness::Strict`], the default, asks each item to come strictly
/// after the one before it; [`strictness::NonStrict`] lets equal items
/// follow each other.
///
/// The constructors check the order once; the collection is not changed
/// after.
pub struct Ordered<Collection, OrderBy, Strictness = strictness::Strict> {
    /// The checked collection.
    collection: Collection,

    /// What the order is by, and how strict it is.
    order: core::marker::PhantomData<fn() -> (OrderBy, Strictness)>,
}

/// Error returned by the constructors of [`Ordered`]: the items are not
/// in order.
#[derive(Debug, thiserror::Error)]
#[error("the items are not in order")]
pub struct UnorderedError;

impl<Collection, OrderBy, Strictness> Ordered<Collection, OrderBy, Strictness>
where
    for<'a> &'a Collection: IntoIterator<Item: AsRef<OrderBy>>,
    OrderBy: Ord,
    Strictness: strictness::Strictness,
{
    /// Check that the items of `collection` are in order, and give it back
    /// as an ordered one.
    pub fn new(collection: Collection) -> Result<Self, UnorderedError> {
        if !is_in_order::<_, _, Strictness>(&collection) {
            return Err(UnorderedError);
        }

        Ok(Self {
            collection,
            order: core::marker::PhantomData,
        })
    }
}

impl<Collection, OrderBy> Ordered<Collection, OrderBy, strictness::Strict>
where
    for<'a> &'a Collection: IntoIterator<Item: AsRef<OrderBy>>,
    OrderBy: Ord,
{
    /// Check that each item of `collection` comes strictly after the one
    /// before it, and give it back as an ordered one.
    pub fn strict(collection: Collection) -> Result<Self, UnorderedError> {
        Self::new(collection)
    }
}

impl<Collection, OrderBy> Ordered<Collection, OrderBy, strictness::NonStrict>
where
    for<'a> &'a Collection: IntoIterator<Item: AsRef<OrderBy>>,
    OrderBy: Ord,
{
    /// Check that no item of `collection` comes before the one before it,
    /// and give it back as an ordered one.
    ///
    /// The strictness has a default, so a turbofish of the first two
    /// parameters alone is the strict type: spell the third as `_`, as in
    /// `Ordered::<Vec<Item>, u32, _>::non_strict(items)`.
    pub fn non_strict(collection: Collection) -> Result<Self, UnorderedError> {
        Self::new(collection)
    }
}

impl<Collection, OrderBy, Strictness> Ordered<Collection, OrderBy, Strictness> {
    /// The collection, in order.
    pub fn collection(&self) -> &Collection {
        &self.collection
    }

    /// The collection, in order.
    pub fn into_collection(self) -> Collection {
        self.collection
    }
}

// Written by hand: a derive would ask `OrderBy` and `Strictness` to be
// `Debug` too, and only the collection is in here.
impl<Collection, OrderBy, Strictness> core::fmt::Debug for Ordered<Collection, OrderBy, Strictness>
where
    Collection: core::fmt::Debug,
{
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_tuple("Ordered")
            .field(&self.collection)
            .finish()
    }
}

/// Whether the items of `collection` are in order as `Strictness` has it.
fn is_in_order<Collection, OrderBy, Strictness>(collection: &Collection) -> bool
where
    for<'a> &'a Collection: IntoIterator<Item: AsRef<OrderBy>>,
    OrderBy: Ord,
    Strictness: strictness::Strictness,
{
    collection
        .into_iter()
        .is_sorted_by(|previous, item| Strictness::in_order(previous.as_ref(), item.as_ref()))
}

#[cfg(test)]
mod tests;
