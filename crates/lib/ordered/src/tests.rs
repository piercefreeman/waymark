//! Tests of ordered collections.

use super::{Ordered, strictness};

/// An item ordered by its key; its label is not part of the order.
#[derive(Debug)]
struct Item {
    key: u32,
    label: &'static str,
}

impl AsRef<u32> for Item {
    fn as_ref(&self) -> &u32 {
        &self.key
    }
}

fn items(keys: &[u32]) -> Vec<Item> {
    keys.iter()
        .map(|key| Item {
            key: *key,
            label: "",
        })
        .collect()
}

#[test]
fn strict_order_holds_for_increasing_keys() {
    let ordered = Ordered::<Vec<Item>, u32>::strict(items(&[1, 2, 5])).expect("in order");

    let keys: Vec<u32> = ordered.collection().iter().map(|item| item.key).collect();
    assert_eq!(keys, [1, 2, 5]);
}

#[test]
fn empty_and_single_item_collections_are_in_order() {
    assert!(Ordered::<Vec<Item>, u32>::strict(Vec::new()).is_ok());
    assert!(Ordered::<Vec<Item>, u32>::strict(items(&[7])).is_ok());
    assert!(Ordered::<Vec<Item>, u32, _>::non_strict(Vec::new()).is_ok());
    assert!(Ordered::<Vec<Item>, u32, _>::non_strict(items(&[7])).is_ok());
}

#[test]
fn strict_order_refuses_equal_keys() {
    let equal = vec![Item { key: 3, label: "a" }, Item { key: 3, label: "b" }];

    assert!(Ordered::<Vec<Item>, u32>::strict(equal).is_err());
}

#[test]
fn non_strict_order_lets_equal_keys_follow_each_other() {
    assert!(Ordered::<Vec<Item>, u32, _>::non_strict(items(&[1, 3, 3, 4])).is_ok());
}

#[test]
fn both_orders_refuse_a_lower_key_after_a_higher_one() {
    assert!(Ordered::<Vec<Item>, u32>::strict(items(&[1, 4, 2])).is_err());
    assert!(Ordered::<Vec<Item>, u32, _>::non_strict(items(&[1, 4, 2])).is_err());
}

#[test]
fn new_is_strict_by_default() {
    assert!(Ordered::<Vec<Item>, u32>::new(items(&[2, 2])).is_err());
    assert!(Ordered::<Vec<Item>, u32, strictness::NonStrict>::new(items(&[2, 2])).is_ok());
}

#[test]
fn collection_comes_back_as_it_was_given() {
    let ordered = Ordered::<Vec<Item>, u32>::strict(vec![
        Item {
            key: 1,
            label: "first",
        },
        Item {
            key: 2,
            label: "second",
        },
    ])
    .expect("in order");

    let labels: Vec<&str> = ordered
        .into_collection()
        .into_iter()
        .map(|item| item.label)
        .collect();
    assert_eq!(labels, ["first", "second"]);
}

#[test]
fn unordered_error_says_the_items_are_not_in_order() {
    let error = Ordered::<Vec<Item>, u32>::strict(items(&[2, 1])).unwrap_err();

    assert_eq!(error.to_string(), "the items are not in order");
}

#[test]
fn debug_shows_the_collection_alone() {
    let ordered =
        Ordered::<Vec<Item>, u32>::strict(vec![Item { key: 1, label: "a" }]).expect("in order");

    assert_eq!(
        format!("{ordered:?}"),
        r#"Ordered([Item { key: 1, label: "a" }])"#
    );
}
