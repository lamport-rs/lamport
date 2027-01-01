//! What a subscription selects and delivers in sequence, between the protocol and the store.
//!
//! The store compares the stored bytes, and the version of a subscription is a hash of them. So the same criteria have
//! to be encoded in the same way, in whatever sequence and however often a client lists them.

use lamport_eventstore::delivery::stable_hash;
use lamport_eventstore::record::{self, Selection, selection};
use lamport_persistence::{Criterion, Tag};
use prost::Message as _;
use tonic::Status;

use crate::event::{self, MAX_KEY_BYTES};
use crate::failure::{failed, invalid, too_large};
use crate::proto::common::ErrorReason;
use crate::proto::events;
use crate::proto::subscriptions::order::By;
use crate::proto::subscriptions::{Criteria, Everything, Order};

/// Size of the criteria of a subscription, encoded. With the most segments and failures, a subscription stays below the
/// 4 MiB that client libraries accept by default.
const MAX_CRITERIA_BYTES: usize = 5 * 512 * 1024;

/// Returns the order of a request in its stored form.
pub(crate) fn order(order: Option<Order>) -> Result<selection::Order, Status> {
    match order.and_then(|order| order.by) {
        Some(By::Everything(Everything {})) => Ok(selection::Order::Everything(record::Everything {})),
        Some(By::Tag(key)) if (1..=MAX_KEY_BYTES).contains(&key.len()) => Ok(selection::Order::Tag(key)),
        Some(By::Tag(_)) => Err(invalid(format!(
            "the key of the tag in `order` has 1 to {MAX_KEY_BYTES} bytes"
        ))),
        None => Err(invalid("`order` is missing")),
    }
}

/// Returns the criteria of a request in their stored form, sorted and without repetitions.
pub(crate) fn criteria(criteria: Criteria) -> Result<Vec<record::Criterion>, Status> {
    if criteria.encoded_len() > MAX_CRITERIA_BYTES {
        return Err(too_large(format!(
            "the criteria of a subscription have at most {MAX_CRITERIA_BYTES} bytes"
        )));
    }
    let checked = event::criteria(criteria.any)?.into_iter();
    let mut criteria: Vec<_> = checked
        .map(|mut criterion| {
            criterion.names.sort_unstable();
            criterion.names.dedup();
            let tags = criterion.tags.into_iter();
            let mut tags: Vec<_> = tags.map(|tag| (tag.key, tag.value)).collect();
            tags.sort_unstable();
            tags.dedup();
            record::Criterion {
                tags: tags
                    .into_iter()
                    .map(|(key, value)| record::Tag { key, value })
                    .collect(),
                names: criterion.names,
            }
        })
        .collect();
    // A criterion without tags and names matches every event, as no criteria do.
    if criteria.contains(&record::Criterion::default()) {
        criteria.clear();
    }
    criteria.sort_by_cached_key(record::Criterion::encode_to_vec);
    criteria.dedup();
    Ok(criteria)
}

/// Returns the version of a subscription with the selection `stored`.
pub(crate) fn version(stored: &[u8]) -> String {
    format!("{:016x}", stable_hash(stored))
}

pub(crate) fn decode(stored: &[u8]) -> Result<Selection, Status> {
    Selection::decode(stored).map_err(|error| {
        tracing::error!(
            name: "subscription.undecodable",
            error = %error,
            "a stored subscription can't be decoded",
        );
        failed(ErrorReason::Internal, "a stored subscription can't be decoded")
    })
}

/// Returns stored criteria for a read.
pub(crate) fn selected(criteria: Vec<record::Criterion>) -> Vec<Criterion> {
    let tag = |record::Tag { key, value }| Tag { key, value };
    let criteria = criteria.into_iter().map(|criterion| Criterion {
        names: criterion.names,
        tags: criterion.tags.into_iter().map(tag).collect(),
    });
    criteria.collect()
}

/// Returns a stored selection as a client receives it.
pub(crate) fn shown(Selection { criteria, order }: Selection) -> (Criteria, Order) {
    let tag = |record::Tag { key, value }| events::Tag { key, value };
    let any = criteria.into_iter().map(|criterion| events::Criterion {
        tags: criterion.tags.into_iter().map(tag).collect(),
        names: criterion.names,
    });
    let by = order.map(|order| match order {
        selection::Order::Everything(record::Everything {}) => By::Everything(Everything {}),
        selection::Order::Tag(key) => By::Tag(key),
    });
    (Criteria { any: any.collect() }, Order { by })
}

#[cfg(test)]
mod tests {
    use lamport_eventstore::record::{self, Selection, selection};
    use prost::Message as _;
    use tonic::Code;

    use super::{criteria, decode, shown, stable_hash, version};
    use crate::proto::events::{Criterion, Tag};
    use crate::proto::subscriptions::Criteria;

    fn criterion(names: &[&str], tags: &[(&str, &str)]) -> Criterion {
        let tags = tags.iter().map(|(key, value)| Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        });
        Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags: tags.collect(),
        }
    }

    fn by_tag(key: &[u8]) -> selection::Order {
        selection::Order::Tag(key.to_vec())
    }

    fn stored(any: Vec<Criterion>, order: selection::Order) -> Vec<u8> {
        let selection = Selection {
            criteria: criteria(Criteria { any }).unwrap(),
            order: Some(order),
        };
        selection.encode_to_vec()
    }

    #[test]
    fn the_same_criteria_are_stored_in_one_way() {
        let one = vec![
            criterion(&["Placed", "Shipped"], &[]),
            criterion(&[], &[("customer", "7"), ("region", "eu")]),
        ];
        let other = vec![
            criterion(&[], &[("region", "eu"), ("customer", "7"), ("region", "eu")]),
            criterion(&["Shipped", "Placed", "Placed"], &[]),
            criterion(&["Shipped", "Placed"], &[]),
        ];
        assert_eq!(stored(one, by_tag(b"order")), stored(other, by_tag(b"order")));
    }

    #[test]
    fn an_empty_criterion_is_stored_as_no_criteria() {
        let any = vec![criterion(&["Placed"], &[]), criterion(&[], &[])];
        assert_eq!(criteria(Criteria { any }).unwrap(), []);
    }

    #[test]
    fn a_difference_gives_another_version() {
        let everything = || selection::Order::Everything(record::Everything {});
        let order = || by_tag(b"order");
        let mut versions = [
            stored(Vec::new(), order()),
            stored(vec![criterion(&["Placed"], &[])], order()),
            stored(vec![criterion(&["Placed", "Shipped"], &[])], order()),
            stored(
                vec![criterion(&["Placed"], &[]), criterion(&["Shipped"], &[("a", "b")])],
                order(),
            ),
            stored(
                vec![criterion(&["Placed"], &[("a", "b")]), criterion(&["Shipped"], &[])],
                order(),
            ),
            stored(Vec::new(), everything()),
            stored(Vec::new(), by_tag(b"customer")),
        ]
        .map(|stored| version(&stored));
        versions.sort_unstable();
        assert!(versions.windows(2).all(|pair| pair[0] != pair[1]), "{versions:?}");
    }

    /// The vectors of the specification. Another hash would change the version of every stored subscription.
    #[test]
    fn the_hash_stays_the_same() {
        assert_eq!(stable_hash(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(stable_hash(b"foobar"), 0x8594_4171_f739_67e8);
        assert_eq!(version(b"foobar"), "85944171f73967e8");
    }

    #[test]
    fn a_selection_is_shown_as_it_was_given() {
        let any = vec![criterion(&[], &[("c", "")]), criterion(&["Placed"], &[("a", "b")])];
        let stored = stored(any.clone(), by_tag(&[0, 255]));
        let (criteria, order) = shown(decode(&stored).unwrap());
        assert_eq!(criteria.any.len(), 2);
        assert!(any.iter().all(|criterion| criteria.any.contains(criterion)));
        assert_eq!(super::order(Some(order)).unwrap(), by_tag(&[0, 255]));
        assert_eq!(decode(&[0xff]).unwrap_err().code(), Code::Internal);
    }
}
