//! What a subscription selects and what it keeps in order: as clients say it, as it is stored
//! ([`record::Selection`]), and as people read it.
//!
//! The stored bytes are the identity of the settings: the store compares them, and a
//! subscription's version names them. So they are made in one way only, whatever the order a
//! client gives its criteria in ([`Settings::new`]).

use lamport_eventstore::record;
use lamport_eventstore::record::selection;
use lamport_persistence::{Criterion, Tag};
use prost::Message as _;
use tonic::Status;

use crate::event::{LONGEST_KEY, check_names, criteria, shown_tag};
use crate::proto;
use crate::proto::order::By;

/// What a subscription selects and what it keeps in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settings {
    /// What the events match one of; none for every event.
    criteria: Vec<Criterion>,
    order: Order,
}

/// Which events a subscription delivers in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Order {
    /// All of them.
    Everything,
    /// Those with the same value of the tag with this key.
    Tag(Vec<u8>),
}

impl Order {
    /// Returns the order that a request asks for.
    pub(crate) fn asked(order: Option<proto::Order>) -> Result<Self, Status> {
        match order.and_then(|order| order.by) {
            Some(By::Everything(proto::Everything {})) => Ok(Self::Everything),
            Some(By::Tag(key)) if (1..=LONGEST_KEY).contains(&key.len()) => Ok(Self::Tag(key)),
            Some(By::Tag(_)) => Err(Status::invalid_argument(format!(
                "the key of the tag that keeps the order has no byte, or more than {LONGEST_KEY}"
            ))),
            None => Err(Status::invalid_argument("a subscription needs an `order`")),
        }
    }
}

impl Settings {
    /// Returns the settings with the criteria of a request, which come in any order and may
    /// repeat what they say.
    pub(crate) fn new(asked: Option<proto::Criteria>, order: Order) -> Result<Self, Status> {
        let asked = asked.unwrap_or_default().any;
        check_names(&asked)?;
        let mut criteria = criteria(asked);
        for criterion in &mut criteria {
            criterion.names.sort_unstable();
            criterion.names.dedup();
            criterion.tags.sort_unstable_by(|a, b| by_tag(a).cmp(&by_tag(b)));
            criterion.tags.dedup();
        }
        // One that asks for nothing matches every event, as none at all does.
        if criteria.iter().any(|criterion| *criterion == Criterion::default()) {
            criteria.clear();
        }
        criteria.sort_by_cached_key(|criterion| stored(criterion).encode_to_vec());
        criteria.dedup();
        Ok(Self { criteria, order })
    }

    /// Returns the settings a subscription was stored with.
    ///
    /// # Errors
    ///
    /// Fails if `stored` are none.
    pub(crate) fn stored(stored: &[u8]) -> Result<Self, Status> {
        let undecodable = |error: &dyn std::fmt::Display| {
            tracing::error!(name: "native.selection.undecodable", error = %error, "a stored selection cannot be read");
            Status::internal("the stored subscription cannot be read")
        };
        let selection = record::Selection::decode(stored).map_err(|error| undecodable(&error))?;
        let order = match selection.order {
            Some(selection::Order::Everything(record::Everything {})) => Order::Everything,
            Some(selection::Order::Tag(key)) => Order::Tag(key),
            None => return Err(undecodable(&"it has no order")),
        };
        let criteria = selection.criteria.into_iter().map(|criterion| Criterion {
            names: criterion.names,
            tags: criterion
                .tags
                .into_iter()
                .map(|record::Tag { key, value }| Tag { key, value })
                .collect(),
        });
        Ok(Self {
            criteria: criteria.collect(),
            order,
        })
    }

    /// Returns the settings as they are stored.
    pub(crate) fn encoded(&self) -> Vec<u8> {
        let order = match &self.order {
            Order::Everything => selection::Order::Everything(record::Everything {}),
            Order::Tag(key) => selection::Order::Tag(key.clone()),
        };
        record::Selection {
            criteria: self.criteria.iter().map(stored).collect(),
            order: Some(order),
        }
        .encode_to_vec()
    }

    pub(crate) fn order(&self) -> &Order {
        &self.order
    }

    /// Returns the settings as they are replied.
    pub(crate) fn shown(&self) -> (proto::Criteria, proto::Order) {
        let any = self.criteria.iter().map(|criterion| proto::Criterion {
            names: criterion.names.clone(),
            tags: criterion.tags.iter().cloned().map(shown_tag).collect(),
        });
        let by = match &self.order {
            Order::Everything => By::Everything(proto::Everything {}),
            Order::Tag(key) => By::Tag(key.clone()),
        };
        (proto::Criteria { any: any.collect() }, proto::Order { by: Some(by) })
    }

    /// Returns the name and the parameters of the order, for the listings of other frontends.
    pub(crate) fn policy(&self) -> (String, Vec<String>) {
        match &self.order {
            Order::Everything => ("lamport.everything".to_owned(), Vec::new()),
            Order::Tag(key) => ("lamport.tag".to_owned(), vec![text(key)]),
        }
    }

    /// Returns the criteria as people read them, for the listings of other frontends.
    pub(crate) fn text(&self) -> String {
        let criteria = self.criteria.iter().map(|criterion| {
            let names = criterion.names.join(" or ");
            let tags = criterion.tags.iter();
            let tags = tags.map(|tag| format!("{}={}", text(&tag.key), text(&tag.value)));
            let parts = Some(names).filter(|names| !names.is_empty()).into_iter().chain(tags);
            parts.collect::<Vec<_>>().join(" and ")
        });
        criteria.collect::<Vec<_>>().join("; ")
    }
}

/// Returns the version that names settings by their stored bytes: a hash (FNV-1a) of them.
pub(crate) fn version(stored: &[u8]) -> String {
    let hash = stored.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    format!("{hash:016x}")
}

fn by_tag(tag: &Tag) -> (&[u8], &[u8]) {
    (&tag.key, &tag.value)
}

fn stored(criterion: &Criterion) -> record::Criterion {
    let tags = criterion.tags.iter().map(|tag| record::Tag {
        key: tag.key.clone(),
        value: tag.value.clone(),
    });
    record::Criterion {
        tags: tags.collect(),
        names: criterion.names.clone(),
    }
}

/// Returns bytes as people read them. The database takes no null character in a text.
fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).replace('\0', "\u{fffd}")
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::{Order, Settings, version};
    use crate::proto::{Criteria, Criterion, Tag};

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

    fn settings(any: Vec<Criterion>) -> Settings {
        Settings::new(Some(Criteria { any }), Order::Tag(b"order".to_vec())).unwrap()
    }

    #[test]
    fn criteria_are_the_same_in_whatever_order_they_are_given() {
        let one = settings(vec![
            criterion(&["Placed", "Shipped"], &[]),
            criterion(&[], &[("customer", "7"), ("region", "eu")]),
        ]);
        let other = settings(vec![
            criterion(&[], &[("region", "eu"), ("customer", "7"), ("region", "eu")]),
            criterion(&["Shipped", "Placed", "Placed"], &[]),
            criterion(&["Shipped", "Placed"], &[]),
        ]);
        assert_eq!(one.encoded(), other.encoded());
        assert_eq!(version(&one.encoded()), version(&other.encoded()));
    }

    #[test]
    fn a_criterion_that_asks_for_nothing_is_every_event() {
        let every = Settings::new(None, Order::Everything).unwrap();
        let asked = vec![criterion(&["Placed"], &[]), criterion(&[], &[])];
        let asked = Settings::new(Some(Criteria { any: asked }), Order::Everything).unwrap();
        assert_eq!(every, asked);
    }

    #[test]
    fn what_differs_has_another_version() {
        let stored = [
            settings(Vec::new()),
            settings(vec![criterion(&["Placed"], &[])]),
            settings(vec![criterion(&["Placed", "Shipped"], &[])]),
            settings(vec![
                criterion(&["Placed"], &[]),
                criterion(&["Shipped"], &[("a", "b")]),
            ]),
            settings(vec![
                criterion(&["Placed"], &[("a", "b")]),
                criterion(&["Shipped"], &[]),
            ]),
            Settings::new(None, Order::Everything).unwrap(),
            Settings::new(None, Order::Tag(b"customer".to_vec())).unwrap(),
        ];
        let mut versions: Vec<_> = stored.iter().map(|settings| version(&settings.encoded())).collect();
        versions.sort_unstable();
        versions.dedup();
        assert_eq!(versions.len(), stored.len());
    }

    #[test]
    fn what_is_stored_comes_back() {
        for order in [Order::Everything, Order::Tag(vec![0, 255])] {
            let any = vec![criterion(&["Placed"], &[("a", "b")]), criterion(&[], &[("c", "")])];
            let settings = Settings::new(Some(Criteria { any }), order).unwrap();
            assert_eq!(Settings::stored(&settings.encoded()).unwrap(), settings);
        }
        // Without an order, and no message at all.
        for stored in [&[][..], &[0xff]] {
            assert_eq!(Settings::stored(stored).unwrap_err().code(), Code::Internal);
        }
    }

    #[test]
    fn people_read_what_a_subscription_selects() {
        let settings = settings(vec![
            criterion(&["Placed", "Shipped"], &[("customer", "7")]),
            criterion(&[], &[("nul", "\0")]),
        ]);
        assert_eq!(settings.text(), "Placed or Shipped and customer=7; nul=\u{fffd}");
        assert_eq!(settings.policy(), ("lamport.tag".to_owned(), vec!["order".to_owned()]));
    }
}
