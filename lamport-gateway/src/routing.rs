//! Which handler receives the commands of a routing key.
//!
//! This is weighted rendezvous hashing: each handler scores the key, and the highest score wins. A
//! handler receives a share of the keys in proportion to its load factor, and a handler that comes or
//! goes moves only the keys that it gains or had.

/// Returns the handler of `key` among `handlers`, each with the [`hash`] of its name and its load factor.
///
/// Of handlers with the same score, the last one is returned.
pub(crate) fn pick<T>(key: &str, handlers: impl Iterator<Item = (u64, u32, T)>) -> Option<T> {
    // Mixed on its own, so that a key equal to the name of a handler is a key like any other.
    let key = mixed(hash(key));
    handlers
        .map(|(name, load, handler)| (score(mixed(key ^ name), load), handler))
        .max_by(|(left, _), (right, _)| left.total_cmp(right))
        .map(|(_, handler)| handler)
}

/// The score of a handler with the load factor `load`, where `hash` stands for the key and the handler.
fn score(hash: u64, load: u32) -> f64 {
    // The upper half of the hash as a number in (0, 1]. 32 bits fit into a float exactly.
    let draw = u32::try_from(hash >> 32).unwrap_or(u32::MAX);
    let unit = (f64::from(draw) + 1.0) / 4_294_967_296.0;
    unit.ln() / f64::from(load.max(1))
}

/// Hashes `text` with FNV-1a.
///
/// The hashers of the standard library can change between releases, and nodes of different versions
/// must pick the same handler.
pub(crate) fn hash(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Mixes `value` so that every bit of the result depends on every bit of it.
///
/// This is the finalizer of `MurmurHash3`, with its two multipliers. FNV-1a alone leaves the upper bits
/// of similar names alike.
const fn mixed(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ (value >> 33)
}

#[cfg(test)]
mod tests {
    use super::{hash, pick};

    /// How many of 10,000 keys each of `handlers` receives.
    fn shares<const N: usize>(handlers: [(&str, u32); N]) -> [u32; N] {
        let mut shares = [0; N];
        for key in 0..10_000 {
            let handlers = handlers
                .iter()
                .enumerate()
                .map(|(at, (name, load))| (hash(name), *load, at));
            shares[pick(&format!("key-{key}"), handlers).unwrap()] += 1;
        }
        shares
    }

    #[test]
    fn hashes_like_the_published_test_vectors_of_fnv_1a() {
        assert_eq!(hash("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(hash("foobar"), 0x8594_4171_f739_67e8);
    }

    /// Nodes of different versions must pick the same handler, so these results can't change.
    #[test]
    fn a_key_has_the_same_handler_in_every_version() {
        let handlers = [("one", 100), ("two", 200), ("three", 50)];
        let picked = [
            "", "a", "b", "c", "order-1", "order-2", "order-3", "one", "two", "three", "ключ",
        ]
        .map(|key| pick(key, handlers.into_iter().map(|(name, load)| (hash(name), load, name))).unwrap());
        assert_eq!(
            picked,
            [
                "two", "three", "three", "two", "two", "one", "two", "two", "two", "three", "two"
            ]
        );
    }

    /// A handler named like a key has no advantage and no disadvantage for it.
    #[test]
    fn a_key_can_be_the_name_of_a_handler() {
        let own = (0..1_000).filter(|number| {
            let own = format!("handler-{number}");
            pick(
                &own,
                [(hash(&own), 100, true), (hash("another"), 100, false)].into_iter(),
            )
            .unwrap()
        });
        assert!((400..600).contains(&own.count()));
    }

    #[test]
    fn picks_nobody_without_handlers() {
        assert_eq!(pick::<()>("key", std::iter::empty()), None);
    }

    #[test]
    fn a_handler_with_twice_the_load_factor_receives_twice_the_keys() {
        let [one, two] = shares([("one", 100), ("two", 200)]);
        assert!((3_100..3_600).contains(&one), "{one} and {two}");
        // Factors are relative to each other: these are the same shares.
        assert_eq!(shares([("one", 1), ("two", 2)]), [one, two]);
    }

    #[test]
    fn a_handler_that_goes_moves_only_its_own_keys() {
        let all = [(hash("one"), 100, 1), (hash("two"), 100, 2), (hash("three"), 100, 3)];
        for key in 0..1_000 {
            let key = format!("key-{key}");
            let before = pick(&key, all.into_iter()).unwrap();
            let after = pick(&key, all.into_iter().filter(|(_, _, handler)| *handler != 3)).unwrap();
            assert!(after == before || before == 3, "{key} moved from {before} to {after}");
        }
    }

    #[test]
    fn the_order_of_the_handlers_does_not_matter() {
        let all = [(hash("one"), 100, 1), (hash("two"), 300, 2), (hash("three"), 50, 3)];
        for key in 0..1_000 {
            let key = format!("key-{key}");
            assert_eq!(pick(&key, all.into_iter()), pick(&key, all.into_iter().rev()));
        }
    }
}
