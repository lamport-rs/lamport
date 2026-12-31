//! Which handler receives the commands of a routing key.
//!
//! This is weighted rendezvous hashing: each handler scores the key, and the highest score wins. A
//! handler receives a share of the keys in proportion to its load factor, and a handler that comes or
//! goes moves only the keys that it gains or had.

/// Returns the handler of `key` among `handlers`, each with its name and its load factor.
///
/// Of handlers with the same score, the last one is returned.
pub(crate) fn pick<'a, T>(key: &str, handlers: impl Iterator<Item = (&'a str, u32, T)>) -> Option<T> {
    // 0xff is no byte of UTF-8, so it separates the key from the name.
    let key = fnv1a(fnv1a(FNV_OFFSET, key.as_bytes()), &[0xff]);
    handlers
        .map(|(name, load, handler)| (score(fnv1a(key, name.as_bytes()), load), handler))
        .max_by(|(left, _), (right, _)| left.total_cmp(right))
        .map(|(_, handler)| handler)
}

/// The score of a handler with the load factor `load`, for the hash of a key and its name.
fn score(hash: u64, load: u32) -> f64 {
    // The upper half of the hash as a number in (0, 1]. 32 bits fit into a float exactly.
    let draw = u32::try_from(mixed(hash) >> 32).unwrap_or(u32::MAX);
    let unit = (f64::from(draw) + 1.0) / 4_294_967_296.0;
    unit.ln() / f64::from(load.max(1))
}

/// The hash of no bytes in FNV-1a.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// Continues the FNV-1a hash `hash` with `bytes`.
///
/// The hashers of the standard library can change between releases, and nodes of different versions
/// must pick the same handler.
fn fnv1a(hash: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(hash, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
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
    use super::{FNV_OFFSET, fnv1a, pick};

    /// How many of 10,000 keys each of `handlers` receives.
    fn shares<const N: usize>(handlers: [(&str, u32); N]) -> [u32; N] {
        let mut shares = [0; N];
        for key in 0..10_000 {
            let handlers = handlers.iter().enumerate().map(|(at, (name, load))| (*name, *load, at));
            shares[pick(&format!("key-{key}"), handlers).unwrap()] += 1;
        }
        shares
    }

    /// Nodes of different versions must pick the same handler, so the hash can't change.
    #[test]
    fn hashes_like_the_published_test_vectors_of_fnv_1a() {
        assert_eq!(fnv1a(FNV_OFFSET, b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a(FNV_OFFSET, b"foobar"), 0x8594_4171_f739_67e8);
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
        let all = [("one", 100, 1), ("two", 100, 2), ("three", 100, 3)];
        for key in 0..1_000 {
            let key = format!("key-{key}");
            let before = pick(&key, all.into_iter()).unwrap();
            let after = pick(&key, all.into_iter().filter(|(_, _, handler)| *handler != 3)).unwrap();
            assert!(after == before || before == 3, "{key} moved from {before} to {after}");
        }
    }

    #[test]
    fn the_order_of_the_handlers_does_not_matter() {
        let all = [("one", 100, 1), ("two", 300, 2), ("three", 50, 3)];
        for key in 0..1_000 {
            let key = format!("key-{key}");
            assert_eq!(pick(&key, all.into_iter()), pick(&key, all.into_iter().rev()));
        }
    }
}
