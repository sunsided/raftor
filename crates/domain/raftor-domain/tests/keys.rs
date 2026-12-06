//! Property tests for Grain Keys (ADR 0008): every key kind round-trips through its canonical
//! bytes, and equal values give equal bytes while different values never collide.

#[cfg(test)]
mod keys {
    //! The strategies and properties. A `cfg(test)` module, so the helpers may unwrap.

    use proptest::prelude::*;
    use raftor_domain::GrainKey;
    use raftor_domain::Uuid;

    /// A simple key of any kind except compound.
    fn leaf() -> impl Strategy<Value = GrainKey> {
        prop_oneof![
            any::<u64>().prop_map(GrainKey::from_u64),
            ".*".prop_map(|s: String| GrainKey::from_str(&s)),
            any::<u128>().prop_map(|n| GrainKey::from_uuid(Uuid::from_u128(n))),
        ]
    }

    /// Any key, compound keys nested up to two levels deep.
    fn key() -> impl Strategy<Value = GrainKey> {
        leaf().prop_recursive(2, 16, 4, |inner| {
            proptest::collection::vec(inner, 0..4).prop_map(|parts| GrainKey::compound(&parts))
        })
    }

    proptest! {
        /// A `u64` key gives the same bytes every time and reads back as its value.
        #[test]
        fn u64_keys_round_trip(n in any::<u64>()) {
            let key = GrainKey::from_u64(n);
            prop_assert_eq!(&key, &GrainKey::from_u64(n));
            prop_assert_eq!(key.as_u64(), Some(n));
        }

        /// A string key gives the same bytes every time and reads back as its value.
        #[test]
        fn string_keys_round_trip(s in ".*") {
            let key = GrainKey::from_str(&s);
            prop_assert_eq!(&key, &GrainKey::from_str(&s));
            prop_assert_eq!(key.as_str(), Some(s.as_str()));
        }

        /// A `Uuid` key gives the same bytes every time and reads back as its value.
        #[test]
        fn uuid_keys_round_trip(n in any::<u128>()) {
            let uuid = Uuid::from_u128(n);
            let key = GrainKey::from_uuid(uuid);
            prop_assert_eq!(&key, &GrainKey::from_uuid(uuid));
            prop_assert_eq!(key.as_uuid(), Some(uuid));
        }

        /// A compound key gives the same bytes every time and reads back as its parts.
        #[test]
        fn compound_keys_round_trip(parts in proptest::collection::vec(key(), 0..5)) {
            let key = GrainKey::compound(&parts);
            prop_assert_eq!(&key, &GrainKey::compound(&parts));
            prop_assert_eq!(key.parts(), Some(parts));
        }

        /// Two keys have equal bytes exactly when they were built from the same kind and
        /// value, including the parts of compound keys.
        #[test]
        fn different_keys_never_collide(a in key(), b in key()) {
            let same_value = a.as_u64().is_some() && a.as_u64() == b.as_u64()
                || a.as_str().is_some() && a.as_str() == b.as_str()
                || a.as_uuid().is_some() && a.as_uuid() == b.as_uuid()
                || a.parts().is_some() && a.parts() == b.parts();
            prop_assert_eq!(a.as_bytes() == b.as_bytes(), same_value);
        }

        /// A key reads back only as the kind it was built as.
        #[test]
        fn keys_read_back_as_one_kind(key in key()) {
            let kinds = [
                key.as_u64().is_some(),
                key.as_str().is_some(),
                key.as_uuid().is_some(),
                key.parts().is_some(),
            ];
            prop_assert_eq!(kinds.iter().filter(|&&kind| kind).count(), 1);
        }
    }
}
