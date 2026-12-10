//! Grain Ids (ADR 0008).
//!
//! A [`GrainId`] is a grain type id together with a [`GrainKey`]. Keys are canonical bytes,
//! built only through typed constructors, so that the same logical key always produces the
//! same bytes on every node.
//!
//! Key layout, after the tag byte: `u64` keys are 8 bytes big-endian, string keys their UTF-8
//! bytes, [`Uuid`] keys their 16 bytes, and compound keys each part's length as a big-endian
//! `u32` followed by the part's own canonical bytes.

use std::fmt;

pub use uuid::Uuid;

/// The explicit, stable numeric id of a grain type, `#[grain(type_id = …)]`.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct GrainTypeId(pub u32);

/// The explicit, stable numeric id of a grain interface, `#[grain(interface = …)]`.
///
/// In v1 each interface has exactly one grain type (ADR 0008).
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct InterfaceId(pub u32);

/// The explicit, stable numeric id of a method within its interface, `#[method(id = …)]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MethodId(pub u16);

/// The canonical bytes of a grain's key within its type.
///
/// The first byte tags how the key was built, so that `u64` 7 and the string `"7"` never
/// collide.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GrainKey(Box<[u8]>);

/// Tag byte of keys built by [`GrainKey::from_u64`].
const TAG_U64: u8 = 1;

/// Tag byte of keys built by [`GrainKey::from_str`].
const TAG_STR: u8 = 2;

/// Tag byte of keys built by [`GrainKey::from_uuid`].
const TAG_UUID: u8 = 3;

/// Tag byte of keys built by [`GrainKey::compound`].
const TAG_COMPOUND: u8 = 4;

impl GrainKey {
    /// A key from an integer, encoded big-endian so that byte order matches numeric order.
    #[must_use]
    pub fn from_u64(key: u64) -> Self {
        let mut bytes = Vec::with_capacity(9);
        bytes.push(TAG_U64);
        bytes.extend_from_slice(&key.to_be_bytes());

        Self(bytes.into())
    }

    /// A key from a string, encoded as its UTF-8 bytes.
    #[must_use]
    #[expect(
        clippy::should_implement_trait,
        reason = "infallible; FromStr would force an error type"
    )]
    pub fn from_str(key: &str) -> Self {
        let mut bytes = Vec::with_capacity(key.len().saturating_add(1));
        bytes.push(TAG_STR);
        bytes.extend_from_slice(key.as_bytes());

        Self(bytes.into())
    }

    /// A key from a [`Uuid`], encoded as its 16 bytes.
    #[must_use]
    pub fn from_uuid(key: Uuid) -> Self {
        let mut bytes = Vec::with_capacity(17);
        bytes.push(TAG_UUID);
        bytes.extend_from_slice(key.as_bytes());

        Self(bytes.into())
    }

    /// A key made of `parts`, in order. Each part is length-prefixed, so different part lists
    /// never produce the same bytes.
    ///
    /// # Panics
    ///
    /// Panics if a part's canonical bytes are 4 GiB or longer.
    #[must_use]
    pub fn compound(parts: &[GrainKey]) -> Self {
        let mut bytes = vec![TAG_COMPOUND];
        for part in parts {
            let len = u32::try_from(part.0.len()).expect("a key part is shorter than 4 GiB");
            bytes.extend_from_slice(&len.to_be_bytes());
            bytes.extend_from_slice(&part.0);
        }

        Self(bytes.into())
    }

    /// The key whose canonical bytes, tag byte included, are `bytes`: the inverse of
    /// [`GrainKey::as_bytes`], for keys that crossed the wire.
    ///
    /// Performs no validation: bytes that no constructor produces make a key that equals
    /// no registered grain's, and whose accessors such as [`GrainKey::as_u64`] return
    /// `None`. Pass only bytes that [`GrainKey::as_bytes`] produced.
    #[must_use]
    pub fn from_canonical(bytes: Vec<u8>) -> Self {
        Self(bytes.into_boxed_slice())
    }

    /// The canonical bytes, tag byte included.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The integer, if this key was built by [`GrainKey::from_u64`].
    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        let rest = self.body(TAG_U64)?;

        <[u8; 8]>::try_from(rest).ok().map(u64::from_be_bytes)
    }

    /// The string, if this key was built by [`GrainKey::from_str`].
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        std::str::from_utf8(self.body(TAG_STR)?).ok()
    }

    /// The [`Uuid`], if this key was built by [`GrainKey::from_uuid`].
    #[must_use]
    pub fn as_uuid(&self) -> Option<Uuid> {
        Uuid::from_slice(self.body(TAG_UUID)?).ok()
    }

    /// The parts, if this key was built by [`GrainKey::compound`].
    #[must_use]
    pub fn parts(&self) -> Option<Vec<GrainKey>> {
        let mut rest = self.body(TAG_COMPOUND)?;
        let mut parts = Vec::new();
        while let Some((len, tail)) = rest.split_first_chunk::<4>() {
            let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
            let (part, tail) = tail.split_at_checked(len)?;
            parts.push(Self(part.into()));
            rest = tail;
        }

        rest.is_empty().then_some(parts)
    }

    /// The bytes after the tag, if the tag is `tag`.
    fn body(&self, tag: u8) -> Option<&[u8]> {
        match self.0.split_first() {
            Some((&found, rest)) if found == tag => Some(rest),
            _ => None,
        }
    }
}

impl From<u64> for GrainKey {
    fn from(key: u64) -> Self {
        Self::from_u64(key)
    }
}

impl From<&str> for GrainKey {
    fn from(key: &str) -> Self {
        Self::from_str(key)
    }
}

impl From<String> for GrainKey {
    fn from(key: String) -> Self {
        Self::from_str(&key)
    }
}

impl From<Uuid> for GrainKey {
    fn from(key: Uuid) -> Self {
        Self::from_uuid(key)
    }
}

impl fmt::Debug for GrainKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for GrainKey {
    /// The logical key: `42`, `"alice"`, a hyphenated [`Uuid`], or `(part, …)` for compound
    /// keys; raw bytes for anything else.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(key) = self.as_u64() {
            return write!(f, "{key}");
        }
        if let Some((&TAG_STR, rest)) = self.0.split_first() {
            return write!(f, "{:?}", String::from_utf8_lossy(rest));
        }
        if let Some(key) = self.as_uuid() {
            return write!(f, "{key}");
        }
        if let Some(parts) = self.parts() {
            return write_parts(f, &parts);
        }

        write!(f, "{:02x?}", self.0)
    }
}

/// Write `parts` as `(a, b, …)`.
fn write_parts(f: &mut fmt::Formatter<'_>, parts: &[GrainKey]) -> fmt::Result {
    f.write_str("(")?;
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{part}")?;
    }

    f.write_str(")")
}

/// The identity of a grain: its type together with its key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GrainId {
    /// The grain's type.
    pub type_id: GrainTypeId,
    /// The grain's key within its type.
    pub key: GrainKey,
}

impl GrainId {
    /// The id of the grain of type `type_id` with key `key`.
    #[must_use]
    pub fn new(type_id: GrainTypeId, key: impl Into<GrainKey>) -> Self {
        Self {
            type_id,
            key: key.into(),
        }
    }
}

impl GrainId {
    /// The stable hash that places this grain in a shard range (ADR 0003): xxh3-64 with seed
    /// 0 over the type id (big-endian) followed by the key's canonical bytes. Identical on
    /// every node and every build; changing it remaps every grain.
    #[must_use]
    pub fn shard_hash(&self) -> u64 {
        let mut hasher = xxhash_rust::xxh3::Xxh3::with_seed(0);
        hasher.update(&self.type_id.0.to_be_bytes());
        hasher.update(self.key.as_bytes());

        hasher.digest()
    }
}

impl fmt::Display for GrainId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.type_id.0, self.key)
    }
}

#[cfg(test)]
mod tests {
    //! Key canonicality.

    use super::*;

    /// Integer and string keys with the same text are distinct.
    #[test]
    fn key_kinds_do_not_collide() {
        assert_ne!(GrainKey::from_u64(7), GrainKey::from_str("7"));
    }

    /// An owned string gives the same key as its borrowed form.
    #[test]
    fn owned_string_key_matches_str_key() {
        assert_eq!(GrainKey::from(String::from("a/b")), GrainKey::from("a/b"));
    }

    /// Integer keys sort numerically.
    #[test]
    fn integer_keys_sort_numerically() {
        assert!(GrainKey::from_u64(2) < GrainKey::from_u64(256));
    }

    /// Display shows the logical key.
    #[test]
    fn display_shows_logical_key() {
        let id = GrainId::new(GrainTypeId(3), 42);

        assert_eq!(id.to_string(), "3/42");
        assert_eq!(GrainKey::from_str("alice").to_string(), "\"alice\"");
        let compound = GrainKey::compound(&[GrainKey::from_u64(1), GrainKey::from_str("x")]);
        assert_eq!(compound.to_string(), "(1, \"x\")");
    }

    /// The shard hash is fixed: a change to it would remap every grain (ADR 0003).
    #[test]
    fn shard_hash_is_stable() {
        let hashes = [
            GrainId::new(GrainTypeId(1), 42).shard_hash(),
            GrainId::new(GrainTypeId(1), "alice").shard_hash(),
        ];

        assert_eq!(
            hashes,
            [SHARD_HASH_1_42, SHARD_HASH_1_ALICE],
            "{hashes:#018x?}"
        );
    }

    /// The shard hash of grain `1/42`, recorded when the hash was fixed and checked against
    /// the Python `xxhash` package.
    const SHARD_HASH_1_42: u64 = 0x71a7_d7ab_ec81_ba17;

    /// The shard hash of grain `1/"alice"`, recorded when the hash was fixed and checked
    /// against the Python `xxhash` package.
    const SHARD_HASH_1_ALICE: u64 = 0xa51e_1cb7_993a_3dd6;
}
