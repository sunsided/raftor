//! Grain Ids (ADR 0008).
//!
//! A [`GrainId`] is a grain type id together with a [`GrainKey`]. Keys are canonical bytes,
//! built only through typed constructors, so that the same logical key always produces the
//! same bytes on every node.

use std::fmt;

/// The explicit, stable numeric id of a grain type, `#[grain(type_id = …)]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GrainTypeId(pub u32);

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

    /// The canonical bytes, tag byte included.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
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

impl fmt::Debug for GrainKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for GrainKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0.split_first() {
            Some((&TAG_U64, rest)) => match <[u8; 8]>::try_from(rest) {
                Ok(bytes) => write!(f, "{}", u64::from_be_bytes(bytes)),
                Err(_) => write!(f, "{:02x?}", self.0),
            },
            Some((&TAG_STR, rest)) => write!(f, "{:?}", String::from_utf8_lossy(rest)),
            _ => write!(f, "{:02x?}", self.0),
        }
    }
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
    }
}
