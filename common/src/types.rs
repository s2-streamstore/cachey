use std::{convert::Infallible, io::Write as _, ops::Deref};

use http::HeaderValue;
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use smallvec::{SmallVec, smallvec};
use smol_str::SmolStr;

pub type PageId = u16;

/// Request and admission priority tier shared by Cachey servers and clients.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Priority {
    #[default]
    Normal,
    High,
}

impl Priority {
    pub const COUNT: usize = 2;

    pub const ALL: [Self; Self::COUNT] = [Self::Normal, Self::High];

    #[must_use]
    pub const fn index(self) -> usize {
        match self {
            Self::Normal => 0,
            Self::High => 1,
        }
    }

    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Name of a copy within a storage backend, such as an S3 bucket.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaName(SmolStr);

impl std::fmt::Display for ReplicaName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ReplicaName {
    pub const MAX_LEN: usize = 64;

    /// Validates that `name` is non-empty, at most [`Self::MAX_LEN`] bytes, printable ASCII, and
    /// contains no semicolons.
    pub fn validate(name: &str) -> Result<(), &'static str> {
        if name.is_empty() {
            return Err("Replica name cannot be empty");
        }
        if name.len() > Self::MAX_LEN {
            return Err("Replica name too long");
        }
        if !name.bytes().all(|byte| (b' '..=b'~').contains(&byte)) {
            return Err("Replica name must contain only printable ASCII characters");
        }
        if name.contains(';') {
            return Err("Replica name cannot contain semicolons");
        }
        Ok(())
    }

    pub fn new(name: impl AsRef<str>) -> Result<Self, &'static str> {
        let name = name.as_ref();
        Self::validate(name)?;
        Ok(Self(SmolStr::new(name)))
    }
}

impl Deref for ReplicaName {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for ReplicaName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct ObjectKind(SmolStr);

impl std::fmt::Display for ObjectKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ObjectKind {
    pub const MAX_LEN: usize = ReplicaName::MAX_LEN;

    /// Validates that `kind` is non-empty, at most [`Self::MAX_LEN`] bytes, and contains no
    /// control characters.
    pub fn validate(kind: &str) -> Result<(), &'static str> {
        if kind.is_empty() {
            return Err("Object kind cannot be empty");
        }
        if kind.len() > Self::MAX_LEN {
            return Err("Object kind too long");
        }
        if kind.chars().any(char::is_control) {
            return Err("Object kind cannot contain control characters");
        }
        Ok(())
    }

    pub fn new(kind: impl AsRef<str>) -> Result<Self, &'static str> {
        let kind = kind.as_ref();
        Self::validate(kind)?;
        Ok(Self(SmolStr::new(kind)))
    }
}

impl<'de> Deserialize<'de> for ObjectKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = SmolStr::deserialize(deserializer)?;
        Self::validate(&s).map_err(D::Error::custom)?;
        Ok(Self(s))
    }
}

impl Deref for ObjectKind {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for ObjectKind {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl TryFrom<ObjectKind> for ReplicaName {
    type Error = &'static str;

    fn try_from(kind: ObjectKind) -> Result<Self, Self::Error> {
        Self::validate(&kind.0)?;
        Ok(Self(kind.0))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct ObjectKey(SmolStr);

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ObjectKey {
    pub const MAX_LEN: usize = 1024;

    /// Validates that `key` is non-empty and at most [`Self::MAX_LEN`] bytes.
    pub fn validate(key: &str) -> Result<(), &'static str> {
        if key.is_empty() {
            return Err("Object key cannot be empty");
        }
        if key.len() > Self::MAX_LEN {
            return Err("Object key too long");
        }
        Ok(())
    }

    pub fn new(key: impl AsRef<str>) -> Result<Self, &'static str> {
        let key = key.as_ref();
        Self::validate(key)?;
        Ok(Self(SmolStr::new(key)))
    }
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = SmolStr::deserialize(deserializer)?;
        Self::validate(&s).map_err(D::Error::custom)?;
        Ok(Self(s))
    }
}

impl Deref for ObjectKey {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for ObjectKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Nonempty list of replicas in client preference order. Only the first occurrence
/// of each name is retained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaList(SmallVec<[ReplicaName; 3]>);

impl ReplicaList {
    pub fn new(replicas: impl IntoIterator<Item = ReplicaName>) -> Result<Self, &'static str> {
        let Ok(list) = Self::try_from_iter(replicas.into_iter().map(Ok::<_, Infallible>));
        list.ok_or("At least one replica is required")
    }

    /// Builds a deduplicated [`ReplicaList`] from a fallible iterator, returning `Ok(None)` if the
    /// iterator is empty.
    pub fn try_from_iter<E>(
        replicas: impl IntoIterator<Item = Result<ReplicaName, E>>,
    ) -> Result<Option<Self>, E> {
        let mut unique = SmallVec::new();
        for replica in replicas {
            let replica = replica?;
            if !unique.contains(&replica) {
                unique.push(replica);
            }
        }
        Ok((!unique.is_empty()).then_some(Self(unique)))
    }
}

impl From<ReplicaName> for ReplicaList {
    fn from(replica: ReplicaName) -> Self {
        Self(smallvec![replica])
    }
}

impl Deref for ReplicaList {
    type Target = [ReplicaName];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Expected whole-object checksum verified before caching or serving a single-page read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Checksum {
    Crc64Nvme(u64),
}

impl Checksum {
    /// Formats this checksum as a `C0-Checksum` HTTP header value without an intermediate `String`
    /// allocation.
    #[must_use]
    #[expect(
        clippy::missing_panics_doc,
        reason = "ASCII hex formatting into a 26-byte buffer is infallible"
    )]
    pub fn to_header_value(self) -> HeaderValue {
        match self {
            Self::Crc64Nvme(value) => {
                // Exact length: "crc64nvme:" (10) + 16 lowercase hex digits = 26 bytes.
                let mut buf = [0u8; 26];
                let mut cursor = std::io::Cursor::new(&mut buf[..]);
                write!(cursor, "crc64nvme:{value:016x}").expect("fits in stack buffer");
                let len = cursor.position() as usize;
                HeaderValue::from_bytes(&buf[..len]).expect("valid ASCII C0-Checksum header")
            }
        }
    }
}

impl From<Checksum> for HeaderValue {
    fn from(checksum: Checksum) -> Self {
        checksum.to_header_value()
    }
}

fn parse_lowercase_hex_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.len() != 16 {
        return None;
    }
    let mut checksum = 0u64;
    for &byte in bytes {
        let nibble = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            _ => return None,
        };
        checksum = (checksum << 4) | u64::from(nibble);
    }
    Some(checksum)
}

impl std::fmt::Display for Checksum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            Self::Crc64Nvme(value) => write!(f, "crc64nvme:{value:016x}"),
        }
    }
}

impl std::str::FromStr for Checksum {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let Some((algorithm, digest)) = value.split_once(':') else {
            return Err("Invalid C0-Checksum header: expected '<algorithm>:<digest>'");
        };
        match algorithm {
            "crc64nvme" => parse_lowercase_hex_u64(digest.as_bytes())
                .map(Self::Crc64Nvme)
                .ok_or(
                    "Invalid C0-Checksum crc64nvme digest: expected 16 lowercase hex characters",
                ),
            _ => Err("Unsupported C0-Checksum algorithm"),
        }
    }
}

#[cfg(test)]
mod tests {
    use proptest::{arbitrary::any, prop_assert_eq, proptest};

    use super::{Checksum, ObjectKey, ObjectKind, ReplicaList, ReplicaName};

    proptest! {
        #[test]
        fn checksum_display_and_from_str_roundtrip(value in any::<u64>()) {
            let checksum = Checksum::Crc64Nvme(value);
            let encoded = checksum.to_string();
            prop_assert_eq!(encoded.len(), "crc64nvme:".len() + 16);
            prop_assert_eq!(encoded.parse::<Checksum>(), Ok(checksum));
            let header = checksum.to_header_value();
            prop_assert_eq!(header.to_str().unwrap(), encoded.as_str());
        }
    }

    #[test]
    fn checksum_from_str_rejects_malformed_inputs() {
        for raw in [
            "",
            "ae8b14860a799888",
            "CRC64NVME:ae8b14860a799888",
            "crc32c:01234567",
            "crc64nvme:0123456789abcde",
            "crc64nvme:0123456789abcdef0",
            "crc64nvme:0123456789ABCDEF",
            "crc64nvme:0123456789abcdeg",
            " crc64nvme:0123456789abcdef",
            "crc64nvme:0123456789abcdef:extra",
        ] {
            assert!(raw.parse::<Checksum>().is_err(), "{raw:?}");
        }
    }

    #[test]
    fn replica_names_require_printable_ascii() {
        for name in ["replica\nname", "replica\x7f", "café"] {
            assert!(ReplicaName::new(name).is_err(), "{name:?}");
        }
        let kind = ObjectKind::new("café").unwrap();
        assert!(ReplicaName::try_from(kind).is_err());
    }

    #[test]
    fn replica_list_deduplicates_preserving_order() {
        let list =
            ReplicaList::new(["b", "a", "b", "c", "a"].map(|name| ReplicaName::new(name).unwrap()))
                .unwrap();
        assert_eq!(
            list.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
            ["b", "a", "c"]
        );
        assert!(ReplicaList::new([]).is_err());
    }

    #[test]
    fn replica_list_try_from_iter_handles_empty_dedup_spill_and_errors() {
        let spilled =
            ReplicaList::try_from_iter(["r1", "r2", "r1", "r3", "r4"].map(ReplicaName::new))
                .unwrap()
                .unwrap();
        assert_eq!(
            spilled.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
            ["r1", "r2", "r3", "r4"]
        );
        assert_eq!(
            ReplicaList::try_from_iter(std::iter::empty::<Result<ReplicaName, &str>>()),
            Ok(None)
        );
        assert!(ReplicaList::try_from_iter(["ok", ""].map(ReplicaName::new)).is_err());
    }

    #[test]
    fn string_newtypes_roundtrip_across_inline_heap_boundary() {
        for len in [23, 24] {
            let value = "a".repeat(len);
            let replica = ReplicaName::new(&value).unwrap();
            assert_eq!(replica.as_ref(), value);
            assert_eq!(replica.clone(), replica);

            let kind = ObjectKind::new(&value).unwrap();
            assert_eq!(kind.as_ref(), value);
            assert_eq!(kind.clone(), kind);
            let kind_json = serde_json::to_string(&kind).unwrap();
            assert_eq!(
                serde_json::from_str::<ObjectKind>(&kind_json).unwrap(),
                kind
            );
            assert_eq!(ReplicaName::try_from(kind).unwrap(), replica);

            let key = ObjectKey::new(&value).unwrap();
            assert_eq!(key.as_ref(), value);
            assert_eq!(key.clone(), key);
            let key_json = serde_json::to_string(&key).unwrap();
            assert_eq!(serde_json::from_str::<ObjectKey>(&key_json).unwrap(), key);
        }
    }

    #[test]
    fn object_kind_deserialization_enforces_validation() {
        let kind: ObjectKind = serde_json::from_str(r#""valid-kind""#).unwrap();
        assert_eq!(&*kind, "valid-kind");
        for (value, error) in [
            (String::new(), "empty"),
            ("a".repeat(ObjectKind::MAX_LEN + 1), "too long"),
            ("kind\nname".to_owned(), "control characters"),
        ] {
            let json = serde_json::to_string(&value).unwrap();
            let rejected = serde_json::from_str::<ObjectKind>(&json).unwrap_err();
            assert!(rejected.to_string().contains(error), "{rejected}");
        }
    }

    #[test]
    fn object_key_deserialization_enforces_validation() {
        let key: ObjectKey = serde_json::from_str(r#""valid-key""#).unwrap();
        assert_eq!(&*key, "valid-key");
        for (value, error) in [
            (String::new(), "empty"),
            ("a".repeat(ObjectKey::MAX_LEN + 1), "too long"),
        ] {
            let json = serde_json::to_string(&value).unwrap();
            let rejected = serde_json::from_str::<ObjectKey>(&json).unwrap_err();
            assert!(rejected.to_string().contains(error), "{rejected}");
        }
    }
}
