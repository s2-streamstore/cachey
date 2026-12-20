use std::ops::Deref;

use compact_str::CompactString;
use itertools::Itertools;
use serde::{Deserialize, Deserializer, Serialize, de::Error};

pub type PageId = u16;

pub const DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT: u8 = 25;

pub(crate) fn normal_priority_cap(max: u64, reserve_percent: u8) -> u64 {
    ((u128::from(max) * u128::from(100u8.saturating_sub(reserve_percent))) / 100) as u64
}

/// Admission priority for a registered backend's downloads and HTTP responses.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Priority {
    #[default]
    Normal,
    High,
}

impl Priority {
    pub(crate) const COUNT: usize = 2;

    pub(crate) const ALL: [Self; Self::COUNT] = [Self::Normal, Self::High];

    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Normal => 0,
            Self::High => 1,
        }
    }

    pub(crate) const fn as_label(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Name of a copy within a storage backend, such as an S3 bucket.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaName(CompactString);

impl std::fmt::Display for ReplicaName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ReplicaName {
    pub const MAX_LEN: usize = 64;

    pub fn new(name: impl Into<CompactString>) -> Result<Self, &'static str> {
        let name = name.into();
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
        Ok(Self(name))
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
pub struct ObjectKind(CompactString);

impl std::fmt::Display for ObjectKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ObjectKind {
    pub const MAX_LEN: usize = ReplicaName::MAX_LEN;

    pub fn new(key: impl Into<CompactString>) -> Result<Self, &'static str> {
        let key = key.into();
        if key.is_empty() {
            return Err("Object kind cannot be empty");
        }
        if key.len() > Self::MAX_LEN {
            return Err("Object kind too long");
        }
        if key.chars().any(char::is_control) {
            return Err("Object kind cannot contain control characters");
        }
        Ok(Self(key))
    }
}

impl<'de> Deserialize<'de> for ObjectKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = CompactString::deserialize(deserializer)?;
        Self::new(s).map_err(D::Error::custom)
    }
}

impl Deref for ObjectKind {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl TryFrom<ObjectKind> for ReplicaName {
    type Error = &'static str;

    fn try_from(kind: ObjectKind) -> Result<Self, Self::Error> {
        Self::new(kind.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct ObjectKey(CompactString);

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl ObjectKey {
    pub const MAX_LEN: usize = 1024;

    pub fn new(key: impl Into<CompactString>) -> Result<Self, &'static str> {
        let key = key.into();
        if key.is_empty() {
            return Err("Object key cannot be empty");
        }
        if key.len() > Self::MAX_LEN {
            return Err("Object key too long");
        }
        Ok(Self(key))
    }
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = CompactString::deserialize(deserializer)?;
        Self::new(s).map_err(D::Error::custom)
    }
}

impl Deref for ObjectKey {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// Nonempty list of replicas in client preference order. Only the first occurrence
/// of each name is retained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaList(Vec<ReplicaName>);

impl ReplicaList {
    pub fn new(replicas: impl IntoIterator<Item = ReplicaName>) -> Result<Self, &'static str> {
        let replicas: Vec<_> = replicas.into_iter().collect();
        match replicas.len() {
            0 => Err("At least one replica is required"),
            1 => Ok(Self(replicas)),
            _ => Ok(Self(replicas.into_iter().unique().collect())),
        }
    }
}

impl From<ReplicaName> for ReplicaList {
    fn from(replica: ReplicaName) -> Self {
        Self(vec![replica])
    }
}

impl std::ops::Deref for ReplicaList {
    type Target = [ReplicaName];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::{ObjectKey, ObjectKind, ReplicaName};

    #[test]
    fn replica_names_require_printable_ascii() {
        for name in ["replica\nname", "replica\x7f", "café"] {
            assert!(ReplicaName::new(name).is_err(), "{name:?}");
        }
        let kind = ObjectKind::new("café").unwrap();
        assert!(ReplicaName::try_from(kind).is_err());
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
