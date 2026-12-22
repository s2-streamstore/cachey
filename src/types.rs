pub use cachey_proto::{Checksum, ObjectKey, ObjectKind, PageId, ReplicaList, ReplicaName};

/// Default percentage of download and response admission capacity reserved for [`Priority::High`].
pub const DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT: u8 = 25;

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

pub(crate) fn normal_priority_cap(max: u64, reserve_percent: u8) -> u64 {
    ((u128::from(max) * u128::from(100u8.saturating_sub(reserve_percent))) / 100) as u64
}

pub(crate) fn crc64nvme(data: &[u8]) -> Checksum {
    Checksum::Crc64Nvme(crc_turbo::checksum(
        crc_turbo::CrcAlgorithm::Crc64Nvme,
        data,
    ))
}

pub(crate) fn compute_matching_checksum(expected: Checksum, data: &[u8]) -> Checksum {
    match expected {
        Checksum::Crc64Nvme(_) => crc64nvme(data),
    }
}
