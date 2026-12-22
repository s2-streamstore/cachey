pub use cachey_common::{
    Checksum, ObjectKey, ObjectKind, PageId, Priority, ReplicaList, ReplicaName,
};

/// Default percentage of download and response admission capacity reserved for [`Priority::High`].
pub const DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT: u8 = 25;

pub(crate) fn normal_priority_cap(max: u64, reserve_percent: u8) -> u64 {
    ((u128::from(max) * u128::from(100u8.saturating_sub(reserve_percent))) / 100) as u64
}

pub(crate) fn crc64nvme(data: &[u8]) -> Checksum {
    Checksum::Crc64Nvme(crc_turbo::checksum(
        crc_turbo::CrcAlgorithm::Crc64Nvme,
        data,
    ))
}

pub(crate) fn ensure_supported_checksum(checksum: Checksum) -> Result<(), &'static str> {
    match checksum {
        Checksum::Crc64Nvme(_) => Ok(()),
        _ => Err("Unsupported C0-Checksum algorithm"),
    }
}

pub(crate) fn compute_matching_checksum(
    expected: Checksum,
    data: &[u8],
) -> Result<Checksum, &'static str> {
    match expected {
        Checksum::Crc64Nvme(_) => Ok(crc64nvme(data)),
        _ => Err("Unsupported C0-Checksum algorithm"),
    }
}
