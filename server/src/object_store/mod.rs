mod admission;
mod budget;
mod config;
mod downloader;
mod stats;

#[cfg(all(test, feature = "s3"))]
mod simulation;

/// The SDK shares a retry token bucket among a process's clients with the same retry
/// partition, so test clients that share one draw down each other's retries.
#[cfg(all(test, feature = "s3"))]
pub(crate) fn isolated_retry_partition() -> aws_sdk_s3::config::retry::RetryPartition {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let partition = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    aws_sdk_s3::config::retry::RetryPartition::new(format!("cachey-test-{partition}"))
}

pub(crate) use admission::ReplicaAdmissionMetrics;
#[cfg(feature = "s3")]
pub use config::S3RequestConfig;
pub use config::{DEFAULT_REPLICA_LOCALITY_MARGIN, DownloadLimits, ReplicaLimits};
pub(crate) use config::{DownloadPolicy, DownloadPolicyOverrides};
pub use downloader::{
    Backend, DownloadError, DownloadOutput, Downloader, Hedge, HedgePhase, MapError, ObjectPiece,
    PrepareRequest, ReadRequest,
};
pub(crate) use downloader::{
    DownloadRequest, DownloadResources, DownloadScheduler, PreparedRead, ReadAttempt,
    resolve_replicas,
};
pub use stats::{
    LatencyEstimate, Predictions, QUANTILES, REPORTED_SIZES, ReplicaMetrics, SizeLatency,
};

pub use crate::types::Checksum;
