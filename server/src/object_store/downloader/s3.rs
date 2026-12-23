use std::{ops::Range, sync::Arc, time::Duration};

use aws_sdk_s3::{
    config::{ConfigBag, Intercept, interceptors::BeforeSerializationInterceptorContextRef},
    error::{BoxError, ProvideErrorMetadata, SdkError},
    operation::get_object::{GetObjectError, GetObjectOutput},
};
use aws_smithy_runtime_api::client::unit_of_work::checksums::{
    ChecksumEvent, ChecksumEventKind, ObserveResponseChecksum, SharedResponseChecksumObserver,
};
use base64ct::{Base64, Encoding};
use bytes::BytesMut;
use http_content_range::ContentRange;
use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::warn;

use super::{
    Backend, DownloadError, ObjectPiece, PrepareRequest, ReadRequest, validate_checksum_metadata,
};
use crate::{
    object_store::S3RequestConfig,
    service::MAX_OBJECT_SIZE,
    types::{Checksum, ObjectKey, ReplicaName},
};

#[derive(Debug, Default)]
struct Crc64NvmeObserverState {
    validating_attempt: Option<u32>,
    matched: Option<Checksum>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Crc64NvmeObserver(Arc<Mutex<Crc64NvmeObserverState>>);

impl Crc64NvmeObserver {
    fn is_validating(&self) -> bool {
        self.0.lock().validating_attempt.is_some()
    }

    fn matched(&self) -> Option<Checksum> {
        self.0.lock().matched
    }
}

impl ObserveResponseChecksum for Crc64NvmeObserver {
    fn on_event(&self, event: &ChecksumEvent<'_>) {
        let mut state = self.0.lock();
        match event.kind() {
            ChecksumEventKind::Validating(validating) => {
                state.validating_attempt =
                    (validating.algorithm() == "crc64nvme").then_some(event.attempt());
                state.matched = None;
            }
            ChecksumEventKind::NotValidated(_) => {
                state.validating_attempt = None;
                state.matched = None;
            }
            ChecksumEventKind::Matched(matched) => {
                if state.validating_attempt == Some(event.attempt()) {
                    state.matched =
                        decode_crc64nvme_base64(matched.computed()).map(Checksum::Crc64Nvme);
                }
            }
            ChecksumEventKind::Mismatched(_)
            | ChecksumEventKind::Errored
            | ChecksumEventKind::Dropped
            | _ => {
                if state.validating_attempt == Some(event.attempt()) {
                    state.validating_attempt = None;
                    state.matched = None;
                }
            }
        }
    }
}

#[derive(Debug)]
struct ChecksumObserverInterceptor(Crc64NvmeObserver);

impl Intercept for ChecksumObserverInterceptor {
    fn name(&self) -> &'static str {
        "CacheyResponseChecksumObserver"
    }

    fn read_before_execution(
        &self,
        _context: &BeforeSerializationInterceptorContextRef<'_>,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        cfg.interceptor_state()
            .store_append(SharedResponseChecksumObserver::new(self.0.clone()));
        Ok(())
    }
}

impl Backend for aws_sdk_s3::Client {
    type Config = S3RequestConfig;
    type Replica = ();
    type Request = ();

    fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
        Some(())
    }

    fn parse_config(&self, value: &str) -> Result<Self::Config, &'static str> {
        value.parse()
    }

    fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
        Ok(())
    }

    async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
        let ReadRequest {
            replica_name: bucket,
            object,
            range,
            object_size,
            checksum,
            config,
            ..
        } = request;
        let hedge_config = request.is_hedge.then(|| config.single_attempt());
        let config = hedge_config.as_ref().unwrap_or(config);
        let get_object = self
            .get_object()
            .bucket(&**bucket)
            .key(&**object)
            .range(format!("bytes={}-{}", range.start, range.end - 1))
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled);

        let checksum_observer = checksum.is_some().then(Crc64NvmeObserver::default);
        let started = Instant::now();
        let output = if config.is_noop() && checksum_observer.is_none() {
            get_object.send().await
        } else {
            let mut customizable = get_object.customize();
            if let Some(observer) = checksum_observer.clone() {
                customizable = customizable.interceptor(ChecksumObserverInterceptor(observer));
            }
            if !config.is_noop() {
                let client_config = self.config();
                let mut config_override = client_config.to_builder();
                if let Some(timeout_config) =
                    config.merged_timeout_config(client_config.timeout_config())
                {
                    config_override = config_override.timeout_config(timeout_config);
                }
                if let Some(retry_config) = config.merged_retry_config(client_config.retry_config())
                {
                    config_override = config_override.retry_config(retry_config);
                }
                if let Some(force_path_style) = config.force_path_style {
                    config_override = config_override.force_path_style(force_path_style);
                }
                customizable = customizable.config_override(config_override);
            }

            customizable.send().await
        }
        .map_err(|error| map_get_object_error(bucket, range, started.elapsed(), error))?;
        read_response(
            ResponseTarget {
                bucket,
                object,
                range,
                object_size,
                checksum,
            },
            output,
            checksum_observer.as_ref(),
            |len| {
                request.received_headers(len);
            },
        )
        .await
    }
}

#[derive(Clone, Copy)]
pub(super) struct ResponseTarget<'a> {
    pub(super) bucket: &'a ReplicaName,
    pub(super) object: &'a ObjectKey,
    pub(super) range: &'a Range<u64>,
    pub(super) object_size: Option<u64>,
    pub(super) checksum: Option<Checksum>,
}

fn decode_crc64nvme_base64(value: &str) -> Option<u64> {
    let mut bytes = [0u8; 8];
    let decoded = Base64::decode(value, &mut bytes).ok()?;
    (decoded.len() == bytes.len()).then(|| u64::from_be_bytes(bytes))
}

fn validate_checksum_headers(
    target: ResponseTarget<'_>,
    object_size: u64,
    checksum: Checksum,
    output: &GetObjectOutput,
) -> Result<(), DownloadError> {
    validate_checksum_metadata(
        target.bucket,
        target.object,
        target.range,
        target.object_size,
        object_size,
    )?;
    let Checksum::Crc64Nvme(expected_crc) = checksum else {
        return Err(DownloadError::InvalidObjectState(
            "Unsupported C0-Checksum algorithm".to_owned(),
        ));
    };
    if let Some(header_crc) = output.checksum_crc64_nvme() {
        let Some(actual_crc) = decode_crc64nvme_base64(header_crc) else {
            warn!(
                bucket = %target.bucket,
                object = ?target.object,
                header = header_crc,
                "ignoring undecodable x-amz-checksum-crc64nvme header"
            );
            return Ok(());
        };
        if actual_crc != expected_crc {
            warn!(
                bucket = %target.bucket,
                object = ?target.object,
                expected = %checksum,
                actual = %Checksum::Crc64Nvme(actual_crc),
                "S3 checksum header mismatch"
            );
            return Err(DownloadError::Conflict);
        }
    }
    Ok(())
}

pub(super) async fn read_response(
    target: ResponseTarget<'_>,
    output: GetObjectOutput,
    checksum_observer: Option<&Crc64NvmeObserver>,
    received_headers: impl FnOnce(u64),
) -> Result<ObjectPiece, DownloadError> {
    let req_range = target.range;
    let invalid_range = || {
        DownloadError::InvalidResponse(format!(
            "Expected range {req_range:?}, received Content-Range {:?}",
            output.content_range()
        ))
    };
    let Some(ContentRange::Bytes(content_range)) =
        output.content_range().and_then(ContentRange::parse)
    else {
        return Err(invalid_range());
    };
    let expected_end = req_range.end.min(content_range.complete_length);
    if content_range.first_byte != req_range.start || content_range.last_byte + 1 != expected_end {
        return Err(invalid_range());
    }
    let object_size = content_range.complete_length;
    if object_size > MAX_OBJECT_SIZE {
        return Err(DownloadError::ObjectTooLarge {
            object_size,
            max_object_size: MAX_OBJECT_SIZE,
        });
    }
    if let Some(checksum) = target.checksum {
        validate_checksum_headers(target, object_size, checksum, &output)?;
    }
    let expected_data_len = expected_end - req_range.start;
    received_headers(expected_data_len);
    let mtime = output
        .last_modified()
        .and_then(|dt| dt.secs().try_into().ok())
        .unwrap_or(0);
    let capacity = usize::try_from(expected_data_len).map_err(|_| {
        DownloadError::InvalidResponse("Response range exceeds addressable memory".to_owned())
    })?;
    let mut streaming_digest = match target.checksum {
        Some(Checksum::Crc64Nvme(_))
            if !checksum_observer.is_some_and(Crc64NvmeObserver::is_validating) =>
        {
            Some(crc_turbo::Digest::new(crc_turbo::CrcAlgorithm::Crc64Nvme))
        }
        _ => None,
    };
    let mut body = output.body;
    let mut data = BytesMut::with_capacity(capacity);
    while let Some(chunk) = body
        .try_next()
        .await
        .map_err(|error| DownloadError::BodyStreaming(error.to_string()))?
    {
        if chunk.len() as u64 > expected_data_len.saturating_sub(data.len() as u64) {
            return Err(DownloadError::InvalidResponse(format!(
                "Body exceeds expected {expected_data_len} bytes"
            )));
        }
        if let Some(digest) = &mut streaming_digest {
            digest.update(&chunk);
        }
        data.extend_from_slice(&chunk);
    }
    if data.len() as u64 != expected_data_len {
        return Err(DownloadError::InvalidResponse(format!(
            "Expected {expected_data_len} bytes, got {}",
            data.len()
        )));
    }
    let verified_checksum = streaming_digest
        .map(|digest| Checksum::Crc64Nvme(digest.finalize()))
        .or_else(|| checksum_observer.and_then(Crc64NvmeObserver::matched));
    Ok(ObjectPiece::new(mtime, data.freeze(), object_size)
        .with_verified_checksum(verified_checksum))
}

pub(super) fn map_get_object_error(
    bucket: &ReplicaName,
    req_range: &Range<u64>,
    elapsed: Duration,
    error: SdkError<GetObjectError>,
) -> DownloadError {
    if match &error {
        SdkError::TimeoutError(_) => true,
        SdkError::DispatchFailure(error) => error.is_timeout(),
        _ => false,
    } {
        return DownloadError::Timeout {
            replica: bucket.clone(),
            timeout: elapsed,
        };
    }
    let status = error
        .raw_response()
        .map(|response| response.status().as_u16());
    let object_size = error
        .raw_response()
        .and_then(|response| response.headers().get("content-range"))
        .and_then(ContentRange::parse)
        .and_then(|content_range| match content_range {
            ContentRange::Unsatisfied(range) => Some(range.complete_length),
            ContentRange::Bytes(_) | ContentRange::UnboundBytes(_) => None,
        });
    match error.into_service_error() {
        GetObjectError::InvalidObjectState(invalid_object_state) => {
            DownloadError::InvalidObjectState(invalid_object_state.message.unwrap_or_default())
        }
        GetObjectError::NoSuchKey(_) => DownloadError::NoSuchKey,
        // S3-compatible stores and proxies may answer a miss or an unsatisfiable range by
        // status alone. The SDK codes an empty 404 `NotFound`, and leaves other bodies
        // without XML uncoded.
        service_error
            if status == Some(404) && matches!(service_error.code(), None | Some("NotFound")) =>
        {
            DownloadError::NoSuchKey
        }
        service_error
            if service_error.code() == Some("InvalidRange")
                || (status == Some(416) && service_error.code().is_none()) =>
        {
            // Any non-empty object satisfies a range starting at byte 0 with 206, so a 416
            // for `0..end` proves the object is 0 bytes even when S3 omits `Content-Range`.
            let object_size = object_size
                .or_else(|| (req_range.start == 0 && !req_range.is_empty()).then_some(0));
            DownloadError::RangeNotSatisfied {
                requested: req_range.clone(),
                object_size,
            }
        }
        // S3-compatible stores and proxies may signal overload by status alone.
        service_error
            if matches!(status, Some(429 | 503))
                || matches!(
                    service_error.code(),
                    Some(
                        "SlowDown"
                            | "ServiceUnavailable"
                            | "Throttling"
                            | "ThrottlingException"
                            | "TooManyRequests"
                            | "TooManyRequestsException"
                    )
                ) =>
        {
            DownloadError::Overloaded(match status {
                Some(status) => format!("HTTP {status}: {service_error}"),
                None => service_error.to_string(),
            })
        }
        other => DownloadError::Unknown(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use aws_sdk_s3::{
        error::ErrorMetadata, operation::get_object::GetObjectError, primitives::SdkBody,
    };
    use aws_smithy_runtime_api::client::orchestrator::HttpResponse;

    use super::{DownloadError, map_get_object_error};
    use crate::types::ReplicaName;

    #[test]
    fn invalid_range_starting_at_zero_infers_empty_object_without_content_range() {
        for (code, body) in [
            (
                Some("InvalidRange"),
                "<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message></Error>",
            ),
            (None, ""),
        ] {
            let mut meta = ErrorMetadata::builder();
            if let Some(code) = code {
                meta = meta.code(code);
            }
            let error = GetObjectError::generic(meta.build());
            let response = HttpResponse::new(416.try_into().unwrap(), SdkBody::from(body));
            let mapped = map_get_object_error(
                &ReplicaName::new("zone-a").unwrap(),
                &(0..16_777_216),
                Duration::ZERO,
                aws_sdk_s3::error::SdkError::service_error(error, response),
            );
            assert!(
                matches!(
                    mapped,
                    DownloadError::RangeNotSatisfied {
                        ref requested,
                        object_size: Some(0),
                    } if requested == &(0..16_777_216)
                ),
                "{mapped:?}"
            );
        }

        let error = GetObjectError::generic(ErrorMetadata::builder().code("InvalidRange").build());
        let response = HttpResponse::new(416.try_into().unwrap(), SdkBody::empty());
        let mapped = map_get_object_error(
            &ReplicaName::new("zone-a").unwrap(),
            &(0..0),
            Duration::ZERO,
            aws_sdk_s3::error::SdkError::service_error(error, response),
        );
        assert!(
            matches!(
                mapped,
                DownloadError::RangeNotSatisfied {
                    object_size: None,
                    ..
                }
            ),
            "{mapped:?}"
        );
    }

    #[test]
    fn invalid_range_uses_content_range_when_present_and_keeps_nonzero_offset_unknown_without_it() {
        let error = GetObjectError::generic(ErrorMetadata::builder().code("InvalidRange").build());
        let mut response = HttpResponse::new(416.try_into().unwrap(), SdkBody::empty());
        response
            .headers_mut()
            .insert("content-range", "bytes */512");
        let mapped = map_get_object_error(
            &ReplicaName::new("zone-a").unwrap(),
            &(1024..2048),
            Duration::ZERO,
            aws_sdk_s3::error::SdkError::service_error(error, response),
        );
        assert!(
            matches!(
                mapped,
                DownloadError::RangeNotSatisfied {
                    object_size: Some(512),
                    ..
                }
            ),
            "{mapped:?}"
        );

        let error = GetObjectError::generic(ErrorMetadata::builder().code("InvalidRange").build());
        let mut response = HttpResponse::new(416.try_into().unwrap(), SdkBody::empty());
        response
            .headers_mut()
            .insert("content-range", "not-a-valid-content-range");
        let mapped = map_get_object_error(
            &ReplicaName::new("zone-a").unwrap(),
            &(1024..2048),
            Duration::ZERO,
            aws_sdk_s3::error::SdkError::service_error(error, response),
        );
        assert!(
            matches!(
                mapped,
                DownloadError::RangeNotSatisfied {
                    object_size: None,
                    ..
                }
            ),
            "{mapped:?}"
        );

        let error = GetObjectError::generic(ErrorMetadata::builder().code("InvalidRange").build());
        let mut response = HttpResponse::new(416.try_into().unwrap(), SdkBody::empty());
        response
            .headers_mut()
            .insert("content-range", "not-a-valid-content-range");
        let mapped = map_get_object_error(
            &ReplicaName::new("zone-a").unwrap(),
            &(0..16_777_216),
            Duration::ZERO,
            aws_sdk_s3::error::SdkError::service_error(error, response),
        );
        assert!(
            matches!(
                mapped,
                DownloadError::RangeNotSatisfied {
                    object_size: Some(0),
                    ..
                }
            ),
            "{mapped:?}"
        );
    }

    #[test]
    fn crc64nvme_observer_tracks_attempts_algorithms_and_endings() {
        use aws_smithy_runtime_api::client::unit_of_work::checksums::{
            ChecksumEvent, ChecksumEventKind, ChecksumSkip, Match, Mismatch, NotValidated,
            ObserveResponseChecksum, Validating,
        };

        use super::{Checksum, Crc64NvmeObserver};

        // Base64 of big-endian CRC64-NVMe for "123456789" (0xae8b14860a799888).
        const B64_CRC64: &str = "rosUhgp5mIg=";
        const EXPECTED: Checksum = Checksum::Crc64Nvme(0xae8b_1486_0a79_9888);

        let observer = Crc64NvmeObserver::default();
        observer.on_event(&ChecksumEvent::new(
            1,
            ChecksumEventKind::Validating(Validating::new("crc64nvme")),
        ));
        assert!(observer.is_validating());
        assert_eq!(observer.matched(), None);

        // Stale drop from an earlier attempt does not clear a newer validating attempt.
        observer.on_event(&ChecksumEvent::new(
            2,
            ChecksumEventKind::Validating(Validating::new("crc64nvme")),
        ));
        observer.on_event(&ChecksumEvent::new(1, ChecksumEventKind::Dropped));
        assert!(observer.is_validating());

        observer.on_event(&ChecksumEvent::new(
            2,
            ChecksumEventKind::Matched(Match::new(B64_CRC64)),
        ));
        assert_eq!(observer.matched(), Some(EXPECTED));

        // Non-crc64nvme algorithms are not treated as crc64nvme validation.
        observer.on_event(&ChecksumEvent::new(
            3,
            ChecksumEventKind::Validating(Validating::new("crc32")),
        ));
        assert!(!observer.is_validating());
        observer.on_event(&ChecksumEvent::new(
            3,
            ChecksumEventKind::Matched(Match::new("y/Q5Jg==")),
        ));
        assert_eq!(observer.matched(), None);

        // Mismatches and NotValidated clear state.
        observer.on_event(&ChecksumEvent::new(
            4,
            ChecksumEventKind::Validating(Validating::new("crc64nvme")),
        ));
        observer.on_event(&ChecksumEvent::new(
            4,
            ChecksumEventKind::Mismatched(Mismatch::new(B64_CRC64, "AAAAAAAAAAA=")),
        ));
        assert!(!observer.is_validating());
        assert_eq!(observer.matched(), None);

        observer.on_event(&ChecksumEvent::new(
            5,
            ChecksumEventKind::Validating(Validating::new("crc64nvme")),
        ));
        observer.on_event(&ChecksumEvent::new(
            5,
            ChecksumEventKind::NotValidated(NotValidated::new(ChecksumSkip::NoChecksum)),
        ));
        assert!(!observer.is_validating());
        assert_eq!(observer.matched(), None);
    }
}
