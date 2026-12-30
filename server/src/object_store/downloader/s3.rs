use std::{ops::Range, sync::Arc, time::Duration};

use arrayvec::ArrayString;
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
enum ValidationState {
    #[default]
    Inactive,
    Validating(u32),
    Matched(Checksum),
}

#[derive(Debug, Clone, Default)]
pub(super) struct Crc64NvmeObserver(Arc<Mutex<ValidationState>>);

impl Crc64NvmeObserver {
    fn matched(&self) -> Option<Checksum> {
        match *self.0.lock() {
            ValidationState::Matched(checksum) => Some(checksum),
            ValidationState::Inactive | ValidationState::Validating(_) => None,
        }
    }
}

impl ObserveResponseChecksum for Crc64NvmeObserver {
    fn on_event(&self, event: &ChecksumEvent<'_>) {
        let mut state = self.0.lock();
        match event.kind() {
            ChecksumEventKind::Validating(validating) => {
                *state = if validating.algorithm() == "crc64nvme" {
                    ValidationState::Validating(event.attempt())
                } else {
                    ValidationState::Inactive
                };
            }
            ChecksumEventKind::NotValidated(_) => {
                *state = ValidationState::Inactive;
            }
            ChecksumEventKind::Matched(matched) => {
                if matches!(*state, ValidationState::Validating(attempt) if attempt == event.attempt())
                {
                    *state = decode_crc64nvme_base64(matched.computed())
                        .map(Checksum::Crc64Nvme)
                        .map_or(ValidationState::Inactive, ValidationState::Matched);
                }
            }
            // Any non-match ending (mismatched, errored, dropped, or future variants) clears
            // active validation for that attempt without disturbing a completed `Matched`.
            _ => {
                if matches!(*state, ValidationState::Validating(attempt) if attempt == event.attempt())
                {
                    *state = ValidationState::Inactive;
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
        let mut range_buf = ArrayString::<47>::new();
        let mut int = itoa::Buffer::new();
        range_buf.push_str("bytes=");
        range_buf.push_str(int.format(range.start));
        range_buf.push('-');
        range_buf.push_str(int.format(range.end - 1));
        let get_object = self
            .get_object()
            .bucket(&**bucket)
            .key(&**object)
            .range(range_buf.as_str())
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled);

        let checksum_observer =
            matches!(checksum, Some(Checksum::Crc64Nvme(_))).then(Crc64NvmeObserver::default);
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
                let mut config_override = aws_sdk_s3::Config::builder();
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
            |bytes| {
                request.received_bytes(bytes);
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
    let Some(header_crc) = output.checksum_crc64_nvme() else {
        return Ok(());
    };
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
    Ok(())
}

pub(super) async fn read_response(
    target: ResponseTarget<'_>,
    output: GetObjectOutput,
    checksum_observer: Option<&Crc64NvmeObserver>,
    received_headers: impl FnOnce(u64),
    mut received_bytes: impl FnMut(usize),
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
    let mut body = output.body;
    let mut data = BytesMut::with_capacity(capacity);
    while let Some(chunk) = body
        .try_next()
        .await
        .map_err(|error| DownloadError::BodyStreaming(error.to_string()))?
    {
        received_bytes(chunk.len());
        if chunk.len() as u64 > expected_data_len.saturating_sub(data.len() as u64) {
            return Err(DownloadError::InvalidResponse(format!(
                "Body exceeds expected {expected_data_len} bytes"
            )));
        }
        data.extend_from_slice(&chunk);
    }
    if data.len() as u64 != expected_data_len {
        return Err(DownloadError::InvalidResponse(format!(
            "Expected {expected_data_len} bytes, got {}",
            data.len()
        )));
    }
    // Only mark the piece verified when aws-sdk-s3 positively reported a CRC64-NVMe match on the
    // winning attempt; otherwise `fetch_piece` hashes `data` locally (fail-closed).
    let verified_checksum = checksum_observer.and_then(Crc64NvmeObserver::matched);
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
    let raw_response = error.raw_response();
    let status = raw_response.map(|response| response.status().as_u16());
    let content_range_header =
        raw_response.and_then(|response| response.headers().try_get("content-range"));
    let has_content_range = content_range_header.is_some();
    let object_size = content_range_header
        .and_then(Result::ok)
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
            // Any non-empty object satisfies a range starting at byte 0 with 206, so an HTTP 416
            // for `0..end` proves the object is 0 bytes when S3 omits `Content-Range`.
            let object_size = object_size.or_else(|| {
                (status == Some(416)
                    && !has_content_range
                    && req_range.start == 0
                    && !req_range.is_empty())
                .then_some(0)
            });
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
    use std::{ops::Range, time::Duration};

    use aws_sdk_s3::{
        error::ErrorMetadata, operation::get_object::GetObjectError, primitives::SdkBody,
    };
    use aws_smithy_runtime_api::client::{
        orchestrator::HttpResponse,
        unit_of_work::checksums::{
            ChecksumEvent, ChecksumEventKind, ChecksumSkip, Match, Mismatch, NotValidated,
            ObserveResponseChecksum, Validating,
        },
    };
    use rstest::rstest;

    use super::{Checksum, Crc64NvmeObserver, DownloadError, map_get_object_error};
    use crate::types::ReplicaName;

    // Base64 of big-endian CRC64-NVMe for "123456789" (0xae8b14860a799888).
    const B64_CRC64: &str = "rosUhgp5mIg=";
    const CRC_123456789: Checksum = Checksum::Crc64Nvme(0xae8b_1486_0a79_9888);

    #[rstest]
    #[case::zero_start_with_code(416, Some("InvalidRange"), None, 0..16_777_216, Some(0))]
    #[case::zero_start_bare_416(416, None, None, 0..16_777_216, Some(0))]
    #[case::zero_start_non_416_status_not_inferred(
        503,
        Some("InvalidRange"),
        None,
        0..16_777_216,
        None
    )]
    #[case::zero_start_unparsed_header_not_overridden(
        416,
        Some("InvalidRange"),
        Some(b"Bytes */100" as &[u8]),
        0..16_777_216,
        None
    )]
    #[case::zero_start_non_utf8_header_not_overridden(
        416,
        Some("InvalidRange"),
        Some(b"bytes */\xff" as &[u8]),
        0..16_777_216,
        None
    )]
    #[case::empty_range_not_inferred(416, Some("InvalidRange"), None, 0..0, None)]
    #[case::content_range_header(
        416,
        Some("InvalidRange"),
        Some(b"bytes */512" as &[u8]),
        1024..2048,
        Some(512)
    )]
    #[case::nonzero_offset_without_header(416, Some("InvalidRange"), None, 1024..2048, None)]
    fn invalid_range_object_size_extraction(
        #[case] status: u16,
        #[case] code: Option<&str>,
        #[case] content_range: Option<&'static [u8]>,
        #[case] range: Range<u64>,
        #[case] expected_size: Option<u64>,
    ) {
        let mut meta = ErrorMetadata::builder();
        if let Some(code) = code {
            meta = meta.code(code);
        }
        let mut builder = http::Response::builder().status(status);
        if let Some(content_range) = content_range {
            builder = builder.header(
                "content-range",
                http::HeaderValue::from_bytes(content_range).unwrap(),
            );
        }
        let response = HttpResponse::try_from(builder.body(SdkBody::empty()).unwrap()).unwrap();
        let mapped = map_get_object_error(
            &ReplicaName::new("zone-a").unwrap(),
            &range,
            Duration::ZERO,
            aws_sdk_s3::error::SdkError::service_error(
                GetObjectError::generic(meta.build()),
                response,
            ),
        );
        assert!(
            matches!(
                mapped,
                DownloadError::RangeNotSatisfied {
                    ref requested,
                    object_size,
                } if requested == &range && object_size == expected_size
            ),
            "{mapped:?}"
        );
    }

    #[test]
    fn crc64nvme_observer_state_transitions() {
        let observer = Crc64NvmeObserver::default();
        let send = |attempt, kind| observer.on_event(&ChecksumEvent::new(attempt, kind));

        // Stale drop or match from attempt 1 must not affect active validation on attempt 2.
        send(
            1,
            ChecksumEventKind::Validating(Validating::new("crc64nvme")),
        );
        send(
            2,
            ChecksumEventKind::Validating(Validating::new("crc64nvme")),
        );
        send(1, ChecksumEventKind::Dropped);
        send(1, ChecksumEventKind::Matched(Match::new(B64_CRC64)));
        assert_eq!(observer.matched(), None);

        // Matched is terminal for the attempt; a subsequent Dropped must not clear it.
        send(2, ChecksumEventKind::Matched(Match::new(B64_CRC64)));
        assert_eq!(observer.matched(), Some(CRC_123456789));
        send(2, ChecksumEventKind::Dropped);
        assert_eq!(observer.matched(), Some(CRC_123456789));

        send(3, ChecksumEventKind::Validating(Validating::new("crc32")));
        send(3, ChecksumEventKind::Matched(Match::new("y/Q5Jg==")));
        assert_eq!(observer.matched(), None);

        for (attempt, ending) in [
            (
                4,
                ChecksumEventKind::Mismatched(Mismatch::new(B64_CRC64, "AAAAAAAAAAA=")),
            ),
            (
                5,
                ChecksumEventKind::NotValidated(NotValidated::new(ChecksumSkip::NoChecksum)),
            ),
            (6, ChecksumEventKind::Dropped),
        ] {
            send(
                attempt,
                ChecksumEventKind::Validating(Validating::new("crc64nvme")),
            );
            send(attempt, ending);
            send(attempt, ChecksumEventKind::Matched(Match::new(B64_CRC64)));
            assert_eq!(observer.matched(), None);
        }
    }
}
