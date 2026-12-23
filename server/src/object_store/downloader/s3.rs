use std::{ops::Range, time::Duration};

use aws_sdk_s3::{
    error::{ProvideErrorMetadata, SdkError},
    operation::get_object::{GetObjectError, GetObjectOutput},
};
use base64ct::{Base64, Encoding};
use bytes::BytesMut;
use http_content_range::ContentRange;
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

        let started = Instant::now();
        let output = if config.is_noop() {
            get_object.send().await
        } else {
            let client_config = self.config();
            let mut config_override = client_config.to_builder();
            if let Some(timeout_config) =
                config.merged_timeout_config(client_config.timeout_config())
            {
                config_override = config_override.timeout_config(timeout_config);
            }
            if let Some(retry_config) = config.merged_retry_config(client_config.retry_config()) {
                config_override = config_override.retry_config(retry_config);
            }
            if let Some(force_path_style) = config.force_path_style {
                config_override = config_override.force_path_style(force_path_style);
            }

            get_object
                .customize()
                .config_override(config_override)
                .send()
                .await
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
) -> Result<Option<Checksum>, DownloadError> {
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
        return Ok(None);
    };
    let Some(actual_crc) = decode_crc64nvme_base64(header_crc) else {
        warn!(
            bucket = %target.bucket,
            object = ?target.object,
            header = header_crc,
            "ignoring undecodable x-amz-checksum-crc64nvme header"
        );
        return Ok(None);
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
    Ok(Some(checksum))
}

pub(super) async fn read_response(
    target: ResponseTarget<'_>,
    output: GetObjectOutput,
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
    let sdk_verified_checksum = match target.checksum {
        Some(checksum) => validate_checksum_headers(target, object_size, checksum, &output)?,
        None => None,
    };
    let expected_data_len = expected_end - req_range.start;
    received_headers(expected_data_len);
    let mtime = output
        .last_modified()
        .and_then(|dt| dt.secs().try_into().ok())
        .unwrap_or(0);
    let capacity = usize::try_from(expected_data_len).map_err(|_| {
        DownloadError::InvalidResponse("Response range exceeds addressable memory".to_owned())
    })?;
    // `GetObject` enables `ChecksumMode::Enabled`, so aws-sdk-s3 validates the streamed body
    // against any valid `x-amz-checksum-crc64nvme` header and fails `try_next` on mismatch.
    // Fall back to single-pass `crc-turbo` hashing only when no decodable header was present.
    let mut streaming_digest = match (target.checksum, sdk_verified_checksum) {
        (Some(Checksum::Crc64Nvme(_)), None) => {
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
        .or(sdk_verified_checksum);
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
    let object_size = raw_response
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
    use std::{ops::Range, time::Duration};

    use aws_sdk_s3::{
        error::ErrorMetadata,
        operation::get_object::{GetObjectError, GetObjectOutput},
        primitives::{ByteStream, SdkBody},
    };
    use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
    use rstest::rstest;

    use super::{Checksum, DownloadError, ResponseTarget, map_get_object_error, read_response};
    use crate::types::{ObjectKey, ReplicaName, crc64nvme};

    // Base64 of big-endian CRC64-NVMe for "123456789" (0xae8b14860a799888).
    const B64_CRC64: &str = "rosUhgp5mIg=";
    const CRC_123456789: Checksum = Checksum::Crc64Nvme(0xae8b_1486_0a79_9888);

    #[rstest]
    #[case::zero_start_with_code(Some("InvalidRange"), None, 0..16_777_216, Some(0))]
    #[case::zero_start_bare_416(None, None, 0..16_777_216, Some(0))]
    #[case::zero_start_malformed_header(
        Some("InvalidRange"),
        Some("not-a-valid-content-range"),
        0..16_777_216,
        Some(0)
    )]
    #[case::empty_range_not_inferred(Some("InvalidRange"), None, 0..0, None)]
    #[case::content_range_header(Some("InvalidRange"), Some("bytes */512"), 1024..2048, Some(512))]
    #[case::nonzero_offset_without_header(Some("InvalidRange"), None, 1024..2048, None)]
    #[case::nonzero_offset_malformed_header(
        Some("InvalidRange"),
        Some("not-a-valid-content-range"),
        1024..2048,
        None
    )]
    fn invalid_range_object_size_extraction(
        #[case] code: Option<&str>,
        #[case] content_range: Option<&'static str>,
        #[case] range: Range<u64>,
        #[case] expected_size: Option<u64>,
    ) {
        let mut meta = ErrorMetadata::builder();
        if let Some(code) = code {
            meta = meta.code(code);
        }
        let mut response = HttpResponse::new(416.try_into().unwrap(), SdkBody::empty());
        if let Some(content_range) = content_range {
            response
                .headers_mut()
                .insert("content-range", content_range);
        }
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

    #[rstest]
    #[case::valid_header_skips_streaming_digest(
        Some(CRC_123456789),
        Some(B64_CRC64),
        Some(CRC_123456789)
    )]
    #[case::missing_header_streams_digest(Some(CRC_123456789), None, Some(crc64nvme(b"987654321")))]
    #[case::multipart_header_streams_digest(
        Some(CRC_123456789),
        Some("rosUhgp5mIg=-2"),
        Some(crc64nvme(b"987654321"))
    )]
    #[case::undecodable_header_streams_digest(
        Some(CRC_123456789),
        Some("not-base64"),
        Some(crc64nvme(b"987654321"))
    )]
    #[case::unchecksummed_skips_digest(None, Some(B64_CRC64), None)]
    #[tokio::test]
    async fn read_response_checksum_verification_path(
        #[case] checksum: Option<Checksum>,
        #[case] header_crc: Option<&str>,
        #[case] expected_verified: Option<Checksum>,
    ) {
        // Non-matching sentinel body distinguishes header trust (SDK-validated) from crc-turbo.
        let output = GetObjectOutput::builder()
            .content_range("bytes 0-8/9")
            .set_checksum_crc64_nvme(header_crc.map(str::to_owned))
            .body(ByteStream::from_static(b"987654321"))
            .build();
        let piece = read_response(
            ResponseTarget {
                bucket: &ReplicaName::new("zone-a").unwrap(),
                object: &ObjectKey::new("chunk").unwrap(),
                range: &(0..16),
                object_size: Some(9),
                checksum,
            },
            output,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(piece.verified_checksum, expected_verified);
    }
}
