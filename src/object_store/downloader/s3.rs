use std::{ops::Range, time::Duration};

use aws_sdk_s3::{
    error::{ProvideErrorMetadata, SdkError},
    operation::get_object::{GetObjectError, GetObjectOutput},
};
use bytes::BytesMut;
use http_content_range::ContentRange;
use tokio::time::Instant;

use super::{Backend, DownloadError, ObjectPiece, ReadRequest};
use crate::{object_store::S3RequestConfig, service::MAX_OBJECT_SIZE, types::ReplicaName};

impl Backend for aws_sdk_s3::Client {
    type Config = S3RequestConfig;
    type Replica = ();

    fn resolve_replica(&self, _: &ReplicaName) -> Option<()> {
        Some(())
    }

    fn parse_config(&self, value: &str) -> Result<Self::Config, &'static str> {
        value.parse()
    }

    async fn read(&self, request: ReadRequest<'_, Self>) -> Result<ObjectPiece, DownloadError> {
        let ReadRequest {
            replica_name: bucket,
            object,
            range,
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
        read_response(range, output, |len| request.received_headers(len)).await
    }
}

pub(super) async fn read_response(
    req_range: &Range<u64>,
    output: GetObjectOutput,
    received_headers: impl FnOnce(u64),
) -> Result<ObjectPiece, DownloadError> {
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
    Ok(ObjectPiece {
        mtime,
        data: data.freeze(),
        object_size,
    })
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
