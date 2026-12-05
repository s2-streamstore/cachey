#![expect(
    clippy::unused_async_trait_impl,
    reason = "Axum extractors require futures; async keeps fallible parsing in place."
)]

use std::{
    convert::Infallible,
    num::{NonZeroU32, NonZeroUsize},
    ops::Range,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime},
};

use axum::{
    Json,
    extract::{FromRequestParts, Path, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use http_body::{Frame, SizeHint};
use http_body_util::StreamBody;
use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::{debug, instrument, warn};

use crate::{
    object_store::{DownloadError, RequestConfig},
    service::{
        CacheyService, Chunk, FetchPlan, FetchRequest, MAX_OBJECT_SIZE, PAGE_SIZE, ServiceError,
        SlidingThroughput, metrics,
    },
    types::{BucketName, BucketNameSet, ObjectKey, ObjectKind},
};

const CONTENT_TYPE: &str = "application/octet-stream";
static C0_BUCKET_HEADER: HeaderName = HeaderName::from_static("c0-bucket");
static C0_CONFIG_HEADER: HeaderName = HeaderName::from_static("c0-config");
static C0_OBJECT_SIZE_HEADER: HeaderName = HeaderName::from_static("c0-object-size");
static C0_EXACT_HEADER: HeaderName = HeaderName::from_static("c0-exact");

/// Records egress when Hyper polls the chunk rather than when the response is built.
struct SingleChunkBody {
    data: Option<Bytes>,
    egress_throughput: Arc<Mutex<SlidingThroughput>>,
}

impl SingleChunkBody {
    fn new(data: Bytes, egress_throughput: Arc<Mutex<SlidingThroughput>>) -> Self {
        Self {
            data: (!data.is_empty()).then_some(data),
            egress_throughput,
        }
    }
}

impl http_body::Body for SingleChunkBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let Some(data) = self.data.take() else {
            return Poll::Ready(None);
        };
        self.egress_throughput.lock().record(data.len());
        Poll::Ready(Some(Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.data.as_ref().map_or(0, Bytes::len) as u64)
    }
}

fn on_chunk_error(
    kind: &ObjectKind,
    method: &axum::http::Method,
    chunk_idx: usize,
    error: &ServiceError,
) -> (StatusCode, HeaderMap) {
    let mut headers = HeaderMap::new();
    let (status_code, metric_code) = match error {
        ServiceError::Download(DownloadError::NoSuchKey) => (StatusCode::NOT_FOUND, "not_found"),
        ServiceError::Download(DownloadError::RangeNotSatisfied { object_size, .. }) => {
            if let Some(object_size) = object_size {
                headers.insert(
                    header::CONTENT_RANGE,
                    HeaderValue::try_from(format!("bytes */{object_size}"))
                        .expect("valid content-range"),
                );
            }
            (StatusCode::RANGE_NOT_SATISFIABLE, "range_not_satisfiable")
        }
        ServiceError::Download(DownloadError::ObjectTooLarge { .. }) => {
            (StatusCode::UNPROCESSABLE_ENTITY, "object_too_large")
        }
        ServiceError::Download(DownloadError::Timeout { .. }) => {
            (StatusCode::GATEWAY_TIMEOUT, "timeout")
        }
        ServiceError::Download(
            DownloadError::AdmissionTimeout
            | DownloadError::AdmissionExhausted { .. }
            | DownloadError::Overloaded(_),
        ) => (StatusCode::SERVICE_UNAVAILABLE, "overloaded"),
        ServiceError::ObjectSizeInconsistency { .. } => {
            (StatusCode::CONFLICT, "object_size_inconsistency")
        }
        err => {
            warn!(?err, ?chunk_idx, "chunk failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal")
        }
    };
    metrics::fetch_request_count(
        kind,
        method,
        &format!(
            "failed:{}:{metric_code}",
            if chunk_idx == 0 { "init" } else { "later" },
        ),
    );
    (status_code, headers)
}

/// An optional header's value, or a 400 with `invalid` if it does not parse.
fn optional_header<T: FromStr>(
    parts: &Parts,
    name: &HeaderName,
    invalid: &'static str,
) -> Result<Option<T>, (StatusCode, &'static str)> {
    parts
        .headers
        .get(name)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or((StatusCode::BAD_REQUEST, invalid))
        })
        .transpose()
}

/// The `Range` header's byte range, and whether `C0-Exact` asks for exactly that range.
#[derive(Debug)]
pub struct ReadRange {
    pub byterange: Range<u64>,
    pub exact: bool,
}

impl<S> FromRequestParts<S> for ReadRange
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let range_header = parts
            .headers
            .get(header::RANGE)
            .ok_or((StatusCode::BAD_REQUEST, "Range header is required"))?
            .to_str()
            .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid Range header encoding"))?;

        let parsed =
            http_range_header::parse_range_header_with_max_ranges(range_header, NonZeroUsize::MIN)
                .map_err(|err| match err {
                    http_range_header::RangeUnsatisfiableError::Rejected(
                        http_range_header::RangeRejected::TooMany,
                    ) => (
                        StatusCode::RANGE_NOT_SATISFIABLE,
                        "Multiple ranges are not supported",
                    ),
                    _ => (StatusCode::RANGE_NOT_SATISFIABLE, "Invalid range format"),
                })?;

        let ranges = parsed.into_ranges();
        let [range] = ranges.as_slice() else {
            return Err((
                StatusCode::RANGE_NOT_SATISFIABLE,
                "Multiple ranges are not supported",
            ));
        };

        let byterange = match *range {
            http_range_header::SyntacticallyCorrectRange::Indexed(first_byte, last_byte)
                if first_byte <= last_byte && last_byte < super::MAX_RANGE_END =>
            {
                first_byte..(last_byte + 1)
            }
            _ => return Err((StatusCode::RANGE_NOT_SATISFIABLE, "Unsupported range")),
        };

        let exact =
            optional_header(parts, &C0_EXACT_HEADER, "Invalid C0-Exact header")?.unwrap_or(false);
        if exact && byterange.end - byterange.start > PAGE_SIZE {
            return Err((StatusCode::BAD_REQUEST, "Exact range exceeds the page size"));
        }

        Ok(Self { byterange, exact })
    }
}

impl<S> FromRequestParts<S> for RequestConfig
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let Some(header_value) = parts.headers.get(&C0_CONFIG_HEADER) else {
            return Ok(RequestConfig::default());
        };

        let header_str = header_value
            .to_str()
            .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid C0-Config header encoding"))?;

        let mut config = RequestConfig::default();

        let parse_duration = |v: &str| -> Result<Duration, (StatusCode, &'static str)> {
            v.parse::<u64>().map(Duration::from_millis).map_err(|_| {
                (
                    StatusCode::BAD_REQUEST,
                    "Invalid duration value in C0-Config header",
                )
            })
        };

        for pair in header_str.split_whitespace() {
            let Some((key, value)) = pair.split_once('=') else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "Malformed C0-Config header: missing '=' in key-value pair",
                ));
            };

            match key {
                "ct" => config.connect_timeout = Some(parse_duration(value)?),
                "rt" => config.read_timeout = Some(parse_duration(value)?),
                "ot" => config.operation_timeout = Some(parse_duration(value)?),
                "oat" => config.operation_attempt_timeout = Some(parse_duration(value)?),
                "ma" => {
                    let max_attempts: u32 = value.parse().map_err(|_| {
                        (
                            StatusCode::BAD_REQUEST,
                            "Invalid value for ma in C0-Config header",
                        )
                    })?;
                    if !(1..=RequestConfig::MAX_ATTEMPTS).contains(&max_attempts) {
                        return Err((
                            StatusCode::BAD_REQUEST,
                            "ma in C0-Config header must be between 1 and 16",
                        ));
                    }
                    config.max_attempts = Some(max_attempts);
                }
                "ib" => config.initial_backoff = Some(parse_duration(value)?),
                "mb" => config.max_backoff = Some(parse_duration(value)?),
                "fps" => {
                    config.force_path_style = Some(value.parse().map_err(|_| {
                        (
                            StatusCode::BAD_REQUEST,
                            "Invalid value for fps in C0-Config header",
                        )
                    })?);
                }
                _ => {}
            }
        }

        Ok(config)
    }
}

#[derive(Debug)]
pub struct BucketHeaders(pub Vec<BucketName>);

impl<S> FromRequestParts<S> for BucketHeaders
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let mut names = Vec::with_capacity(3);
        for value in parts.headers.get_all(&C0_BUCKET_HEADER) {
            let s = value
                .to_str()
                .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid bucket header encoding"))?;
            let bucket = BucketName::new(s).map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;
            names.push(bucket);
        }
        Ok(Self(names))
    }
}

#[derive(Debug)]
pub struct ObjectSizeHeader(pub Option<u64>);

impl<S> FromRequestParts<S> for ObjectSizeHeader
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let object_size = optional_header::<u64>(
            parts,
            &C0_OBJECT_SIZE_HEADER,
            "Invalid C0-Object-Size header",
        )?;
        if object_size.is_some_and(|size| size > MAX_OBJECT_SIZE) {
            return Err((
                StatusCode::BAD_REQUEST,
                "C0-Object-Size exceeds maximum supported object size",
            ));
        }
        Ok(Self(object_size))
    }
}

#[instrument(skip(service))]
#[allow(clippy::too_many_lines)]
pub async fn fetch(
    State(service): State<CacheyService>,
    Path((kind, object)): Path<(ObjectKind, ObjectKey)>,
    method: axum::http::Method,
    ReadRange { byterange, exact }: ReadRange,
    ObjectSizeHeader(object_size): ObjectSizeHeader,
    BucketHeaders(buckets): BucketHeaders,
    req_config: RequestConfig,
) -> Response {
    let start = Instant::now();

    let buckets = if buckets.is_empty() {
        BucketName::from(kind.clone()).into()
    } else {
        BucketNameSet::new(buckets.into_iter()).expect("non-empty set")
    };

    debug!(%kind, ?object, ?buckets, ?byterange, "processing");

    metrics::fetch_request_count(&kind, &method, "start");

    let egress_throughput = service.egress_throughput.clone();
    let request = FetchRequest {
        kind: kind.clone(),
        object,
        buckets,
        byterange: byterange.clone(),
        object_size,
        exact,
        config: req_config,
    };

    let multi = match FetchPlan::new(request) {
        FetchPlan::Error(err) => return error_response(&kind, &method, 0, &err),
        FetchPlan::Single(single) => {
            let chunk = match single.execute(service).await {
                Ok(chunk) => chunk,
                Err(err) => return error_response(&kind, &method, 0, &err),
            };
            metrics::first_chunk_latency(&kind, chunk.cached_at.is_some(), start.elapsed());
            let headers = chunk_response_headers(&chunk, &byterange);
            metrics::fetch_request_count(&kind, &method, "success");
            if method == axum::http::Method::HEAD {
                return (StatusCode::PARTIAL_CONTENT, headers).into_response();
            }
            // A single-chunk body lets hyper set END_STREAM on the final DATA frame instead of
            // sending a trailing empty HEADERS frame over HTTP/2.
            return (
                StatusCode::PARTIAL_CONTENT,
                headers,
                axum::body::Body::new(SingleChunkBody::new(chunk.data, egress_throughput)),
            )
                .into_response();
        }
        FetchPlan::Multi(multi) => multi,
    };

    let concurrency = if method == axum::http::Method::HEAD {
        NonZeroUsize::MIN
    } else {
        const { NonZeroUsize::new(2).unwrap() }
    };

    let mut chunks = Box::pin(multi.stream(service, concurrency));

    let Some(first_chunk) = chunks.next().await else {
        metrics::fetch_request_count(&kind, &method, "failed:stream_empty");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "First chunk result missing",
        )
            .into_response();
    };

    let first_chunk = match first_chunk {
        Ok(chunk) => chunk,
        Err(e) => return error_response(&kind, &method, 0, &e),
    };
    metrics::first_chunk_latency(&kind, first_chunk.cached_at.is_some(), start.elapsed());
    let headers = chunk_response_headers(&first_chunk, &byterange);

    if method == axum::http::Method::HEAD {
        metrics::fetch_request_count(&kind, &method, "success");
        return (StatusCode::PARTIAL_CONTENT, headers).into_response();
    }

    if first_chunk.range.end == byterange.end.min(first_chunk.object_size) {
        // Stop waiting for pages beyond EOF; shared cache fills can continue.
        drop(chunks);
        metrics::fetch_request_count(&kind, &method, "success");
        return (
            StatusCode::PARTIAL_CONTENT,
            headers,
            axum::body::Body::new(SingleChunkBody::new(first_chunk.data, egress_throughput)),
        )
            .into_response();
    }

    let body = StreamBody::new(async_stream::stream! {
        let mut trailers = HeaderMap::new();
        egress_throughput.lock().record(first_chunk.data.len());
        yield Ok(Frame::data(first_chunk.data));
        let mut chunk_idx = 1;
        while let Some(chunk) = chunks.next().await {
            match chunk {
                Ok(chunk) => {
                    trailers.append("c0-status", c0_status(&chunk));
                    let is_last_chunk = chunk.range.end == byterange.end.min(chunk.object_size);
                    if is_last_chunk {
                        metrics::fetch_request_count(&kind, &method, "success");
                    }
                    egress_throughput.lock().record(chunk.data.len());
                    yield Ok(Frame::data(chunk.data));
                    if is_last_chunk {
                        // Stop waiting for pages beyond EOF; shared cache fills can continue.
                        drop(chunks);
                        yield Ok(Frame::trailers(trailers));
                        break;
                    }
                }
                Err(err) => {
                    let _ = on_chunk_error(&kind, &method, chunk_idx, &err);
                    yield Err(err);
                    break;
                }
            }
            chunk_idx += 1;
        }
    });

    (
        StatusCode::PARTIAL_CONTENT,
        headers,
        axum::body::Body::new(body),
    )
        .into_response()
}

fn error_response(
    kind: &ObjectKind,
    method: &axum::http::Method,
    chunk_idx: usize,
    error: &ServiceError,
) -> Response {
    let (status, headers) = on_chunk_error(kind, method, chunk_idx, error);
    (status, headers, error.to_string()).into_response()
}

fn chunk_response_headers(chunk: &Chunk, byterange: &Range<u64>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let object_size = chunk.object_size;
    let first_byte = chunk.range.start;
    let last_byte = byterange.end.min(object_size) - 1;
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE));
    headers.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from(last_byte - first_byte + 1),
    );
    headers.insert(
        header::CONTENT_RANGE,
        HeaderValue::try_from(format!("bytes {first_byte}-{last_byte}/{object_size}")).unwrap(),
    );
    headers.insert(
        header::LAST_MODIFIED,
        HeaderValue::try_from(httpdate::fmt_http_date(
            SystemTime::UNIX_EPOCH + Duration::from_secs(u64::from(chunk.mtime)),
        ))
        .unwrap(),
    );
    headers.insert("c0-status", c0_status(chunk));
    headers
}

fn c0_status(chunk: &Chunk) -> HeaderValue {
    use std::fmt::Write;

    let mut buf = BytesMut::new();
    write!(
        &mut buf,
        "{}-{}; {}; {}",
        chunk.range.start,
        chunk.range.end - 1,
        chunk.bucket,
        chunk.cached_at.map_or(0, NonZeroU32::get)
    )
    .unwrap();

    HeaderValue::from_maybe_shared(buf.freeze()).expect("valid header value")
}

pub async fn metrics(State(service): State<CacheyService>) -> impl IntoResponse {
    service.observe_metrics();
    let metrics = metrics::gather();
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        metrics,
    )
}

#[derive(serde::Serialize)]
pub struct StatusBody {
    pub egress_throughput_10s_bps: f64,
    pub ingress_throughput_10s_bps: f64,
}

pub async fn stats(State(service): State<CacheyService>) -> impl IntoResponse {
    const LOOKBACK: Duration = Duration::from_secs(10);
    Json(StatusBody {
        egress_throughput_10s_bps: service.egress_throughput_bps(LOOKBACK),
        ingress_throughput_10s_bps: service.ingress_throughput_bps(LOOKBACK),
    })
}

#[cfg(feature = "jemalloc")]
pub async fn heap_profile() -> Result<impl IntoResponse, (StatusCode, String)> {
    let mut prof_ctl = jemalloc_pprof::PROF_CTL
        .as_ref()
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "Profiling not activated".to_string(),
        ))?
        .lock()
        .await;

    if !prof_ctl.activated() {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "Profiling not activated".to_string(),
        ));
    }

    let pprof = prof_ctl
        .dump_pprof()
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;

    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], pprof))
}

#[cfg(not(feature = "jemalloc"))]
pub async fn heap_profile() -> impl IntoResponse {
    (StatusCode::NOT_FOUND, "jemalloc profiling not enabled")
}

#[cfg(feature = "jemalloc")]
pub async fn heap_flamegraph() -> Result<impl IntoResponse, (StatusCode, String)> {
    let mut prof_ctl = jemalloc_pprof::PROF_CTL
        .as_ref()
        .ok_or((
            StatusCode::SERVICE_UNAVAILABLE,
            "Profiling not activated".to_string(),
        ))?
        .lock()
        .await;

    if !prof_ctl.activated() {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "Profiling not activated".to_string(),
        ));
    }

    let flamegraph = prof_ctl
        .dump_flamegraph()
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;

    Ok(([(header::CONTENT_TYPE, "image/svg+xml")], flamegraph))
}

#[cfg(not(feature = "jemalloc"))]
pub async fn heap_flamegraph() -> impl IntoResponse {
    (StatusCode::NOT_FOUND, "jemalloc profiling not enabled")
}

#[cfg(test)]
mod tests {
    use std::{ops::Range, time::Duration};

    use axum::{
        extract::FromRequestParts,
        http::{HeaderValue, Method, Request, StatusCode, header},
    };

    use super::{
        C0_CONFIG_HEADER, C0_EXACT_HEADER, C0_OBJECT_SIZE_HEADER, ObjectSizeHeader, ReadRange,
        on_chunk_error,
    };
    use crate::{
        object_store::{DownloadError, RequestConfig},
        service::{MAX_OBJECT_SIZE, PAGE_SIZE, ServiceError, metrics},
        types::{BucketName, ObjectKind},
    };

    async fn parse_c0_config(
        header_value: Option<HeaderValue>,
    ) -> Result<RequestConfig, (StatusCode, &'static str)> {
        let mut request = Request::new(());
        if let Some(value) = header_value {
            request.headers_mut().insert(&C0_CONFIG_HEADER, value);
        }
        let (mut parts, ()) = request.into_parts();
        RequestConfig::from_request_parts(&mut parts, &()).await
    }

    async fn parse_read_range(
        range: Range<u64>,
        exact: Option<&[u8]>,
    ) -> Result<ReadRange, StatusCode> {
        let mut request = Request::builder()
            .header(
                header::RANGE,
                format!("bytes={}-{}", range.start, range.end - 1),
            )
            .body(())
            .unwrap();
        if let Some(value) = exact {
            request
                .headers_mut()
                .insert(&C0_EXACT_HEADER, HeaderValue::from_bytes(value).unwrap());
        }
        let (mut parts, ()) = request.into_parts();
        ReadRange::from_request_parts(&mut parts, &())
            .await
            .map_err(|(status, _)| status)
    }

    #[tokio::test]
    async fn range_header_allows_the_last_page_within_one_tib() {
        let limit = 1 << 40;
        for (range, accepted) in [
            (limit - PAGE_SIZE..limit, true),
            (limit - 1..limit, true),
            (0..limit, true),
            (0..limit + 1, false),
            (limit..limit + 1, false),
        ] {
            let result = parse_read_range(range.clone(), None)
                .await
                .map(|read| read.byterange);
            assert_eq!(
                result,
                if accepted {
                    Ok(range)
                } else {
                    Err(StatusCode::RANGE_NOT_SATISFIABLE)
                }
            );
        }
    }

    #[tokio::test]
    async fn range_header_rejects_multiple_and_unsupported_ranges() {
        for (header, expected_message) in [
            ("bytes=0-1, 2-3", "Multiple ranges are not supported"),
            ("bytes=0-", "Unsupported range"),
            ("bytes=-10", "Unsupported range"),
            ("bytes=10-5", "Invalid range format"),
            ("bytes=invalid", "Invalid range format"),
        ] {
            let request = Request::builder()
                .header(header::RANGE, header)
                .body(())
                .unwrap();
            let (mut parts, ()) = request.into_parts();
            let err = ReadRange::from_request_parts(&mut parts, &())
                .await
                .unwrap_err();
            assert_eq!(err, (StatusCode::RANGE_NOT_SATISFIABLE, expected_message));
        }
    }

    #[tokio::test]
    async fn c0_exact_reads_at_most_a_page() {
        for (exact, length, expected) in [
            (None, PAGE_SIZE + 1, Ok(false)),
            (Some(b"false".as_slice()), PAGE_SIZE + 1, Ok(false)),
            (Some(b"true"), PAGE_SIZE, Ok(true)),
            (Some(b"true"), PAGE_SIZE + 1, Err(StatusCode::BAD_REQUEST)),
            (Some(b"1"), 1, Err(StatusCode::BAD_REQUEST)),
            (Some(&[0xff]), 1, Err(StatusCode::BAD_REQUEST)),
        ] {
            let result = parse_read_range(0..length, exact)
                .await
                .map(|read| read.exact);
            assert_eq!(result, expected, "{length}");
        }
    }

    #[tokio::test]
    async fn c0_config_preserves_unspecified_settings() {
        assert_eq!(
            parse_c0_config(None).await.unwrap(),
            RequestConfig::default()
        );
        assert_eq!(
            parse_c0_config(Some(HeaderValue::from_static("ct=1000")))
                .await
                .unwrap(),
            RequestConfig {
                connect_timeout: Some(Duration::from_secs(1)),
                ..RequestConfig::default()
            }
        );
    }

    #[test]
    fn download_timeout_returns_gateway_timeout() {
        let error = ServiceError::Download(DownloadError::Timeout {
            bucket: BucketName::new("bucket").unwrap(),
            timeout: Duration::from_secs(5),
        });
        let kind = ObjectKind::new("timeout-error").unwrap();
        for (chunk_idx, phase) in [(0, "init"), (1, "later")] {
            let (status, _) = on_chunk_error(&kind, &Method::GET, chunk_idx, &error);
            assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
            let snapshot = metrics::gather();
            assert!(std::str::from_utf8(&snapshot).unwrap().contains(&format!(
                "cachey_fetch_requests_total{{kind=\"timeout-error\",method=\"GET\",status=\"failed:{phase}:timeout\"}} 1\n"
            )));
        }
    }

    #[test]
    fn download_admission_and_backend_overload_return_service_unavailable() {
        for error in [
            DownloadError::AdmissionTimeout,
            DownloadError::AdmissionExhausted {
                requested_bytes: 8,
                limit_bytes: 4,
            },
            DownloadError::Overloaded("SlowDown".to_owned()),
        ] {
            let error = ServiceError::Download(error);
            let (status, _) = on_chunk_error(
                &ObjectKind::new("overload-error").unwrap(),
                &Method::GET,
                0,
                &error,
            );
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        }
        let snapshot = metrics::gather();
        assert!(std::str::from_utf8(&snapshot).unwrap().contains(
            "cachey_fetch_requests_total{kind=\"overload-error\",method=\"GET\",status=\"failed:init:overloaded\"} 3\n"
        ));
    }

    #[tokio::test]
    async fn c0_config_parses_settings_and_ignores_unknown_keys() {
        let config = parse_c0_config(Some(HeaderValue::from_static(
            "ct=1000 rt=2000 ot=3000 oat=1500 unknown=123 ib=100 mb=5000 ma=3 fps=true",
        )))
        .await
        .unwrap();
        assert_eq!(
            config,
            RequestConfig {
                connect_timeout: Some(Duration::from_secs(1)),
                read_timeout: Some(Duration::from_secs(2)),
                operation_timeout: Some(Duration::from_secs(3)),
                operation_attempt_timeout: Some(Duration::from_millis(1500)),
                initial_backoff: Some(Duration::from_millis(100)),
                max_backoff: Some(Duration::from_secs(5)),
                max_attempts: Some(3),
                force_path_style: Some(true),
            }
        );
    }

    #[tokio::test]
    async fn c0_config_rejects_invalid_headers() {
        for (value, message) in [
            (
                HeaderValue::from_static("ct1000"),
                "Malformed C0-Config header: missing '=' in key-value pair",
            ),
            (
                HeaderValue::from_static("ct=invalid"),
                "Invalid duration value in C0-Config header",
            ),
            (
                HeaderValue::from_static("ma=invalid"),
                "Invalid value for ma in C0-Config header",
            ),
            (
                HeaderValue::from_static("ma=0"),
                "ma in C0-Config header must be between 1 and 16",
            ),
            (
                HeaderValue::from_static("ma=17"),
                "ma in C0-Config header must be between 1 and 16",
            ),
            (
                HeaderValue::from_static("ma=4294967295"),
                "ma in C0-Config header must be between 1 and 16",
            ),
            (
                HeaderValue::from_static("fps=1"),
                "Invalid value for fps in C0-Config header",
            ),
            (
                HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap(),
                "Invalid C0-Config header encoding",
            ),
        ] {
            assert_eq!(
                parse_c0_config(Some(value)).await.unwrap_err(),
                (StatusCode::BAD_REQUEST, message)
            );
        }
    }

    #[tokio::test]
    async fn c0_config_accepts_max_attempts_bounds() {
        for max_attempts in [1, RequestConfig::MAX_ATTEMPTS] {
            let header = HeaderValue::from_str(&format!("ma={max_attempts}")).unwrap();
            let config = parse_c0_config(Some(header)).await.unwrap();
            assert_eq!(config.max_attempts, Some(max_attempts));
        }
    }

    #[tokio::test]
    async fn c0_object_size_rejects_sizes_exceeding_max_object_size() {
        for (size, expected) in [
            (MAX_OBJECT_SIZE, Ok(Some(MAX_OBJECT_SIZE))),
            (MAX_OBJECT_SIZE + 1, Err(StatusCode::BAD_REQUEST)),
        ] {
            let request = Request::builder()
                .header(&C0_OBJECT_SIZE_HEADER, size.to_string())
                .body(())
                .unwrap();
            let (mut parts, ()) = request.into_parts();
            let result = ObjectSizeHeader::from_request_parts(&mut parts, &())
                .await
                .map(|header| header.0)
                .map_err(|(status, _)| status);
            assert_eq!(result, expected, "{size}");
        }
    }
}
