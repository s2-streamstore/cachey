#![expect(
    clippy::unused_async_trait_impl,
    reason = "Axum extractors require futures; async keeps fallible parsing in place."
)]

use std::{
    convert::Infallible,
    fmt::Write as _,
    num::{NonZeroU32, NonZeroUsize},
    ops::Range,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime},
};

use arrayvec::ArrayString;
use axum::{
    Json,
    extract::{FromRequestParts, Path, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use cachey_common::headers::{
    C0_BACKEND as C0_BACKEND_HEADER, C0_BUCKET as C0_BUCKET_HEADER,
    C0_CHECKSUM as C0_CHECKSUM_HEADER, C0_CONFIG as C0_CONFIG_HEADER, C0_EXACT as C0_EXACT_HEADER,
    C0_OBJECT_SIZE as C0_OBJECT_SIZE_HEADER, C0_REPLICA as C0_REPLICA_HEADER,
    C0_STATUS as C0_STATUS_HEADER,
};
use futures::StreamExt;
use http_body::{Frame, SizeHint};
use http_body_util::StreamBody;
use itoa::Integer as _;
use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::{debug, instrument, warn};

use crate::{
    object_store::DownloadError,
    service::{
        CacheyService, Chunk, FetchPlan, FetchRequest, MAX_OBJECT_SIZE, PAGE_SIZE, ServiceError,
        SlidingThroughput, metrics,
    },
    types::{Checksum, ObjectKey, ObjectKind, ReplicaList, ReplicaName},
};

const CONTENT_TYPE: &str = "application/octet-stream";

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
        ServiceError::InvalidConfig(_) => (StatusCode::BAD_REQUEST, "invalid_config"),
        ServiceError::InvalidRequest(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
        ServiceError::UnknownBackend => (StatusCode::BAD_REQUEST, "unknown_backend"),
        ServiceError::Download(DownloadError::UnknownReplica) => {
            (StatusCode::BAD_REQUEST, "unknown_replica")
        }
        ServiceError::Download(DownloadError::NoSuchKey) => (StatusCode::NOT_FOUND, "not_found"),
        ServiceError::Download(DownloadError::RangeNotSatisfied { object_size, .. }) => {
            if let Some(object_size) = object_size {
                headers.insert(
                    header::CONTENT_RANGE,
                    unsatisfied_content_range_header(*object_size),
                );
            }
            (StatusCode::RANGE_NOT_SATISFIABLE, "range_not_satisfiable")
        }
        ServiceError::Download(DownloadError::ObjectTooLarge { .. }) => {
            (StatusCode::UNPROCESSABLE_ENTITY, "object_too_large")
        }
        ServiceError::Download(DownloadError::AdmissionExhausted {
            requested_bytes,
            limit_bytes,
        }) => {
            warn!(
                %kind,
                %method,
                requested_bytes,
                limit_bytes,
                chunk_idx,
                "request exceeded admission byte limit"
            );
            (StatusCode::UNPROCESSABLE_ENTITY, "admission_exhausted")
        }
        ServiceError::Download(DownloadError::Timeout { .. }) => {
            (StatusCode::GATEWAY_TIMEOUT, "timeout")
        }
        ServiceError::Download(DownloadError::AdmissionTimeout | DownloadError::Overloaded(_)) => {
            (StatusCode::SERVICE_UNAVAILABLE, "overloaded")
        }
        ServiceError::ResponseOverloaded => {
            (StatusCode::SERVICE_UNAVAILABLE, "response_overloaded")
        }
        ServiceError::Download(DownloadError::Conflict) => (StatusCode::CONFLICT, "conflict"),
        ServiceError::ObjectSizeInconsistency { .. } => {
            (StatusCode::CONFLICT, "object_size_inconsistency")
        }
        err => {
            warn!(%kind, %method, ?err, chunk_idx, "chunk failed");
            (StatusCode::INTERNAL_SERVER_ERROR, "internal")
        }
    };
    metrics::fetch_request_count(
        kind,
        method,
        format!(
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

#[derive(Debug)]
pub struct BackendHeaders {
    backend: Option<HeaderValue>,
    replicas: Option<ReplicaList>,
    config: Option<HeaderValue>,
}

impl<S> FromRequestParts<S> for BackendHeaders
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let mut backends = parts.headers.get_all(&C0_BACKEND_HEADER).iter();
        let backend = backends.next().cloned();
        if backends.next().is_some() {
            return Err((
                StatusCode::BAD_REQUEST,
                "C0-Backend must appear at most once",
            ));
        }
        let replica_header = if parts.headers.contains_key(&C0_REPLICA_HEADER) {
            if parts.headers.contains_key(&C0_BUCKET_HEADER) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "Use either C0-Replica or C0-Bucket",
                ));
            }
            &C0_REPLICA_HEADER
        } else {
            &C0_BUCKET_HEADER
        };
        let replicas = ReplicaList::try_from_iter(
            parts.headers.get_all(replica_header).iter().map(|value| {
                let name = value
                    .to_str()
                    .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid replica header encoding"))?;
                ReplicaName::new(name).map_err(|msg| (StatusCode::BAD_REQUEST, msg))
            }),
        )?;
        Ok(Self {
            backend,
            replicas,
            config: parts.headers.remove(&C0_CONFIG_HEADER),
        })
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

#[derive(Debug)]
pub struct ChecksumHeader(pub Option<Checksum>);

impl<S> FromRequestParts<S> for ChecksumHeader
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let mut values = parts.headers.get_all(&C0_CHECKSUM_HEADER).iter();
        let Some(value) = values.next() else {
            return Ok(Self(None));
        };
        if values.next().is_some() {
            return Err((
                StatusCode::BAD_REQUEST,
                "C0-Checksum must appear at most once",
            ));
        }
        let value = value.to_str().map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                "Invalid C0-Checksum header encoding",
            )
        })?;
        let checksum = value
            .parse::<Checksum>()
            .map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;
        Ok(Self(Some(checksum)))
    }
}

#[instrument(level = "debug", skip(service, config))]
#[allow(clippy::too_many_lines)]
pub async fn fetch(
    State(service): State<CacheyService>,
    Path((kind, object)): Path<(ObjectKind, ObjectKey)>,
    method: axum::http::Method,
    ReadRange { byterange, exact }: ReadRange,
    ObjectSizeHeader(object_size): ObjectSizeHeader,
    ChecksumHeader(checksum): ChecksumHeader,
    BackendHeaders {
        backend,
        replicas,
        config,
    }: BackendHeaders,
) -> Response {
    let start = Instant::now();

    let replicas = match replicas {
        Some(replicas) => replicas,
        None => match ReplicaName::try_from(kind.clone()) {
            Ok(replica) => ReplicaList::from(replica),
            Err(message) => return (StatusCode::BAD_REQUEST, message).into_response(),
        },
    };

    debug!(%kind, ?object, ?replicas, ?byterange, "processing");

    let kind_metrics = service.kind_metrics(&kind);
    kind_metrics.fetch_request_start(&kind, &method);

    let egress_throughput = service.egress_throughput.clone();
    let request = FetchRequest {
        kind: kind.clone(),
        backend,
        object,
        replicas,
        byterange: byterange.clone(),
        object_size,
        checksum,
        exact,
        config,
    };

    let reserve_response = method != axum::http::Method::HEAD;
    let multi = match FetchPlan::new_with_metrics(&service, request, kind_metrics.clone()) {
        Err(err) => return error_response(&kind, &method, 0, &err),
        Ok(FetchPlan::Single(single)) => {
            let chunk = match single.execute(service, reserve_response).await {
                Ok(chunk) => chunk,
                Err(err) => return error_response(&kind, &method, 0, &err),
            };
            kind_metrics.first_chunk_latency(&kind, chunk.cached_at.is_some(), start.elapsed());
            let headers = chunk_response_headers(&chunk, &byterange);
            kind_metrics.fetch_request_success(&kind, &method);
            if method == axum::http::Method::HEAD {
                return partial_content_response(headers, axum::body::Body::empty());
            }
            // A single-chunk body lets hyper set END_STREAM on the final DATA frame instead of
            // sending a trailing empty HEADERS frame over HTTP/2.
            return partial_content_response(
                headers,
                axum::body::Body::new(SingleChunkBody::new(chunk.data, egress_throughput)),
            );
        }
        Ok(FetchPlan::Multi(multi)) => multi,
    };

    let concurrency = if method == axum::http::Method::HEAD {
        NonZeroUsize::MIN
    } else {
        const { NonZeroUsize::new(2).unwrap() }
    };

    let mut chunks = match multi.start(service, concurrency, reserve_response).await {
        Ok(chunks) => Box::pin(chunks),
        Err(err) => return error_response(&kind, &method, 0, &err),
    };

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
    kind_metrics.first_chunk_latency(&kind, first_chunk.cached_at.is_some(), start.elapsed());
    let headers = chunk_response_headers(&first_chunk, &byterange);

    if method == axum::http::Method::HEAD {
        kind_metrics.fetch_request_success(&kind, &method);
        return partial_content_response(headers, axum::body::Body::empty());
    }

    if first_chunk.range.end == byterange.end.min(first_chunk.object_size) {
        // Stop waiting for pages beyond EOF; shared cache fills can continue.
        drop(chunks);
        kind_metrics.fetch_request_success(&kind, &method);
        return partial_content_response(
            headers,
            axum::body::Body::new(SingleChunkBody::new(first_chunk.data, egress_throughput)),
        );
    }

    let body = StreamBody::new(async_stream::stream! {
        let mut trailers = HeaderMap::new();
        egress_throughput.lock().record(first_chunk.data.len());
        yield Ok(Frame::data(first_chunk.data));
        let mut chunk_idx = 1;
        while let Some(chunk) = chunks.next().await {
            match chunk {
                Ok(chunk) => {
                    trailers.append(C0_STATUS_HEADER, c0_status(&chunk));
                    let is_last_chunk = chunk.range.end == byterange.end.min(chunk.object_size);
                    if is_last_chunk {
                        drop(chunks);
                        kind_metrics.fetch_request_success(&kind, &method);
                        egress_throughput.lock().record(chunk.data.len());
                        yield Ok(Frame::data(chunk.data));
                        yield Ok(Frame::trailers(trailers));
                        break;
                    }
                    egress_throughput.lock().record(chunk.data.len());
                    yield Ok(Frame::data(chunk.data));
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

    partial_content_response(headers, axum::body::Body::new(body))
}

fn partial_content_response(headers: HeaderMap, body: axum::body::Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    *response.headers_mut() = headers;
    response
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

/// Builds an ASCII header value marked sensitive so `h2` encodes it as literal-never-indexed
/// instead of churning its 4 KiB HPACK dynamic table and evicting reusable headers such as
/// `Content-Type`.
fn unindexed_ascii_header(bytes: &[u8]) -> HeaderValue {
    let mut value = HeaderValue::from_bytes(bytes).expect("valid ASCII header value");
    value.set_sensitive(true);
    value
}

fn content_range_header(first_byte: u64, last_byte: u64, object_size: u64) -> HeaderValue {
    const MAX_LEN: usize =
        "bytes ".len() + u64::MAX_STR_LEN + 1 + u64::MAX_STR_LEN + 1 + u64::MAX_STR_LEN;
    let mut buf = ArrayString::<MAX_LEN>::new();
    let mut int = itoa::Buffer::new();
    buf.push_str("bytes ");
    buf.push_str(int.format(first_byte));
    buf.push('-');
    buf.push_str(int.format(last_byte));
    buf.push('/');
    buf.push_str(int.format(object_size));
    unindexed_ascii_header(buf.as_bytes())
}

fn unsatisfied_content_range_header(object_size: u64) -> HeaderValue {
    const MAX_LEN: usize = "bytes */".len() + u64::MAX_STR_LEN;
    let mut buf = ArrayString::<MAX_LEN>::new();
    let mut int = itoa::Buffer::new();
    buf.push_str("bytes */");
    buf.push_str(int.format(object_size));
    unindexed_ascii_header(buf.as_bytes())
}

fn last_modified_header(mtime: u32) -> HeaderValue {
    const IMF_FIXDATE_LEN: usize = "Thu, 01 Jan 1970 00:00:00 GMT".len();
    let mut buf = ArrayString::<IMF_FIXDATE_LEN>::new();
    let date =
        httpdate::HttpDate::from(SystemTime::UNIX_EPOCH + Duration::from_secs(u64::from(mtime)));
    write!(buf, "{date}").expect("IMF-fixdate is 29 ASCII bytes");
    unindexed_ascii_header(buf.as_bytes())
}

fn chunk_response_headers(chunk: &Chunk, byterange: &Range<u64>) -> HeaderMap {
    let mut headers = HeaderMap::with_capacity(5);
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
        content_range_header(first_byte, last_byte, object_size),
    );
    headers.insert(header::LAST_MODIFIED, last_modified_header(chunk.mtime));
    headers.insert(C0_STATUS_HEADER, c0_status(chunk));
    headers
}

fn c0_status(chunk: &Chunk) -> HeaderValue {
    const MAX_LEN: usize =
        u64::MAX_STR_LEN + 1 + u64::MAX_STR_LEN + 2 + ReplicaName::MAX_LEN + 2 + u32::MAX_STR_LEN;
    let mut buf = ArrayString::<MAX_LEN>::new();
    let mut int = itoa::Buffer::new();
    buf.push_str(int.format(chunk.range.start));
    buf.push('-');
    buf.push_str(int.format(chunk.range.end - 1));
    buf.push_str("; ");
    buf.push_str(&chunk.replica);
    buf.push_str("; ");
    buf.push_str(int.format(chunk.cached_at.map_or(0, NonZeroU32::get)));
    unindexed_ascii_header(buf.as_bytes())
}

pub async fn metrics(State(service): State<CacheyService>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        service.metrics_text(),
    )
}

pub async fn stats(State(service): State<CacheyService>) -> impl IntoResponse {
    const LOOKBACK: Duration = Duration::from_secs(10);
    Json(cachey_common::Stats {
        egress_throughput_10s_bps: service.egress_throughput_bps(LOOKBACK),
        ingress_throughput_10s_bps: service.ingress_throughput_bps(LOOKBACK),
        response_memory_utilization: service.response_admission.utilization(),
    })
}

#[cfg(feature = "mimalloc")]
pub async fn mimalloc_stats() -> Result<impl IntoResponse, (StatusCode, &'static str)> {
    let json = mimalloc::stats_json().ok_or((
        StatusCode::INTERNAL_SERVER_ERROR,
        "mimalloc::stats_json unavailable",
    ))?;
    Ok((
        [(header::CONTENT_TYPE, "application/json")],
        json.to_owned(),
    ))
}

#[cfg(not(feature = "mimalloc"))]
pub async fn mimalloc_stats() -> impl IntoResponse {
    (StatusCode::NOT_FOUND, "mimalloc not enabled")
}

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU32,
        ops::Range,
        time::{Duration, SystemTime},
    };

    #[cfg(feature = "prometheus")]
    use axum::http::Method;
    use axum::{
        extract::FromRequestParts,
        http::{HeaderValue, Request, StatusCode, header},
    };
    use bytes::Bytes;
    use rstest::rstest;

    #[cfg(feature = "prometheus")]
    use super::on_chunk_error;
    use super::{
        C0_CHECKSUM_HEADER, C0_EXACT_HEADER, C0_OBJECT_SIZE_HEADER, C0_STATUS_HEADER,
        ChecksumHeader, ObjectSizeHeader, ReadRange, chunk_response_headers,
        unsatisfied_content_range_header,
    };
    #[cfg(feature = "prometheus")]
    use crate::{object_store::DownloadError, service::ServiceError, types::ObjectKind};
    use crate::{
        service::{Chunk, MAX_OBJECT_SIZE, PAGE_SIZE, validate_checksum_request},
        types::{Checksum, ReplicaName},
    };

    #[tokio::test]
    async fn replica_headers_preserve_preference_and_reject_mixed_names() {
        for header in ["c0-replica", "c0-bucket"] {
            let request = Request::builder()
                .header(header, "b")
                .header(header, "a")
                .header(header, "b")
                .body(())
                .unwrap();
            let (mut parts, ()) = request.into_parts();
            let replicas = super::BackendHeaders::from_request_parts(&mut parts, &())
                .await
                .unwrap()
                .replicas
                .unwrap();
            assert_eq!(
                replicas.iter().map(AsRef::as_ref).collect::<Vec<&str>>(),
                ["b", "a"]
            );
        }
        let request = Request::builder()
            .header("c0-replica", "a")
            .header("c0-bucket", "b")
            .body(())
            .unwrap();
        let (mut parts, ()) = request.into_parts();
        let error = super::BackendHeaders::from_request_parts(&mut parts, &())
            .await
            .unwrap_err();
        assert_eq!(error.0, StatusCode::BAD_REQUEST);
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

    #[cfg(feature = "prometheus")]
    #[test]
    fn download_timeout_returns_gateway_timeout() {
        let recorder = crate::metrics::builder().build_recorder().unwrap();
        let handle = recorder.handle();
        let error = ServiceError::Download(DownloadError::Timeout {
            replica: ReplicaName::new("bucket").unwrap(),
            timeout: Duration::from_secs(5),
        });
        let kind = ObjectKind::new("timeout-error").unwrap();
        ::metrics::with_local_recorder(&recorder, || {
            for (chunk_idx, phase) in [(0, "init"), (1, "later")] {
                let (status, _) = on_chunk_error(&kind, &Method::GET, chunk_idx, &error);
                assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
                let snapshot = handle.render();
                assert!(snapshot.contains(&format!(
                    "cachey_fetch_requests_total{{kind=\"timeout-error\",method=\"GET\",status=\"failed:{phase}:timeout\"}} 1\n"
                )), "{snapshot}");
            }
        });
    }

    #[cfg(feature = "prometheus")]
    #[test]
    fn download_admission_and_backend_overload_return_service_unavailable() {
        let recorder = crate::metrics::builder().build_recorder().unwrap();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || {
            for error in [
                ServiceError::Download(DownloadError::AdmissionTimeout),
                ServiceError::Download(DownloadError::Overloaded("SlowDown".to_owned())),
                ServiceError::ResponseOverloaded,
            ] {
                let (status, _) = on_chunk_error(
                    &ObjectKind::new("overload-error").unwrap(),
                    &Method::GET,
                    0,
                    &error,
                );
                assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            }
            let (status, _) = on_chunk_error(
                &ObjectKind::new("overload-error").unwrap(),
                &Method::GET,
                0,
                &ServiceError::Download(DownloadError::AdmissionExhausted {
                    requested_bytes: 8,
                    limit_bytes: 4,
                }),
            );
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        });
        let snapshot = handle.render();
        assert!(snapshot.contains(
            "cachey_fetch_requests_total{kind=\"overload-error\",method=\"GET\",status=\"failed:init:overloaded\"} 2\n"
        ), "{snapshot}");
        assert!(snapshot.contains(
            "cachey_fetch_requests_total{kind=\"overload-error\",method=\"GET\",status=\"failed:init:admission_exhausted\"} 1\n"
        ), "{snapshot}");
        assert!(snapshot.contains(
            "cachey_fetch_requests_total{kind=\"overload-error\",method=\"GET\",status=\"failed:init:response_overloaded\"} 1\n"
        ), "{snapshot}");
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

    #[rstest]
    #[case::absent(&[], Ok(None))]
    #[case::valid(
        &[b"crc64nvme:ae8b14860a799888".as_slice()],
        Ok(Some(Checksum::Crc64Nvme(0xae8b_1486_0a79_9888)))
    )]
    #[case::malformed(&[b"bad".as_slice()], Err(StatusCode::BAD_REQUEST))]
    #[case::non_utf8(&[[0xffu8; 26].as_slice()], Err(StatusCode::BAD_REQUEST))]
    #[case::repeated(
        &[b"crc64nvme:0123456789abcdef".as_slice(), b"crc64nvme:0123456789abcdef".as_slice()],
        Err(StatusCode::BAD_REQUEST)
    )]
    #[tokio::test]
    async fn c0_checksum_header_extraction(
        #[case] headers: &[&[u8]],
        #[case] expected: Result<Option<Checksum>, StatusCode>,
    ) {
        let mut request = Request::builder().body(()).unwrap();
        for &raw in headers {
            request
                .headers_mut()
                .append(&C0_CHECKSUM_HEADER, HeaderValue::from_bytes(raw).unwrap());
        }
        let (mut parts, ()) = request.into_parts();
        let result = ChecksumHeader::from_request_parts(&mut parts, &())
            .await
            .map(|header| header.0)
            .map_err(|(status, _)| status);
        assert_eq!(result, expected);
    }

    #[rstest]
    #[case::unsized_range(0..20, None, false, true)]
    #[case::subrange_non_exact(5..15, Some(20), false, true)]
    #[case::exact_full_page(0..PAGE_SIZE, Some(PAGE_SIZE), true, true)]
    #[case::zero_size(0..20, Some(0), false, false)]
    #[case::oversized_header(0..20, Some(PAGE_SIZE + 1), false, false)]
    #[case::range_past_page(0..PAGE_SIZE + 1, None, false, false)]
    #[case::exact_subrange_end(0..10, Some(20), true, false)]
    #[case::exact_subrange_start(1..20, Some(20), true, false)]
    #[case::exact_unsized(0..20, None, true, false)]
    fn c0_checksum_request_constraints(
        #[case] range: Range<u64>,
        #[case] object_size: Option<u64>,
        #[case] exact: bool,
        #[case] valid: bool,
    ) {
        assert_eq!(
            validate_checksum_request(&range, object_size, exact).is_ok(),
            valid
        );
    }

    #[test]
    fn chunk_response_headers_format_standard_and_boundary_values() {
        let max_replica = "r".repeat(ReplicaName::MAX_LEN);
        for (replica, range, byterange, object_size, mtime, cached_at) in [
            ("bucket-a", 0..100, 0..100, 100, 0, None),
            (
                max_replica.as_str(),
                (u64::MAX - 10)..u64::MAX,
                (u64::MAX - 10)..u64::MAX,
                u64::MAX,
                u32::MAX,
                Some(NonZeroU32::MAX),
            ),
        ] {
            let chunk = Chunk {
                replica: ReplicaName::new(replica).unwrap(),
                mtime,
                data: Bytes::new(),
                range: range.clone(),
                object_size,
                cached_at,
            };
            let headers = chunk_response_headers(&chunk, &byterange);
            let last_byte = byterange.end.min(object_size) - 1;
            let expected_date = httpdate::fmt_http_date(
                SystemTime::UNIX_EPOCH + Duration::from_secs(u64::from(mtime)),
            );
            let expected_status = format!(
                "{}-{}; {replica}; {}",
                range.start,
                range.end - 1,
                cached_at.map_or(0, NonZeroU32::get)
            );
            assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
            assert_eq!(
                headers[header::CONTENT_LENGTH],
                (last_byte - range.start + 1).to_string().as_str()
            );
            assert_eq!(
                headers[header::CONTENT_RANGE],
                format!("bytes {}-{last_byte}/{object_size}", range.start).as_str()
            );
            assert_eq!(headers[header::LAST_MODIFIED], expected_date.as_str());
            assert_eq!(headers[&C0_STATUS_HEADER], expected_status.as_str());
            for (name, value) in &headers {
                let expected_sensitive = name == header::CONTENT_RANGE
                    || name == header::LAST_MODIFIED
                    || name == C0_STATUS_HEADER;
                assert_eq!(
                    value.is_sensitive(),
                    expected_sensitive,
                    "unexpected HPACK sensitivity for {name}"
                );
            }
            let unsatisfied = unsatisfied_content_range_header(object_size);
            assert_eq!(unsatisfied, format!("bytes */{object_size}").as_str());
            assert!(unsatisfied.is_sensitive());
        }
    }
}
