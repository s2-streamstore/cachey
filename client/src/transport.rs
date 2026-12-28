use std::{
    fmt,
    io::{self, IoSlice},
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use cachey_common::MAX_CONCURRENT_STREAMS;
use http::uri::{Authority, Scheme};
use hyper::client::conn::http2 as hyper_h2;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls::{
    CertificateError, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
};
use rustls_pki_types::{CertificateDer, ServerName, UnixTime};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_rustls::TlsConnector;

use crate::{ConfigError, endpoints::Endpoint};

/// Largest HTTP/2 DATA payload Cachey may send per frame (`SETTINGS_MAX_FRAME_SIZE`).
///
/// With the 9-byte HTTP/2 frame header, a full `256 KiB - 9` frame totals `256 KiB` — an exact
/// multiple of rustls's 16 KiB max TLS record length (16 records) and 64 KiB write buffer limit
/// (4 batches) when not constrained by flow-control windows or backpressure.
const HTTP2_MAX_FRAME_SIZE: u32 = 256 * 1024 - 9;

/// Matches Cachey server's `MAX_CONCURRENT_STREAMS` so initial bursts on fresh connections are not
/// throttled to hyper's default of 100 before `SETTINGS` arrives.
pub(crate) const HTTP2_INITIAL_MAX_SEND_STREAMS: usize = MAX_CONCURRENT_STREAMS as usize;

/// HTTP/2 PING keepalive for idle or silently dropped Cachey server connections. Active
/// connections reset the timer on every received frame, and 20s stays above the default 5s
/// `/stats` cadence.
const HTTP2_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);
const HTTP2_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

const TCP_KEEPALIVE_TIME: Duration = Duration::from_secs(15);
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const TCP_KEEPALIVE_RETRIES: u32 = 3;
#[cfg(target_os = "linux")]
const TCP_USER_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> AsyncIo for T {}

type BoxIoFuture = Pin<Box<dyn Future<Output = io::Result<Box<dyn AsyncIo>>> + Send + 'static>>;
pub(crate) type CustomDialer = Arc<dyn Fn(Endpoint) -> BoxIoFuture + Send + Sync + 'static>;

#[derive(Clone)]
pub(crate) enum StreamDialer {
    Tcp,
    Custom(CustomDialer),
}

pub(crate) fn erase_connector<F, Fut, S>(connector: F) -> StreamDialer
where
    F: Fn(Endpoint) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = io::Result<S>> + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    StreamDialer::Custom(Arc::new(move |endpoint| {
        let fut = connector(endpoint);
        Box::pin(async move {
            let stream = fut.await?;
            Ok(Box::new(stream) as Box<dyn AsyncIo>)
        })
    }))
}

pub(crate) enum TransportStream {
    Tcp(TcpStream),
    TcpTls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Custom(Box<dyn AsyncIo>),
    CustomTls(Box<tokio_rustls::client::TlsStream<Box<dyn AsyncIo>>>),
}

impl AsyncRead for TransportStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::TcpTls(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Custom(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::CustomTls(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TransportStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::TcpTls(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Custom(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::CustomTls(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::TcpTls(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Custom(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::CustomTls(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::TcpTls(stream) => stream.is_write_vectored(),
            Self::Custom(stream) => stream.is_write_vectored(),
            Self::CustomTls(stream) => stream.is_write_vectored(),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::TcpTls(stream) => Pin::new(stream).poll_flush(cx),
            Self::Custom(stream) => Pin::new(stream).poll_flush(cx),
            Self::CustomTls(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::TcpTls(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Custom(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::CustomTls(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Connector {
    dialer: StreamDialer,
    tls: Option<TlsConnector>,
}

impl Connector {
    pub(crate) fn scheme(&self) -> Scheme {
        if self.tls.is_some() {
            Scheme::HTTPS
        } else {
            Scheme::HTTP
        }
    }

    fn default_port(&self) -> u16 {
        if self.tls.is_some() { 443 } else { 80 }
    }
}

pub(crate) type H2Sender = hyper_h2::SendRequest<EmptyBody>;
pub(crate) type H2Connection =
    hyper_h2::Connection<TokioIo<TransportStream>, EmptyBody, TokioExecutor>;

/// Transport security policy for connecting to Cachey servers.
#[derive(Debug, Default, Clone)]
#[non_exhaustive]
pub enum TlsMode {
    /// Standard TLS 1.3 certificate verification using system root certificates.
    #[default]
    Standard,
    /// Disables all server certificate verification (accepts any certificate, including expired
    /// or mismatched hosts — intended only for private in-VPC deployments using Cachey's
    /// `--tls-self`). Still requires TLS 1.3 and ALPN `h2`.
    InsecureSelfSigned,
    /// Caller-supplied `rustls::ClientConfig`. Must negotiate HTTP/2 (`alpn_protocols = [b"h2"]`);
    /// TLS protocol version settings follow the supplied config.
    Custom(Arc<rustls::ClientConfig>),
    /// Plaintext HTTP/2 prior-knowledge (`h2c`, `http://`, default port `80`) without TLS,
    /// matching Cachey server's default unencrypted listener.
    Plaintext,
}

/// Zero-sized empty request body for `GET` requests (`is_end_stream() == true` lets hyper skip
/// spawning a request-body pipe task).
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct EmptyBody;

impl http_body::Body for EmptyBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        true
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(0)
    }
}

pub(crate) fn fmt_hyper_error(err: &hyper::Error) -> impl fmt::Display + '_ {
    struct HyperDisplay<'a>(&'a hyper::Error);

    impl fmt::Display for HyperDisplay<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "{}", self.0)?;
            let mut source = std::error::Error::source(self.0);
            while let Some(cause) = source {
                write!(f, ": {cause}")?;
                source = cause.source();
            }
            Ok(())
        }
    }

    HyperDisplay(err)
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TransportError {
    #[error("connect to {0} timed out after {1:?}")]
    ConnectTimeout(Endpoint, Duration),
    #[error("request timed out after {0:?}")]
    RequestTimeout(Duration),
    #[error("connect to {0}: {1}")]
    Connect(Endpoint, std::io::Error),
    #[error("TLS handshake with {0}: {1}")]
    TlsHandshake(Endpoint, std::io::Error),
    #[error("TLS ALPN with {endpoint} negotiated {negotiated:?} instead of `h2`")]
    AlpnMismatch {
        endpoint: Endpoint,
        negotiated: Option<String>,
    },
    #[error("HTTP/2 handshake with {endpoint}: {}", fmt_hyper_error(err))]
    Http2Handshake {
        endpoint: Endpoint,
        err: hyper::Error,
    },
    #[error("shared dial aborted")]
    DialAborted,
    #[error("invalid request URI: {0}")]
    InvalidUri(http::uri::InvalidUri),
    #[error("HTTP/2 transport error: {}", fmt_hyper_error(.0))]
    Hyper(hyper::Error),
    #[error(transparent)]
    SharedDial(Arc<TransportError>),
}

impl TransportError {
    /// Whether this error indicates an unhealthy Cachey endpoint/connection (as opposed to a
    /// per-request timeout or per-stream HTTP/2 reset from an origin failure) and should
    /// immediately demote the endpoint until the next healthy `/stats` poll.
    #[must_use]
    pub fn should_demote_endpoint(&self) -> bool {
        match self {
            Self::ConnectTimeout(..)
            | Self::Connect(..)
            | Self::TlsHandshake(..)
            | Self::AlpnMismatch { .. }
            | Self::Http2Handshake { .. }
            | Self::DialAborted => true,
            Self::Hyper(err) => !is_per_stream_reset(err),
            Self::SharedDial(inner) => inner.should_demote_endpoint(),
            Self::InvalidUri(..) | Self::RequestTimeout(..) => false,
        }
    }
}

/// True for per-stream HTTP/2 resets (e.g. `INTERNAL_ERROR` / `CANCEL` from an origin failure on
/// a single object) that leave the underlying connection healthy. Excludes `REFUSED_STREAM`,
/// which indicates the server is refusing streams (draining or saturated) and should both
/// invalidate the slot and demote the endpoint if the same-endpoint retry is also refused.
pub(crate) fn is_per_stream_reset(err: &hyper::Error) -> bool {
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
        if let Some(h2_err) = cause.downcast_ref::<h2::Error>() {
            return h2_err.is_reset() && h2_err.reason() != Some(h2::Reason::REFUSED_STREAM);
        }
        source = cause.source();
    }
    false
}

pub(crate) fn is_retryable_h2_error(err: &hyper::Error, reused: bool) -> bool {
    // Hyper reports `canceled` when a pending-open H2 stream is aborted by graceful connection
    // close (e.g. remote `GOAWAY(NO_ERROR)`) before opening on the wire.
    if err.is_canceled() {
        return true;
    }
    let mut source = std::error::Error::source(err);
    while let Some(cause) = source {
        if let Some(h2_err) = cause.downcast_ref::<h2::Error>() {
            if h2_err.is_go_away()
                && h2_err.is_remote()
                && h2_err.reason() == Some(h2::Reason::NO_ERROR)
            {
                return true;
            }
            if h2_err.is_reset()
                && h2_err.is_remote()
                && h2_err.reason() == Some(h2::Reason::REFUSED_STREAM)
            {
                return true;
            }
        }
        if reused
            && let Some(io_err) = cause.downcast_ref::<std::io::Error>()
            && matches!(
                io_err.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::UnexpectedEof
            )
        {
            return true;
        }
        source = cause.source();
    }
    false
}

#[derive(Debug, Clone)]
pub(crate) struct EndpointTarget {
    pub(crate) endpoint: Endpoint,
    socket_addr: Option<SocketAddr>,
    pub(crate) authority: Authority,
    server_name: ServerName<'static>,
}

impl EndpointTarget {
    pub(crate) fn from_endpoint(endpoint: Endpoint) -> Self {
        let raw = endpoint.as_str();
        let authority = raw
            .parse::<Authority>()
            .expect("Endpoint validated as HTTP authority");
        let socket_addr = raw.parse::<SocketAddr>().ok();
        let host = authority.host().trim_matches(['[', ']']);
        let server_name =
            ServerName::try_from(host.to_owned()).expect("Endpoint validated as TLS ServerName");
        Self {
            endpoint,
            socket_addr,
            authority,
            server_name,
        }
    }
}

/// Accepts Cachey's self-signed TLS certificates (private in-VPC server-to-server traffic).
#[derive(Debug)]
struct NoVerifier(Vec<SignatureScheme>);

impl ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::ApplicationVerificationFailure,
        ))
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.clone()
    }
}

fn tls13_aws_lc_provider() -> rustls::crypto::CryptoProvider {
    use rustls::crypto::aws_lc_rs::{
        self,
        cipher_suite::{
            TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
        },
    };

    let mut provider = aws_lc_rs::default_provider();
    provider.cipher_suites = vec![
        TLS13_AES_128_GCM_SHA256,
        TLS13_AES_256_GCM_SHA384,
        TLS13_CHACHA20_POLY1305_SHA256,
    ];
    provider
}

/// Builds a shared connector (TLS 1.3 preferring `TLS13_AES_128_GCM_SHA256` with `h2` ALPN, or
/// plaintext `h2c`) over `dialer`.
pub(crate) fn build_connector(
    mode: TlsMode,
    dialer: StreamDialer,
) -> Result<Connector, ConfigError> {
    let config = match mode {
        TlsMode::Plaintext => {
            return Ok(Connector { dialer, tls: None });
        }
        TlsMode::Custom(config) => {
            if !config.alpn_protocols.iter().any(|proto| proto == b"h2") {
                return Err(ConfigError::MissingH2Alpn);
            }
            config
        }
        TlsMode::InsecureSelfSigned => {
            let provider = tls13_aws_lc_provider();
            let supported_schemes = provider
                .signature_verification_algorithms
                .supported_schemes();
            let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoVerifier(supported_schemes)))
                .with_no_client_auth();
            config.alpn_protocols = vec![b"h2".to_vec()];
            Arc::new(config)
        }
        TlsMode::Standard => {
            let native = rustls_native_certs::load_native_certs();
            let mut roots = RootCertStore::empty();
            let (added, _ignored) = roots.add_parsable_certificates(native.certs);
            if added == 0 {
                if let Some(err) = native.errors.into_iter().next() {
                    return Err(ConfigError::NativeCerts(err.to_string()));
                }
                return Err(ConfigError::NoRootCerts);
            }
            let provider = tls13_aws_lc_provider();
            let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .with_root_certificates(roots)
                .with_no_client_auth();
            config.alpn_protocols = vec![b"h2".to_vec()];
            Arc::new(config)
        }
    };
    Ok(Connector {
        dialer,
        tls: Some(TlsConnector::from(config)),
    })
}

pub(crate) fn h2_builder(
    initial_stream_window_size: u32,
    initial_connection_window_size: u32,
) -> hyper_h2::Builder<TokioExecutor> {
    let mut builder = hyper_h2::Builder::new(TokioExecutor::new());
    builder
        .timer(TokioTimer::new())
        .initial_stream_window_size(initial_stream_window_size)
        .initial_connection_window_size(initial_connection_window_size)
        .max_frame_size(HTTP2_MAX_FRAME_SIZE)
        .initial_max_send_streams(HTTP2_INITIAL_MAX_SEND_STREAMS)
        .keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(HTTP2_KEEP_ALIVE_TIMEOUT)
        .keep_alive_while_idle(true);
    builder
}

fn configure_tcp_socket(tcp: &TcpStream) {
    if let Err(err) = tcp.set_nodelay(true) {
        tracing::warn!(%err, "failed to set TCP_NODELAY");
    }
    let sock = socket2::SockRef::from(tcp);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(TCP_KEEPALIVE_TIME)
        .with_interval(TCP_KEEPALIVE_INTERVAL)
        .with_retries(TCP_KEEPALIVE_RETRIES);
    if let Err(err) = sock.set_tcp_keepalive(&keepalive) {
        tracing::warn!(%err, "failed to set TCP keepalive");
    }
    #[cfg(target_os = "linux")]
    if let Err(err) = sock.set_tcp_user_timeout(Some(TCP_USER_TIMEOUT)) {
        tracing::warn!(%err, "failed to set TCP_USER_TIMEOUT");
    }
}

async fn tls_handshake<IO: AsyncRead + AsyncWrite + Unpin>(
    target: &EndpointTarget,
    tls: &TlsConnector,
    io: IO,
) -> Result<tokio_rustls::client::TlsStream<IO>, TransportError> {
    let tls_stream = tls
        .connect(target.server_name.clone(), io)
        .await
        .map_err(|err| TransportError::TlsHandshake(target.endpoint.clone(), err))?;

    if tls_stream.get_ref().1.alpn_protocol() != Some(b"h2".as_slice()) {
        let negotiated = tls_stream
            .get_ref()
            .1
            .alpn_protocol()
            .map(|proto| String::from_utf8_lossy(proto).into_owned());
        return Err(TransportError::AlpnMismatch {
            endpoint: target.endpoint.clone(),
            negotiated,
        });
    }
    Ok(tls_stream)
}

pub(crate) async fn dial_h2_connection(
    target: &EndpointTarget,
    connector: &Connector,
    h2_builder: &hyper_h2::Builder<TokioExecutor>,
) -> Result<(H2Sender, H2Connection), TransportError> {
    let stream = match &connector.dialer {
        StreamDialer::Tcp => {
            let default_port = connector.default_port();
            let tcp = if let Some(addr) = target.socket_addr {
                TcpStream::connect(addr).await
            } else {
                let host = target.authority.host().trim_matches(['[', ']']);
                let port = target.authority.port_u16().unwrap_or(default_port);
                TcpStream::connect((host, port)).await
            }
            .map_err(|err| TransportError::Connect(target.endpoint.clone(), err))?;

            configure_tcp_socket(&tcp);

            match &connector.tls {
                None => TransportStream::Tcp(tcp),
                Some(tls) => {
                    let tls_stream = tls_handshake(target, tls, tcp).await?;
                    TransportStream::TcpTls(Box::new(tls_stream))
                }
            }
        }
        StreamDialer::Custom(dial) => {
            let io = dial(target.endpoint.clone())
                .await
                .map_err(|err| TransportError::Connect(target.endpoint.clone(), err))?;

            match &connector.tls {
                None => TransportStream::Custom(io),
                Some(tls) => {
                    let tls_stream = tls_handshake(target, tls, io).await?;
                    TransportStream::CustomTls(Box::new(tls_stream))
                }
            }
        }
    };

    h2_builder
        .handshake(TokioIo::new(stream))
        .await
        .map_err(|err| TransportError::Http2Handshake {
            endpoint: target.endpoint.clone(),
            err,
        })
}
