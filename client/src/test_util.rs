use std::{
    collections::VecDeque,
    convert::Infallible,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use bytes::Bytes;
use cachey_common::Priority;
use http::{Request, Response, StatusCode};
use http_body::Frame;
use http_body_util::Full;
use hyper::{server::conn::http2 as server_h2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::ServerConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_util::task::AbortOnDropHandle;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

use crate::{CacheyClient, ClientConfig, Digest, Endpoint, TlsMode};

#[derive(Default)]
pub(crate) struct Xxh3Digest(Xxh3);

impl Digest for Xxh3Digest {
    type Output = u64;

    fn update(&mut self, data: &[u8]) {
        self.0.update(data);
    }

    fn finalize(self) -> u64 {
        self.0.digest()
    }

    fn oneshot(data: &[u8]) -> u64 {
        xxh3_64(data)
    }
}

pub(crate) struct ChunkedBody(VecDeque<Bytes>);

impl ChunkedBody {
    pub(crate) fn new(chunks: impl IntoIterator<Item = Bytes>) -> Self {
        Self(chunks.into_iter().collect())
    }
}

impl http_body::Body for ChunkedBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(self.0.pop_front().map(|b| Ok(Frame::data(b))))
    }
}

pub(crate) fn full_resp(status: StatusCode, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(body.into()))
        .unwrap()
}

pub(crate) fn partial_resp(body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    let body = body.into();
    let len = body.len() as u64;
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(
            http::header::CONTENT_RANGE,
            format!("bytes 0-{}/{len}", len.saturating_sub(1)),
        )
        .body(Full::new(body))
        .unwrap()
}

pub(crate) fn test_tls_acceptor() -> (TlsAcceptor, CertificateDer<'static>) {
    let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed([
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ])
    .unwrap();
    let cert_der = CertificateDer::from_pem_slice(cert.pem().as_bytes()).unwrap();
    let key_der = PrivateKeyDer::from_pem_slice(signing_key.serialize_pem().as_bytes()).unwrap();
    let mut cfg = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert_der.clone()], key_der)
    .unwrap();
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    (TlsAcceptor::from(Arc::new(cfg)), cert_der)
}

pub(crate) struct TestH2Server {
    pub(crate) endpoint: Endpoint,
    pub(crate) cert_der: CertificateDer<'static>,
    pub(crate) accepted: Arc<AtomicUsize>,
    _task: AbortOnDropHandle<()>,
}

pub(crate) async fn spawn_h2_on<B, F, Fut>(bind_addr: &str, handler: F) -> TestH2Server
where
    B: http_body::Body<Data = Bytes, Error = Infallible> + Send + 'static,
    F: Fn(Request<hyper::body::Incoming>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<B>> + Send + 'static,
{
    let (acceptor, cert_der) = test_tls_acceptor();
    let listener = TcpListener::bind(bind_addr).await.unwrap();
    let endpoint = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(handler);
    let task = tokio::spawn({
        let accepted = Arc::clone(&accepted);
        async move {
            while let Ok((tcp, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                let acceptor = acceptor.clone();
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let svc = service_fn(move |req| {
                        let handler = Arc::clone(&handler);
                        async move { Ok::<_, Infallible>(handler(req).await) }
                    });
                    let _ = server_h2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(tls), svc)
                        .await;
                });
            }
        }
    });
    TestH2Server {
        endpoint,
        cert_der,
        accepted,
        _task: AbortOnDropHandle::new(task),
    }
}

pub(crate) async fn spawn_h2<F, Fut>(handler: F) -> TestH2Server
where
    F: Fn(Request<hyper::body::Incoming>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<Full<Bytes>>> + Send + 'static,
{
    spawn_h2_on("127.0.0.1:0", handler).await
}

pub(crate) async fn spawn_h2c<F, Fut>(handler: F) -> TestH2Server
where
    F: Fn(Request<hyper::body::Incoming>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<Full<Bytes>>> + Send + 'static,
{
    let (_, cert_der) = test_tls_acceptor();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Endpoint::try_from(listener.local_addr().unwrap()).unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(handler);
    let task = tokio::spawn({
        let accepted = Arc::clone(&accepted);
        async move {
            while let Ok((tcp, _)) = listener.accept().await {
                accepted.fetch_add(1, Ordering::SeqCst);
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let handler = Arc::clone(&handler);
                        async move { Ok::<_, Infallible>(handler(req).await) }
                    });
                    let _ = server_h2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(tcp), svc)
                        .await;
                });
            }
        }
    });
    TestH2Server {
        endpoint,
        cert_der,
        accepted,
        _task: AbortOnDropHandle::new(task),
    }
}

pub(crate) fn test_client(endpoints: impl IntoIterator<Item = Endpoint>) -> CacheyClient {
    CacheyClient::from_static_without_monitor(
        ClientConfig {
            tls: TlsMode::InsecureSelfSigned,
            ..ClientConfig::default()
        },
        endpoints,
    )
    .unwrap()
}

pub(crate) fn find_primary_key(
    client: &CacheyClient,
    kind: &str,
    target: &Endpoint,
    priority: Priority,
) -> String {
    (0..1000)
        .map(|i| format!("key-{i}"))
        .find(|k| {
            client
                .endpoint_loads
                .select_endpoint(&client.current_endpoints(), kind, k, None, priority)
                .as_ref()
                == Some(target)
        })
        .expect("found key hashing to target endpoint")
}
