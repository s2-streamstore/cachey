#[cfg(feature = "server")]
use std::net::SocketAddr;
use std::{collections::HashMap, future::ready};

#[cfg(feature = "server")]
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use bytes::Bytes;
use bytesize::ByteSize;
use cachey::{
    cache::CacheConfig,
    object_store::{
        Backend, DownloadError, DownloadLimits, ObjectPiece, PrepareRequest, ReadRequest,
    },
    service::{CacheyService, Checksum, RegisteredBackend, ResponseLimits, ServiceConfig},
    types::ReplicaName,
};
use cachey_client::{
    CacheyClient, ClientConfig, ClientError, Digest, Endpoint, FetchHints, Priority, Profile,
    TlsMode,
};
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

#[derive(Debug)]
struct MemoryBackend {
    objects: HashMap<String, Bytes>,
}

impl Backend for MemoryBackend {
    type Config = ();
    type Replica = ();
    type Request = ();

    fn resolve_replica(&self, name: &ReplicaName) -> Option<()> {
        (name.as_ref() == "r0").then_some(())
    }

    fn prepare_request(&self, request: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
        if request.object.starts_with("bad-") {
            return Err("rejected by backend prepare_request");
        }
        Ok(())
    }

    fn read(
        &self,
        request: ReadRequest<'_, Self>,
    ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> + Send {
        if &**request.object == "too-large" {
            return ready(Err(DownloadError::ObjectTooLarge {
                object_size: cachey::service::PAGE_SIZE + 1,
                max_object_size: cachey::service::PAGE_SIZE,
            }));
        }
        let Some(data) = self.objects.get(&**request.object) else {
            return ready(Err(DownloadError::NoSuchKey));
        };
        let object_size = data.len() as u64;
        let end = request.range.end.min(object_size);
        if request.range.start >= end {
            return ready(Err(DownloadError::RangeNotSatisfied {
                requested: request.range.clone(),
                object_size: Some(object_size),
            }));
        }
        ready(Ok(ObjectPiece::new(
            1_700_000_000,
            data.slice(request.range.start as usize..end as usize),
            object_size,
        )))
    }
}

#[derive(Default)]
struct Xxh3Digest(Xxh3);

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

#[cfg(feature = "server")]
fn build_service(
    objects: HashMap<String, Bytes>,
    handle: axum_server::Handle<SocketAddr>,
) -> axum::Router {
    CacheyService::new(
        ServiceConfig {
            backends: vec![RegisteredBackend::new("mem", MemoryBackend { objects })],
            cache: CacheConfig {
                memory_size: ByteSize::mib(32),
                disk_cache: None,
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits::default(),
            response_limits: ResponseLimits::default(),
        },
        handle,
    )
    .unwrap()
    .into_router()
}

#[cfg(feature = "server")]
async fn spawn_tls_cachey_server(
    objects: HashMap<String, Bytes>,
) -> (Endpoint, axum_server::Handle<SocketAddr>) {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(["localhost".to_string(), "127.0.0.1".to_string()])
            .unwrap();
    let rustls_config = RustlsConfig::from_pem(
        cert.pem().into_bytes(),
        signing_key.serialize_pem().into_bytes(),
    )
    .await
    .unwrap();

    let handle = axum_server::Handle::new();
    let app = build_service(objects, handle.clone());

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std_listener.local_addr().unwrap();
    let server_handle = handle.clone();
    tokio::spawn(async move {
        axum_server::from_tcp(std_listener)
            .unwrap()
            .handle(server_handle)
            .acceptor(RustlsAcceptor::new(rustls_config))
            .serve(app.into_make_service())
            .await
            .unwrap();
    });

    (Endpoint::try_from(addr).unwrap(), handle)
}

#[cfg(feature = "server")]
fn spawn_plaintext_cachey_server(
    objects: HashMap<String, Bytes>,
) -> (Endpoint, axum_server::Handle<SocketAddr>) {
    let handle = axum_server::Handle::new();
    let app = build_service(objects, handle.clone());

    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std_listener.local_addr().unwrap();
    let server_handle = handle.clone();
    tokio::spawn(async move {
        axum_server::from_tcp(std_listener)
            .unwrap()
            .handle(server_handle)
            .serve(app.into_make_service())
            .await
            .unwrap();
    });

    (Endpoint::try_from(addr).unwrap(), handle)
}

async fn assert_error_statuses(client: &CacheyClient, profile: &Profile, len: u64, crc: Checksum) {
    let Checksum::Crc64Nvme(crc_val) = crc else {
        unreachable!("unexpected checksum algorithm");
    };
    let wrong_crc = FetchHints {
        object_size: Some(len),
        checksum: Some(Checksum::Crc64Nvme(crc_val ^ 1)),
        exact: false,
    };
    let unsized_wrong_crc = FetchHints {
        object_size: None,
        checksum: Some(Checksum::Crc64Nvme(crc_val ^ 1)),
        exact: false,
    };
    let sized = FetchHints {
        object_size: Some(len),
        ..FetchHints::default()
    };
    for (key, range, hints, expected) in [
        ("chunk-1", 0..16, wrong_crc, ClientError::Conflict),
        ("chunk-1", 0..16, unsized_wrong_crc, ClientError::Conflict),
        (
            "missing",
            0..16,
            FetchHints::default(),
            ClientError::NotFound,
        ),
        (
            "chunk-1",
            len..(len + 16),
            sized,
            ClientError::RangeNotSatisfiable,
        ),
    ] {
        let err = client.fetch(profile, key, range, hints).await.unwrap_err();
        assert_eq!(
            std::mem::discriminant(&err),
            std::mem::discriminant(&expected),
            "{key}: {err:?}"
        );
    }
    let err = client
        .fetch(profile, "bad-key", 0..16, FetchHints::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            ClientError::InvalidRequest(msg) if msg.contains("rejected by backend prepare_request")
        ),
        "{err:?}"
    );
    let err = client
        .fetch(profile, "too-large", 0..16, FetchHints::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            ClientError::UnprocessableEntity(msg) if msg.contains("exceeds")
        ),
        "{err:?}"
    );
}

#[cfg(feature = "server")]
#[tokio::test]
async fn cachey_client_end_to_end_over_tls_http2() {
    let payload = Bytes::from(vec![b'k'; 300 * 1024]);
    let crc = Checksum::Crc64Nvme(crc_turbo::checksum(
        crc_turbo::CrcAlgorithm::Crc64Nvme,
        &payload,
    ));
    let (endpoint, handle) =
        spawn_tls_cachey_server(HashMap::from([("chunk-1".to_owned(), payload.clone())])).await;

    let client = CacheyClient::from_static(
        ClientConfig {
            tls: TlsMode::InsecureSelfSigned,
            ..ClientConfig::default()
        },
        [endpoint],
    )
    .unwrap();

    let profile = Profile::new("chunks", ["r0"])
        .unwrap()
        .with_backend("mem")
        .unwrap()
        .with_priority(Priority::High);

    let hints = |checksum, exact| FetchHints {
        object_size: Some(payload.len() as u64),
        checksum,
        exact,
    };

    // Multi-frame fetch with whole-object C0-Checksum + client-side streaming Xxh3 verification.
    let len = payload.len() as u64;
    let digest = xxh3_64(&payload);
    let got = client
        .fetch_verified::<_, Xxh3Digest>(
            &profile,
            "chunk-1",
            0..len,
            &digest,
            hints(Some(crc), true),
        )
        .await
        .unwrap();
    assert_eq!(got, payload);
    assert_eq!(
        client
            .fetch(&profile, "chunk-1", 10..26, hints(Some(crc), false))
            .await
            .unwrap(),
        payload.slice(10..26)
    );

    // EOF-clipped fetch returns remaining bytes without object_size, while fetch_verified enforces
    // the exact requested length.
    let tail_range = (len - 32)..(len - 32 + 1024);
    let expected_tail = payload.slice(payload.len() - 32..);
    let tail_digest = xxh3_64(&expected_tail);
    assert_eq!(
        client
            .fetch(
                &profile,
                "chunk-1",
                tail_range.clone(),
                FetchHints::default()
            )
            .await
            .unwrap(),
        expected_tail
    );
    assert!(matches!(
        client
            .fetch_verified::<_, Xxh3Digest>(
                &profile,
                "chunk-1",
                tail_range,
                &tail_digest,
                FetchHints::default(),
            )
            .await,
        Err(ClientError::LengthMismatch {
            expected: 1024,
            actual: 32,
        })
    ));

    assert_error_statuses(&client, &profile, len, crc).await;
    handle.shutdown();
}

#[cfg(feature = "server")]
#[tokio::test]
async fn cachey_client_end_to_end_over_plaintext_h2c() {
    let payload = Bytes::from_static(b"hello-plaintext-h2c");
    let (endpoint, handle) =
        spawn_plaintext_cachey_server(HashMap::from([("plain-1".to_owned(), payload.clone())]));

    let client = CacheyClient::from_static(
        ClientConfig {
            tls: TlsMode::Plaintext,
            ..ClientConfig::default()
        },
        [endpoint],
    )
    .unwrap();
    let profile = Profile::new("plain", ["r0"])
        .unwrap()
        .with_backend("mem")
        .unwrap();
    let digest = xxh3_64(&payload);
    assert_eq!(
        client
            .fetch_verified::<_, Xxh3Digest>(
                &profile,
                "plain-1",
                0..payload.len() as u64,
                &digest,
                FetchHints::default(),
            )
            .await
            .unwrap(),
        payload
    );
    handle.shutdown();
}

#[cfg(all(feature = "server", feature = "prometheus"))]
#[tokio::test]
async fn ready_connections_gauge_tracks_multiple_clients_and_resets_on_drop() {
    let (endpoint, handle) = spawn_tls_cachey_server(HashMap::from([(
        "obj".to_owned(),
        Bytes::from_static(b"abc"),
    )]))
    .await;
    let mut prom = metrics_exporter_prometheus::PrometheusBuilder::new();
    for &(name, buckets) in cachey_client::HISTOGRAMS {
        prom = prom
            .set_buckets_for_metric(
                metrics_exporter_prometheus::Matcher::Full(name.to_owned()),
                buckets,
            )
            .unwrap();
    }
    let recorder = prom.build_recorder();
    let snapshot = recorder.handle();
    let cfg = ClientConfig {
        tls: TlsMode::InsecureSelfSigned,
        ..ClientConfig::default()
    };
    let (normal_profile, high_profile) = metrics::with_local_recorder(&recorder, || {
        (
            Profile::new("gauge-normal", ["r0"])
                .unwrap()
                .with_backend("mem")
                .unwrap(),
            Profile::new("gauge-high", ["r0"])
                .unwrap()
                .with_backend("mem")
                .unwrap()
                .with_priority(Priority::High),
        )
    });
    let clients: Vec<_> = (0..2)
        .map(|_| {
            metrics::with_local_recorder(&recorder, || {
                CacheyClient::from_static(cfg.clone(), [endpoint.clone()]).unwrap()
            })
        })
        .collect();
    for client in &clients {
        assert_eq!(
            client
                .fetch(&normal_profile, "obj", 0..3, FetchHints::default())
                .await
                .unwrap()
                .as_ref(),
            b"abc"
        );
        assert_eq!(
            client
                .fetch(&high_profile, "obj", 0..3, FetchHints::default())
                .await
                .unwrap()
                .as_ref(),
            b"abc"
        );
    }
    let rendered = snapshot.render();
    assert!(
        rendered.contains("# HELP cachey_client_fetch_success_latency_seconds "),
        "{rendered}"
    );
    assert!(
        rendered.contains("# HELP cachey_client_pool_ready_connections "),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"cachey_client_fetch_success_latency_seconds_bucket{kind="gauge-normal",le="0.00025"}"#
        ),
        "{rendered}"
    );
    let ready_gauge = |priority: &str| {
        let prefix = format!(r#"cachey_client_pool_ready_connections{{priority="{priority}"}}"#);
        snapshot
            .render()
            .lines()
            .find(|line| line.starts_with(&prefix))
            .map(str::to_owned)
    };
    assert_eq!(
        ready_gauge("normal").as_deref(),
        Some(r#"cachey_client_pool_ready_connections{priority="normal"} 2"#)
    );
    assert_eq!(
        ready_gauge("high").as_deref(),
        Some(r#"cachey_client_pool_ready_connections{priority="high"} 2"#)
    );
    drop(clients);
    assert_eq!(
        ready_gauge("normal").as_deref(),
        Some(r#"cachey_client_pool_ready_connections{priority="normal"} 0"#)
    );
    assert_eq!(
        ready_gauge("high").as_deref(),
        Some(r#"cachey_client_pool_ready_connections{priority="high"} 0"#)
    );
    handle.shutdown();
}

#[cfg(all(feature = "server", feature = "prometheus"))]
#[tokio::test]
async fn service_new_does_not_claim_global_metrics_recorder_before_builder_install() {
    let handle = axum_server::Handle::new();
    let service = CacheyService::new(
        ServiceConfig {
            backends: vec![RegisteredBackend::new(
                "mem",
                MemoryBackend {
                    objects: HashMap::new(),
                },
            )],
            cache: CacheConfig {
                memory_size: ByteSize::mib(32),
                disk_cache: None,
                ..CacheConfig::default()
            },
            download_limits: DownloadLimits::default(),
            response_limits: ResponseLimits::default(),
        },
        handle,
    )
    .unwrap();
    assert_eq!(service.metrics_text(), Bytes::new());

    cachey::metrics::builder()
        .with_histograms(cachey_client::HISTOGRAMS.iter().copied())
        .with_histogram_buckets("custom_embedder_latency_seconds", [0.0005, 0.005, 0.05])
        .install()
        .unwrap();

    metrics::histogram!("custom_embedder_latency_seconds").record(0.001);
    metrics::histogram!("cachey_client_fetch_success_latency_seconds", "kind" => "k")
        .record(0.0002);
    let rendered = String::from_utf8(service.metrics_text().to_vec()).unwrap();
    assert!(
        rendered.contains(r#"custom_embedder_latency_seconds_bucket{le="0.005"} 1"#),
        "{rendered}"
    );
    assert!(
        rendered.contains(
            r#"cachey_client_fetch_success_latency_seconds_bucket{kind="k",le="0.00025"} 1"#
        ),
        "{rendered}"
    );
}

#[tokio::test]
async fn embedded_cachey_service_and_custom_connector_end_to_end_over_duplex() {
    use std::convert::Infallible;

    use hyper::{server::conn::http2 as server_h2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};

    async fn call_router<S>(
        router: &mut S,
        req: http::Request<axum::body::Body>,
    ) -> Result<axum::response::Response, Infallible>
    where
        S: axum::ServiceExt<
                http::Request<axum::body::Body>,
                Response = axum::response::Response,
                Error = Infallible,
            >,
    {
        std::future::poll_fn(|cx| router.poll_ready(cx)).await?;
        router.call(req).await
    }

    let payload = Bytes::from(vec![b'z'; 128 * 1024]);
    let crc = Checksum::Crc64Nvme(crc_turbo::checksum(
        crc_turbo::CrcAlgorithm::Crc64Nvme,
        &payload,
    ));
    let router = CacheyService::from_config(ServiceConfig {
        backends: vec![RegisteredBackend::new(
            "mem",
            MemoryBackend {
                objects: HashMap::from([("chunk-1".to_owned(), payload.clone())]),
            },
        )],
        cache: CacheConfig {
            memory_size: ByteSize::mib(32),
            disk_cache: None,
            ttl: None,
            ..CacheConfig::default()
        },
        download_limits: DownloadLimits::default(),
        response_limits: ResponseLimits::default(),
    })
    .unwrap()
    .into_router();

    let ep: Endpoint = "cachey-0:4242".parse().unwrap();
    let client = CacheyClient::from_static_with_connector(
        ClientConfig {
            tls: TlsMode::Plaintext,
            ..ClientConfig::default()
        },
        [ep],
        move |_endpoint| {
            let router = router.clone();
            async move {
                let (client_io, server_io) = tokio::io::duplex(256 * 1024);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: http::Request<hyper::body::Incoming>| {
                        let mut router = router.clone();
                        async move { call_router(&mut router, req.map(axum::body::Body::new)).await }
                    });
                    let _ = server_h2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(server_io), svc)
                        .await;
                    Ok::<_, Infallible>(())
                });
                Ok(client_io)
            }
        },
    )
    .unwrap();

    let profile = Profile::new("chunks", ["r0"])
        .unwrap()
        .with_backend("mem")
        .unwrap()
        .with_priority(Priority::High);

    let len = payload.len() as u64;
    let digest = xxh3_64(&payload);
    let hints = FetchHints {
        object_size: Some(len),
        checksum: Some(crc),
        exact: false,
    };
    let got = client
        .fetch_verified::<_, Xxh3Digest>(&profile, "chunk-1", 0..len, &digest, hints)
        .await
        .unwrap();
    assert_eq!(got, payload);
    assert_eq!(
        client
            .fetch(&profile, "chunk-1", 10..42, hints)
            .await
            .unwrap(),
        payload.slice(10..42)
    );
    assert_error_statuses(&client, &profile, len, crc).await;
}
