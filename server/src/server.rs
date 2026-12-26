use std::{
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use axum_server::{
    accept::{TcpConfigAcceptor, TcpKeepaliveConfig, TcpSocketConfig},
    tls_rustls::{RustlsAcceptor, RustlsConfig},
};
use bytesize::ByteSize;
use cachey_common::MAX_CONCURRENT_STREAMS;
use clap::{Args as ArgGroup, Parser};
use tracing::{debug, info, warn};

use crate::{
    cache::{CacheConfig, DEFAULT_HIGH_PRIORITY_MEMORY_PERCENT, DiskCacheConfig, DiskCapacity},
    object_store::DownloadLimits,
    service::{CacheyService, DEFAULT_BACKEND, RegisteredBackend, ResponseLimits, ServiceConfig},
    types::DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT,
};

#[derive(ArgGroup, Debug)]
#[expect(
    clippy::struct_field_names,
    reason = "clap derives --disk-* CLI flags from field names"
)]
struct DiskCacheGroup {
    /// Directory for ephemeral disk cache storage (cleared automatically on exit)
    #[arg(long)]
    disk_path: Option<PathBuf>,

    /// Maximum disk cache capacity as a percentage of available space or byte size (e.g., "80%",
    /// "100GiB") [default: 80%]
    #[arg(long, requires = "disk_path")]
    disk_capacity: Option<DiskCapacity>,

    /// Maximum memory for the in-RAM disk cache index, separate from --memory (e.g., "256MiB")
    /// [default: 4% of --memory]
    #[arg(long, value_parser = parse_bytes, requires = "disk_path")]
    disk_index_memory: Option<ByteSize>,
}

#[derive(ArgGroup, Debug, Clone)]
#[allow(clippy::struct_field_names)]
struct TlsConfig {
    /// Use a self-signed certificate for TLS
    #[arg(long, conflicts_with_all = ["tls_cert", "tls_key"])]
    tls_self: bool,

    /// Path to the TLS certificate file (e.g., cert.pem)
    /// Must be used together with --tls-key
    #[arg(long, requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// Path to the private key file (e.g., key.pem)
    /// Must be used together with --tls-cert
    #[arg(long, requires = "tls_cert")]
    tls_key: Option<PathBuf>,
}

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Maximum memory to use for cache (e.g., "512MiB", "2GB", "1.5GiB")
    #[arg(long, value_parser = parse_bytes, default_value = "4GiB")]
    memory: ByteSize,

    /// Percentage of cache memory partitioned for high-priority backends when both priority
    /// classes are registered (1-99).
    #[arg(
        long,
        default_value_t = DEFAULT_HIGH_PRIORITY_MEMORY_PERCENT,
        value_parser = clap::value_parser!(u8).range(1..=99)
    )]
    high_priority_memory_percent: u8,

    /// Disk cache configuration
    #[command(flatten)]
    disk_cache: DiskCacheGroup,

    /// Maximum retention time for cached entries (e.g., "24h", "1d", "30m", "90s"; minimum 1s),
    /// disabled by default
    #[arg(long, value_parser = parse_ttl)]
    ttl: Option<Duration>,

    /// Maximum time for a download's copies to one replica, from first admission through body
    /// validation, in milliseconds.
    #[arg(long, default_value = "5000", value_parser = clap::value_parser!(u64).range(1..))]
    replica_timeout_ms: u64,

    /// Maximum download time including fallback, in milliseconds.
    #[arg(long, default_value = "10000", value_parser = clap::value_parser!(u64).range(1..))]
    download_timeout_ms: u64,

    /// Hedge allowance per successful download, as a percentage (0 disables early hedging).
    #[arg(long, default_value = "5", value_parser = clap::value_parser!(u8).range(0..=100))]
    hedge_budget_percent: u8,

    /// Body memory reserved by active downloads, separate from the cache.
    #[arg(long, value_parser = parse_bytes, default_value = "1GiB")]
    max_download_memory: ByteSize,

    /// Body memory reserved by active HTTP responses, separate from the cache
    /// [default: same as --max-download-memory]
    #[arg(long, value_parser = parse_bytes)]
    max_response_memory: Option<ByteSize>,

    /// Percentage of download and response admission capacity reserved for high-priority
    /// backends when both priority classes are registered (0-99).
    #[arg(
        long,
        default_value_t = DEFAULT_HIGH_PRIORITY_RESERVE_PERCENT,
        value_parser = clap::value_parser!(u8).range(0..=99)
    )]
    high_priority_reserve_percent: u8,

    /// TLS configuration (defaults to plain HTTP if not specified).
    #[command(flatten)]
    tls: TlsConfig,

    /// Port to listen on [default: 443 if HTTPS configured, otherwise 80 for HTTP]
    #[arg(long)]
    port: Option<u16>,
}

fn parse_bytes(s: &str) -> Result<ByteSize, String> {
    s.parse::<ByteSize>().map_err(|e| {
        format!("Invalid memory size: {e}. Use formats like '512MiB', '2GB', '1.5GiB'")
    })
}

fn parse_ttl(s: &str) -> Result<Duration, String> {
    const UNITS: [(&str, u64); 5] = [
        ("ms", 1),
        ("s", 1_000),
        ("m", 60 * 1_000),
        ("h", 60 * 60 * 1_000),
        ("d", 24 * 60 * 60 * 1_000),
    ];
    const USAGE: &str = "Use formats like '24h', '1d', '30m', '90s', '1500ms'";

    let trimmed = s.trim();
    let (digits, unit_ms) = UNITS
        .iter()
        .find_map(|(suffix, unit_ms)| {
            trimmed
                .strip_suffix(suffix)
                .filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
                .map(|d| (d, *unit_ms))
        })
        .ok_or_else(|| format!("Invalid TTL '{s}'. {USAGE}"))?;
    let total_ms = digits
        .parse::<u64>()
        .ok()
        .and_then(|v| v.checked_mul(unit_ms))
        .ok_or_else(|| format!("Invalid TTL '{s}': duration overflow"))?;
    let ttl = Duration::from_millis(total_ms);
    crate::cache::validate_ttl(ttl).map_err(|err| format!("Invalid TTL '{s}': {err}"))?;
    Ok(ttl)
}

fn ensure_rustls_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

/// Applies Cachey's default mimalloc tuning without overriding explicit `MIMALLOC_*`
/// environment variables or options already set via `mimalloc::option_set`.
///
/// - `arena_purge_mult = 1`: purges freed arena slices on `purge_delay` (1 s by default rather than
///   mimalloc's 4 s default) so evicted 16 MiB cache pages and burst buffers return to the OS
///   promptly while reusing hot slices under steady-state churn.
/// - `allow_thp = 1`: keeps Linux THP enabled for large mappings while lowering the minimum arena
///   purge size from 2 MiB to the OS page size so smaller exact-range entries and slabs can be
///   purged without waiting to coalesce to 2 MiB.
///
/// Operators can override these defaults at runtime via `MIMALLOC_ARENA_PURGE_MULT`,
/// `MIMALLOC_PURGE_DELAY`, `MIMALLOC_ALLOW_THP`, or `MIMALLOC_ARENA_PURGE_MIN_SIZE`.
#[cfg(feature = "mimalloc")]
pub fn configure_mimalloc_defaults() {
    #[expect(
        unsafe_code,
        reason = "mi_option_set_default only sets defaults when options were not explicitly initialized"
    )]
    unsafe {
        mimalloc::sys::mi_option_set_default(mimalloc::sys::mi_option_arena_purge_mult, 1);
        mimalloc::sys::mi_option_set_default(mimalloc::sys::mi_option_allow_thp, 1);
    }
}

/// Register the default AWS SDK client as `s3` and serve it alongside any additional storage
/// clients. `C0-Backend` selects the client used for a cache fill. Use [`crate::metrics::builder`]
/// before calling `run` if you need custom histogram buckets for backend metrics.
///
/// To customize the `s3` backend, share one [`aws_sdk_s3::Client`] across multiple backend
/// registrations, or omit AWS S3 altogether, use [`run_with_backends`].
///
/// Idempotently installs `rustls`'s `aws-lc-rs` process-wide default
/// [`rustls::crypto::CryptoProvider`] if none is installed yet. Callers constructing TLS or AWS
/// clients before invoking `run` (or using [`CacheyService`] directly) should install a provider
/// beforehand.
///
/// ```no_run
/// use cachey::{server, service::RegisteredBackend};
///
/// async fn serve(r2: aws_sdk_s3::Client) -> eyre::Result<()> {
///     cachey::metrics::builder()
///         .with_histogram_buckets("r2_operation_duration_seconds", [0.001, 0.01, 0.1, 1.0])
///         .install()?;
///     let backend = RegisteredBackend::new("r2", r2);
///     server::run([backend]).await
/// }
/// ```
pub async fn run(backends: impl IntoIterator<Item = RegisteredBackend>) -> eyre::Result<()> {
    let args = Args::parse();
    ensure_rustls_crypto_provider();
    let aws_config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let s3 = RegisteredBackend::new(DEFAULT_BACKEND, aws_sdk_s3::Client::new(&aws_config));
    run_with_args(args, std::iter::once(s3).chain(backends)).await
}

/// Parse server CLI flags and serve exactly the provided storage backends.
///
/// Unlike [`run`], this does not load AWS configuration or automatically register an `s3` backend,
/// allowing callers to customize `s3`, share one [`aws_sdk_s3::Client`] across multiple backend
/// registrations, or omit AWS S3 altogether. Include a backend named `"s3"` if requests omitting
/// `C0-Backend` should be served.
///
/// Like [`run`], this idempotently installs `aws-lc-rs` as the process-wide default
/// [`rustls::crypto::CryptoProvider`] if unset; construct any custom TLS/AWS clients after
/// installing a provider if they depend on the process default before `run_with_backends` runs.
///
/// ```no_run
/// use cachey::{
///     server,
///     service::{CacheTier, Priority, RegisteredBackend},
/// };
///
/// async fn serve(s3_client: aws_sdk_s3::Client) -> eyre::Result<()> {
///     let standard = RegisteredBackend::new("s3", s3_client.clone());
///     let express = RegisteredBackend::new("s3_express", s3_client)
///         .with_cache_tier(CacheTier::MemoryOnly)
///         .with_priority(Priority::High);
///     server::run_with_backends([standard, express]).await
/// }
/// ```
pub async fn run_with_backends(
    backends: impl IntoIterator<Item = RegisteredBackend>,
) -> eyre::Result<()> {
    let args = Args::parse();
    run_with_args(args, backends).await
}

fn build_service_config(
    args: &Args,
    backends: impl IntoIterator<Item = RegisteredBackend>,
) -> ServiceConfig {
    let disk_cache = args
        .disk_cache
        .disk_path
        .as_ref()
        .map(|path| DiskCacheConfig {
            path: path.clone(),
            capacity: args.disk_cache.disk_capacity.unwrap_or_default(),
            index_memory: args.disk_cache.disk_index_memory,
        });

    ServiceConfig {
        backends: backends.into_iter().collect(),
        cache: CacheConfig {
            memory_size: args.memory,
            high_priority_memory_percent: args.high_priority_memory_percent,
            disk_cache,
            ttl: args.ttl,
        },
        download_limits: DownloadLimits {
            replica_timeout: Duration::from_millis(args.replica_timeout_ms),
            download_timeout: Duration::from_millis(args.download_timeout_ms),
            hedge_budget_percent: args.hedge_budget_percent,
            max_inflight_bytes: args.max_download_memory.as_u64(),
            high_priority_reserve_percent: args.high_priority_reserve_percent,
            ..DownloadLimits::default()
        },
        response_limits: ResponseLimits {
            max_inflight_bytes: args
                .max_response_memory
                .unwrap_or(args.max_download_memory)
                .as_u64(),
            high_priority_reserve_percent: args.high_priority_reserve_percent,
            ..ResponseLimits::default()
        },
    }
}

async fn run_with_args(
    args: Args,
    backends: impl IntoIterator<Item = RegisteredBackend>,
) -> eyre::Result<()> {
    #[cfg(feature = "mimalloc")]
    configure_mimalloc_defaults();
    ensure_rustls_crypto_provider();
    let service_config = build_service_config(&args, backends);
    if service_config.cache.disk_cache.is_none() {
        info!("disk cache disabled");
    }

    info!(
        cache = ?service_config.cache,
        limits = ?service_config.download_limits,
        response_limits = ?service_config.response_limits,
        backends = ?service_config.backends.iter().map(|backend| &backend.name).collect::<Vec<_>>(),
        "server configuration"
    );

    let rustls_config = match (args.tls.tls_self, args.tls.tls_cert, args.tls.tls_key) {
        (false, Some(cert_path), Some(key_path)) => {
            info!(?cert_path, "using provided TLS certificate");
            Some(RustlsConfig::from_pem_file(cert_path, key_path).await?)
        }
        (true, None, None) => {
            info!("using self-signed TLS certificate, clients will need to use --insecure");
            let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed([
                "localhost".to_string(),
                "127.0.0.1".to_string(),
                "::1".to_string(),
            ])?;
            Some(
                RustlsConfig::from_pem(
                    cert.pem().into_bytes(),
                    signing_key.serialize_pem().into_bytes(),
                )
                .await?,
            )
        }
        (false, None, None) => None,
        _ => {
            // This shouldn't happen due to clap validation...
            return Err(eyre::eyre!("Invalid TLS configuration"));
        }
    };

    let port = args
        .port
        .unwrap_or(if rustls_config.is_some() { 443 } else { 80 });
    let addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));

    let server_handle = axum_server::Handle::new();
    let service = CacheyService::new(service_config, server_handle.clone())?;
    crate::metrics::ensure_installed();
    let app = service.into_router();

    tokio::spawn(shutdown_signal(server_handle.clone()));
    let server = http_server(addr).handle(server_handle);
    let tcp_acceptor = TcpConfigAcceptor::new(tcp_socket_config());
    let make_service = app.into_make_service();
    if let Some(rustls_config) = rustls_config {
        info!(%addr, "starting https server");
        server
            .acceptor(RustlsAcceptor::new(rustls_config).acceptor(tcp_acceptor))
            .serve(make_service)
            .await?;
    } else {
        info!(%addr, "starting plain http server");
        server.acceptor(tcp_acceptor).serve(make_service).await?;
    }

    Ok(())
}

fn http_server(addr: SocketAddr) -> axum_server::Server<SocketAddr> {
    let mut server = axum_server::bind(addr).accept_error_handler(on_accept_error);
    // Clients share a connection per pod. Cancelled prefetches still in the accept queue
    // count separately from active streams. Allow one full batch so cancelling a read
    // doesn't close the connection for unrelated requests.
    server
        .http_builder()
        .http2()
        .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
        .max_pending_accept_reset_streams(MAX_CONCURRENT_STREAMS as usize);
    server
}

fn on_accept_error(remote_addr: Option<&SocketAddr>, error: &std::io::Error) {
    if let Some(remote_addr) = remote_addr {
        // Health checks and scanners make failed TLS handshakes routine.
        debug!(%remote_addr, %error, "connection setup failed");
    } else {
        warn!(%error, "failed to accept connection");
    }
}

fn tcp_socket_config() -> TcpSocketConfig {
    TcpSocketConfig::new()
        // Nagle can hold the small frame that ends an HTTP/2 response until the client's delayed
        // ACK, which adds 40ms or more to the request.
        .nodelay(true)
        // Nothing else closes an idle connection whose client vanished without closing it, such as
        // when its host dies or a NAT drops the flow, so it would hold a task and file descriptor.
        .keepalive(
            TcpKeepaliveConfig::new()
                .time(Duration::from_secs(60))
                .interval(Duration::from_secs(10))
                .retries(3),
        )
}

async fn shutdown_signal(handle: axum_server::Handle<SocketAddr>) {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.expect("ctrl-c");
    };

    #[cfg(unix)]
    let term = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let term = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {
            info!("received Ctrl+C, starting graceful shutdown");
        },
        () = term => {
            info!("received SIGTERM, starting graceful shutdown");
        },
    }

    handle.graceful_shutdown(Some(Duration::from_secs(30)));
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, path::PathBuf, time::Duration};

    use bytesize::ByteSize;
    use cachey_common::MAX_CONCURRENT_STREAMS;
    use clap::Parser;
    use rstest::rstest;

    use super::{Args, build_service_config, ensure_rustls_crypto_provider, http_server};
    use crate::{
        cache::{DEFAULT_DISK_CAPACITY_PERCENT, DiskCapacity},
        object_store::{Backend, DownloadError, ObjectPiece, PrepareRequest, ReadRequest},
        service::RegisteredBackend,
        types::ReplicaName,
    };

    #[derive(Debug, Clone)]
    struct DummyBackend;

    impl Backend for DummyBackend {
        type Replica = ();
        type Config = ();
        type Request = ();

        fn resolve_replica(&self, _name: &ReplicaName) -> Option<Self::Replica> {
            Some(())
        }

        fn prepare_request(&self, _: PrepareRequest<'_, Self>) -> Result<(), &'static str> {
            Ok(())
        }

        fn read(
            &self,
            _request: ReadRequest<'_, Self>,
        ) -> impl Future<Output = Result<ObjectPiece, DownloadError>> {
            std::future::ready(Err(DownloadError::NoSuchKey))
        }
    }

    #[rstest]
    #[case::disk_capacity_without_path(&["server", "--disk-capacity", "100GiB"])]
    #[case::disk_capacity_percent_without_path(&["server", "--disk-capacity", "50%"])]
    #[case::disk_capacity_zero_percent(&["server", "--disk-path", "/cache", "--disk-capacity", "0%"])]
    #[case::disk_capacity_hundred_percent(&["server", "--disk-path", "/cache", "--disk-capacity", "100%"])]
    #[case::disk_capacity_bad_percent(&["server", "--disk-path", "/cache", "--disk-capacity", "abc%"])]
    #[case::disk_index_memory_without_path(&["server", "--disk-index-memory", "256MiB"])]
    fn cli_rejects_invalid_disk_flags(#[case] argv: &[&str]) {
        assert!(Args::try_parse_from(argv).is_err());
    }

    #[rstest]
    #[case::default_percent(
        &["server", "--disk-path", "/var/cache/cachey"],
        DiskCapacity::Percent(DEFAULT_DISK_CAPACITY_PERCENT),
        None
    )]
    #[case::explicit_percent(
        &["server", "--disk-path", "/var/cache/cachey", "--disk-capacity", "50%"],
        DiskCapacity::Percent(50),
        None
    )]
    #[case::explicit_bytes(
        &[
            "server",
            "--disk-path",
            "/var/cache/cachey",
            "--disk-capacity",
            "500GiB",
            "--disk-index-memory",
            "256MiB",
        ],
        DiskCapacity::Bytes(ByteSize::gib(500)),
        Some(ByteSize::mib(256))
    )]
    fn cli_parses_disk_flags_and_preserves_explicit_backends(
        #[case] argv: &[&str],
        #[case] expected_capacity: DiskCapacity,
        #[case] expected_index_memory: Option<ByteSize>,
    ) {
        let args = Args::try_parse_from(argv).unwrap();

        let cfg = build_service_config(&args, [RegisteredBackend::new("custom", DummyBackend)]);
        let disk = cfg.cache.disk_cache.expect("disk cache configured");
        assert_eq!(disk.path, PathBuf::from("/var/cache/cachey"));
        assert_eq!(disk.capacity, expected_capacity);
        assert_eq!(disk.index_memory, expected_index_memory);
        assert_eq!(
            cfg.backends
                .iter()
                .map(|b| b.name.as_str())
                .collect::<Vec<_>>(),
            ["custom"]
        );
    }

    #[rstest]
    #[case::empty(&["server", "--ttl", ""])]
    #[case::zero_seconds(&["server", "--ttl", "0s"])]
    #[case::below_minimum(&["server", "--ttl", "500ms"])]
    #[case::missing_unit(&["server", "--ttl", "3600"])]
    #[case::unknown_unit(&["server", "--ttl", "24w"])]
    #[case::uppercase_m_ambiguous(&["server", "--ttl", "1M"])]
    #[case::compound(&["server", "--ttl", "1h30m"])]
    #[case::negative(&["server", "--ttl", "-1h"])]
    #[case::fractional(&["server", "--ttl", "1.5h"])]
    #[case::overflow(&["server", "--ttl", "999999999999999999d"])]
    fn cli_rejects_invalid_ttl_flags(#[case] argv: &[&str]) {
        assert!(Args::try_parse_from(argv).is_err());
    }

    #[rstest]
    #[case::default_disabled(&["server"], None)]
    #[case::hours(&["server", "--ttl", "24h"], Some(Duration::from_hours(24)))]
    #[case::days(&["server", "--ttl", "1d"], Some(Duration::from_hours(24)))]
    #[case::minutes(&["server", "--ttl", "30m"], Some(Duration::from_mins(30)))]
    #[case::seconds(&["server", "--ttl", "90s"], Some(Duration::from_secs(90)))]
    #[case::millis(&["server", "--ttl", "1500ms"], Some(Duration::from_millis(1_500)))]
    fn cli_parses_ttl_flag(#[case] argv: &[&str], #[case] expected: Option<Duration>) {
        let args = Args::try_parse_from(argv).unwrap();
        let cfg = build_service_config(&args, [RegisteredBackend::new("custom", DummyBackend)]);
        assert_eq!(cfg.cache.ttl, expected);
    }

    #[tokio::test]
    async fn ensure_rustls_crypto_provider_is_idempotent_and_enables_self_signed_tls() {
        ensure_rustls_crypto_provider();
        ensure_rustls_crypto_provider();
        assert!(rustls::crypto::CryptoProvider::get_default().is_some());

        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(["localhost".to_string()]).unwrap();
        axum_server::tls_rustls::RustlsConfig::from_pem(
            cert.pem().into_bytes(),
            signing_key.serialize_pem().into_bytes(),
        )
        .await
        .unwrap();
    }

    #[cfg(feature = "mimalloc")]
    #[test]
    fn configure_mimalloc_defaults_sets_defaults_without_overwriting_explicit_options() {
        use super::configure_mimalloc_defaults;

        configure_mimalloc_defaults();
        if std::env::var_os("MIMALLOC_ARENA_PURGE_MULT").is_none() {
            assert_eq!(
                mimalloc::option_get(mimalloc::sys::mi_option_arena_purge_mult),
                1
            );
        }
        if std::env::var_os("MIMALLOC_ALLOW_THP").is_none() {
            assert_eq!(mimalloc::option_get(mimalloc::sys::mi_option_allow_thp), 1);
        }

        mimalloc::option_set(mimalloc::sys::mi_option_arena_purge_mult, 7);
        configure_mimalloc_defaults();
        assert_eq!(
            mimalloc::option_get(mimalloc::sys::mi_option_arena_purge_mult),
            7
        );
        mimalloc::option_set(mimalloc::sys::mi_option_arena_purge_mult, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_prefetch_keeps_an_unrelated_get_alive() {
        use std::convert::Infallible;

        use http_body_util::Empty;
        use hyper::{Request, Response, client::conn::http2, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use tokio::time::sleep;

        let (client_io, server_io) = tokio::io::duplex(256 * 1024);
        let (mut client, driver) = http2::Builder::new(TokioExecutor::new())
            .initial_max_send_streams(MAX_CONCURRENT_STREAMS as usize)
            .handshake(TokioIo::new(client_io))
            .await
            .unwrap();
        tokio::spawn(driver);

        // With time paused, let the client flush the GETs and then their cancellations
        // before the server accepts any of them.
        let get = Request::get("http://cachey/")
            .body(Empty::<bytes::Bytes>::new())
            .unwrap();
        let survivor = client.send_request(get.clone());
        let prefetch: Vec<_> = (1..MAX_CONCURRENT_STREAMS)
            .map(|_| client.send_request(get.clone()))
            .collect();
        sleep(Duration::from_millis(1)).await;
        drop(prefetch);
        sleep(Duration::from_millis(1)).await;

        let mut server = http_server(SocketAddr::from(([127, 0, 0, 1], 0)));
        let service = service_fn(|_| async {
            Ok::<_, Infallible>(Response::new(Empty::<bytes::Bytes>::new()))
        });
        let connection = server
            .http_builder()
            .serve_connection(TokioIo::new(server_io), service);
        tokio::select! {
            response = survivor => assert!(response.unwrap().status().is_success()),
            result = connection => panic!("connection closed: {result:?}"),
            () = sleep(Duration::from_secs(1)) => panic!("GET timed out"),
        }
    }
}
