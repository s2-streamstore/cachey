//! Shared wire-protocol constants, HTTP headers, validated types, and `/stats` schemas for
//! Cachey servers and clients.

pub mod headers;
mod stats;
mod types;

pub use stats::{ResponseMemoryUtilization, Stats};
pub use types::{Checksum, ObjectKey, ObjectKind, PageId, Priority, ReplicaList, ReplicaName};

/// Default backend name used when `C0-Backend` is omitted.
pub const DEFAULT_BACKEND: &str = "s3";

/// Size of one cache page (16 MiB) and ceiling for single-page `C0-Checksum` verification.
pub const PAGE_SIZE: u64 = 16 * 1024 * 1024;

/// Exclusive upper bound on addressable byte offsets (`PAGE_SIZE * (PageId::MAX + 1)`).
pub const MAX_RANGE_END: u64 = PAGE_SIZE * (PageId::MAX as u64 + 1);

/// Largest object size supported (`MAX_RANGE_END - 1`).
pub const MAX_OBJECT_SIZE: u64 = MAX_RANGE_END - 1;

/// HTTP/2 `SETTINGS_MAX_CONCURRENT_STREAMS` advertised by Cachey servers.
pub const MAX_CONCURRENT_STREAMS: u32 = 1024;

/// URL path prefix for object range fetches (`/fetch/{kind}/{*object}`).
pub const FETCH_PATH_PREFIX: &str = "/fetch";

/// URL path for the JSON throughput and response-memory stats endpoint.
pub const STATS_PATH: &str = "/stats";

/// URL path for the Prometheus metrics endpoint.
pub const METRICS_PATH: &str = "/metrics";

/// Builds the `/fetch/{kind}/{object}` URI path for a fetch request.
///
/// Percent-encodes reserved and non-ASCII bytes in `kind` (including `/`) and in each
/// `/`-separated segment of `object` (also encoding a leading `/` in `object` so `{*object}`
/// always receives a non-empty leading segment).
#[must_use]
pub fn fetch_path(kind: impl AsRef<str>, object: impl AsRef<str>) -> String {
    let kind = kind.as_ref();
    let object = object.as_ref();
    let mut path = String::with_capacity(FETCH_PATH_PREFIX.len() + 2 + kind.len() + object.len());
    path.push_str(FETCH_PATH_PREFIX);
    path.push('/');
    push_percent_encoded(&mut path, kind, false);
    path.push('/');
    push_percent_encoded(&mut path, object, true);
    path
}

fn push_percent_encoded(out: &mut String, input: &str, allow_interior_slash: bool) {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    for (index, &byte) in input.as_bytes().iter().enumerate() {
        if is_unencoded_path_byte(byte) || (allow_interior_slash && index > 0 && byte == b'/') {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
}

const fn is_unencoded_path_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'@'
        )
}

#[cfg(test)]
mod tests {
    use http::uri::PathAndQuery;
    use proptest::{prop_assert, proptest};

    use super::fetch_path;

    #[test]
    fn fetch_path_percent_encodes_reserved_and_non_ascii_bytes() {
        assert_eq!(fetch_path("chunks", "a/b/c"), "/fetch/chunks/a/b/c");
        assert_eq!(
            fetch_path("kind/with/slash", "a?b#c%20d e/café"),
            "/fetch/kind%2Fwith%2Fslash/a%3Fb%23c%2520d%20e/caf%C3%A9"
        );
        assert_eq!(
            fetch_path("k?q#f%1", "/leading"),
            "/fetch/k%3Fq%23f%251/%2Fleading"
        );
        assert_eq!(fetch_path("k", "/"), "/fetch/k/%2F");
    }

    proptest! {
        #[test]
        fn fetch_path_always_produces_valid_path_and_query(kind in ".{1,64}", object in ".{1,128}") {
            let encoded = fetch_path(&kind, &object);
            prop_assert!(encoded.starts_with("/fetch/"));
            prop_assert!(!encoded.contains('?'));
            prop_assert!(!encoded.contains('#'));
            let parsed = encoded.parse::<PathAndQuery>();
            prop_assert!(parsed.is_ok(), "invalid path {encoded:?}");
            // `kind` segment must never split on `/`.
            let rest = &encoded["/fetch/".len()..];
            let (kind_seg, obj_seg) = rest.split_once('/').expect("separator after kind");
            prop_assert!(!kind_seg.is_empty());
            prop_assert!(!obj_seg.starts_with('/'));
        }
    }
}
