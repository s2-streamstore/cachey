use std::{
    fmt,
    net::{Ipv6Addr, SocketAddr},
    ops::Deref,
    str::FromStr,
};

use http::uri::Authority;
use rustls_pki_types::ServerName;
use smallvec::SmallVec;
use smol_str::{SmolStr, SmolStrBuilder};
use xxhash_rust::xxh3::Xxh3;

/// Error returned when parsing an invalid Cachey [`Endpoint`] authority.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid Cachey endpoint `{raw}`: {reason}")]
pub struct InvalidEndpoint {
    raw: SmolStr,
    reason: &'static str,
}

impl InvalidEndpoint {
    fn new(raw: SmolStr, reason: &'static str) -> Self {
        Self { raw, reason }
    }
}

fn validate_endpoint(raw: &str) -> Result<(), &'static str> {
    if raw.is_empty() {
        return Err("endpoint cannot be empty");
    }
    if raw.contains('@') {
        return Err("endpoint must not contain userinfo");
    }
    let authority = raw
        .parse::<Authority>()
        .map_err(|_| "not a valid host[:port] authority")?;
    let host = authority.host();
    if host.is_empty() {
        return Err("endpoint host cannot be empty");
    }
    match raw.strip_prefix(host) {
        Some("") => {}
        Some(rest) => {
            let Some(port_str) = rest.strip_prefix(':') else {
                return Err("unexpected characters after host");
            };
            if authority
                .port()
                .is_none_or(|port| port.as_u16() == 0 || port.as_str() != port_str)
            {
                return Err("port must be a number in 1..=65535");
            }
        }
        None => return Err("not a valid host[:port] authority"),
    }
    let server_host = host.trim_matches(['[', ']']);
    if host.starts_with('[') {
        server_host
            .parse::<Ipv6Addr>()
            .map_err(|_| "bracketed host must be a valid IPv6 address")?;
    } else {
        ServerName::try_from(server_host)
            .map_err(|_| "host must be a valid DNS name or IP address")?;
    }
    Ok(())
}

/// Validated `host[:port]` authority identifying one Cachey server endpoint.
///
/// Stores short endpoints (including IPv4 `ip:port`) inline without heap allocation.
/// Guaranteed to parse as an HTTP [`Authority`] without userinfo, with an optional nonzero `u16`
/// port, and with a host accepted as a TLS [`ServerName`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Endpoint(SmolStr);

impl Endpoint {
    pub fn new(raw: impl AsRef<str>) -> Result<Self, InvalidEndpoint> {
        let raw = raw.as_ref();
        if let Err(reason) = validate_endpoint(raw) {
            return Err(InvalidEndpoint::new(SmolStr::new(raw), reason));
        }
        Ok(Self(SmolStr::new(raw)))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for Endpoint {
    type Err = InvalidEndpoint;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl TryFrom<SocketAddr> for Endpoint {
    type Error = InvalidEndpoint;

    fn try_from(addr: SocketAddr) -> Result<Self, Self::Error> {
        use std::fmt::Write as _;

        let mut raw = SmolStrBuilder::new();
        let _ = write!(&mut raw, "{addr}");
        let raw = raw.finish();
        if let Err(reason) = validate_endpoint(&raw) {
            return Err(InvalidEndpoint::new(raw, reason));
        }
        Ok(Self(raw))
    }
}

impl Deref for Endpoint {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for Endpoint {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Sorted, deduplicated set of active Cachey server [`Endpoint`]s supporting rendezvous hashing.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Endpoints(SmallVec<[Endpoint; 3]>);

impl Endpoints {
    pub fn new(endpoints: impl IntoIterator<Item = Endpoint>) -> Self {
        let mut list: SmallVec<[Endpoint; 3]> = endpoints.into_iter().collect();
        list.sort_unstable();
        list.dedup();
        Self(list)
    }

    #[cfg(test)]
    pub(crate) fn rendezvous_hash_sorted(&self, kind: &str, object: &str) -> Vec<Endpoint> {
        let mut ranked = self.0.to_vec();
        ranked.sort_by_cached_key(|endpoint| rendezvous_hash(kind, object, endpoint));
        ranked
    }

    #[must_use]
    pub fn contains(&self, endpoint: &Endpoint) -> bool {
        self.0.binary_search(endpoint).is_ok()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Endpoint> {
        self.0.iter()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl FromIterator<Endpoint> for Endpoints {
    fn from_iter<T: IntoIterator<Item = Endpoint>>(iter: T) -> Self {
        Self::new(iter)
    }
}

pub(crate) fn rendezvous_hash(kind: &str, object: &str, endpoint: &Endpoint) -> u64 {
    let mut hasher = Xxh3::new();
    hasher.update(kind.as_bytes());
    // `0xff` never occurs in UTF-8, preventing boundary ambiguity across `kind`, `object`, and
    // `endpoint`.
    hasher.update(&[0xff]);
    hasher.update(object.as_bytes());
    hasher.update(&[0xff]);
    hasher.update(endpoint.as_bytes());
    hasher.digest()
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    use proptest::{arbitrary::any, prop_assert_eq, proptest};
    use rstest::rstest;

    use super::{Endpoint, Endpoints, rendezvous_hash};
    use crate::transport::EndpointTarget;

    #[test]
    fn endpoints_dedup_and_rendezvous_rank_deterministically_by_kind_and_object() {
        let eps: Vec<Endpoint> = [
            "10.0.0.3:443",
            "10.0.0.1:443",
            "10.0.0.2:443",
            "10.0.0.1:443",
        ]
        .into_iter()
        .map(|s| s.parse().unwrap())
        .collect();
        let set: Endpoints = eps.iter().cloned().collect();
        assert_eq!(set.len(), 3);
        assert!(eps.iter().all(|ep| set.contains(ep)));
        assert_eq!(
            set.rendezvous_hash_sorted("chunks", "obj-1"),
            set.rendezvous_hash_sorted("chunks", "obj-1")
        );
        assert_ne!(
            rendezvous_hash("a", "bc", &eps[0]),
            rendezvous_hash("ab", "c", &eps[0])
        );
        let distinct_primaries: std::collections::HashSet<_> = (0..32)
            .map(|i| set.rendezvous_hash_sorted(&format!("kind-{i}"), "same-key")[0].clone())
            .collect();
        assert!(distinct_primaries.len() > 1);
    }

    #[rstest]
    #[case::ipv4_port("127.0.0.1:443", true)]
    #[case::ipv4_bare("10.0.0.1", true)]
    #[case::fqdn_port("cachey-0.cachey.default.svc.cluster.local:8443", true)]
    #[case::uppercase_fqdn("Cachey-0.Example.COM:443", true)]
    #[case::ipv6_port("[::1]:443", true)]
    #[case::ipv6_bare("[2001:db8::1]", true)]
    #[case::ipv_future("[v1.abc]:443", false)]
    #[case::empty("", false)]
    #[case::empty_host(":443", false)]
    #[case::userinfo_pass("user:pass@127.0.0.1:443", false)]
    #[case::userinfo("user@cachey.local:443", false)]
    #[case::empty_port("127.0.0.1:", false)]
    #[case::zero_port("127.0.0.1:0", false)]
    #[case::overflow_port("127.0.0.1:99999", false)]
    #[case::alpha_port("127.0.0.1:abc", false)]
    #[case::ipv6_empty_port("[::1]:", false)]
    #[case::ipv6_zero_port("[::1]:0", false)]
    #[case::ipv6_overflow_port("[::1]:99999", false)]
    #[case::ipv6_trailing_junk("[::1]junk", false)]
    #[case::unbracketed_ipv6("::1", false)]
    #[case::spaces("bad host with spaces", false)]
    #[case::path("host/path", false)]
    #[case::double_dot("host..example.com:443", false)]
    #[case::invalid_dns_char("bad!host:443", false)]
    fn endpoint_validation(#[case] raw: &str, #[case] expected_ok: bool) {
        let parsed = raw.parse::<Endpoint>();
        assert_eq!(parsed.is_ok(), expected_ok, "{raw:?}");
        if let Ok(ep) = parsed {
            let _ = EndpointTarget::from_endpoint(ep);
        }
    }

    proptest! {
        #[test]
        fn socket_addr_nonzero_port_roundtrips_into_infallible_endpoint_target(
            v4 in any::<[u8; 4]>(),
            v6 in any::<[u8; 16]>(),
            port in 1u16..=u16::MAX,
        ) {
            for addr in [
                SocketAddr::new(IpAddr::V4(Ipv4Addr::from(v4)), port),
                SocketAddr::new(IpAddr::V6(Ipv6Addr::from(v6)), port),
            ] {
                let ep = Endpoint::try_from(addr).expect("nonzero port SocketAddr is valid");
                prop_assert_eq!(ep.as_str(), addr.to_string());
                let _ = EndpointTarget::from_endpoint(ep);
            }
            let zero = SocketAddr::new(IpAddr::V4(Ipv4Addr::from(v4)), 0);
            prop_assert_eq!(Endpoint::try_from(zero).is_err(), true);
        }
    }
}
