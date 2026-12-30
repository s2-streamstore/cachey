use std::ops::{Range, RangeInclusive};

use arrayvec::ArrayString;
use http::{HeaderName, HeaderValue};
use itoa::Integer as _;

use crate::PAGE_SIZE;

pub const C0_BACKEND: HeaderName = HeaderName::from_static("c0-backend");
pub const C0_REPLICA: HeaderName = HeaderName::from_static("c0-replica");
pub const C0_BUCKET: HeaderName = HeaderName::from_static("c0-bucket");
pub const C0_CONFIG: HeaderName = HeaderName::from_static("c0-config");
pub const C0_OBJECT_SIZE: HeaderName = HeaderName::from_static("c0-object-size");
pub const C0_CHECKSUM: HeaderName = HeaderName::from_static("c0-checksum");
pub const C0_EXACT: HeaderName = HeaderName::from_static("c0-exact");
pub const C0_STATUS: HeaderName = HeaderName::from_static("c0-status");

pub const C0_EXACT_TRUE: HeaderValue = HeaderValue::from_static("true");

const RANGE_HEADER_MAX_LEN: usize = "bytes=".len() + u64::MAX_STR_LEN + 1 + u64::MAX_STR_LEN;

fn format_range_header(range: RangeInclusive<u64>) -> ArrayString<RANGE_HEADER_MAX_LEN> {
    let mut buf = ArrayString::new();
    let mut int = itoa::Buffer::new();
    buf.push_str("bytes=");
    buf.push_str(int.format(*range.start()));
    buf.push('-');
    buf.push_str(int.format(*range.end()));
    buf
}

/// Formats an HTTP `Range: bytes=<start>-<end>` header string without `core::fmt` overhead.
#[must_use]
pub fn range_header(range: RangeInclusive<u64>) -> String {
    format_range_header(range).as_str().to_owned()
}

/// Formats an HTTP `Range: bytes=<start>-<end>` header value without an intermediate `String`
/// allocation.
#[must_use]
#[expect(
    clippy::missing_panics_doc,
    reason = "formatted Range header is always valid ASCII"
)]
pub fn range_header_value(range: RangeInclusive<u64>) -> HeaderValue {
    let buf = format_range_header(range);
    HeaderValue::from_bytes(buf.as_bytes()).expect("valid ASCII Range header")
}

/// Validates request parameters when `C0-Checksum` is present.
///
/// Rejects empty or inverted byte ranges (`start >= end`), zero or multi-page `object_size`,
/// ranges extending past [`PAGE_SIZE`], and `exact` requests that do not read the whole object
/// (`0..object_size`). When `exact` is `false` and `object_size` is `None`, validation succeeds
/// here and the server verifies the object's actual size against [`PAGE_SIZE`] on read.
pub fn validate_checksum_request(
    byterange: &Range<u64>,
    object_size: Option<u64>,
    exact: bool,
) -> Result<(), &'static str> {
    if byterange.is_empty() {
        return Err("C0-Checksum requires a non-empty byte range");
    }
    if let Some(size) = object_size {
        if size == 0 {
            return Err("C0-Checksum requires a non-empty C0-Object-Size");
        }
        if size > PAGE_SIZE {
            return Err("C0-Checksum only supports objects up to one page");
        }
    }
    if byterange.end > PAGE_SIZE {
        return Err("C0-Checksum requires range end within the first page");
    }
    if exact && (byterange.start != 0 || object_size != Some(byterange.end)) {
        return Err("C0-Checksum with C0-Exact requires reading the whole object (0..object_size)");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{range_header, range_header_value, validate_checksum_request};
    use crate::PAGE_SIZE;

    #[test]
    fn range_header_formatting() {
        assert_eq!(range_header(0..=0), "bytes=0-0");
        assert_eq!(range_header_value(0..=0), "bytes=0-0");
        let max_range = (u64::MAX - 1)..=u64::MAX;
        let expected = format!("bytes={}-{}", u64::MAX - 1, u64::MAX);
        assert_eq!(range_header(max_range.clone()), expected);
        assert_eq!(range_header_value(max_range), expected.as_str());
    }

    #[test]
    fn validate_checksum_request_enforces_single_page_rules() {
        assert!(validate_checksum_request(&(0..10), Some(10), false).is_ok());
        assert!(validate_checksum_request(&(2..6), Some(10), false).is_ok());
        assert!(validate_checksum_request(&(0..10), None, false).is_ok());
        assert!(validate_checksum_request(&(0..PAGE_SIZE), Some(PAGE_SIZE), true).is_ok());
        assert!(validate_checksum_request(&(0..10), None, true).is_err());
        assert!(validate_checksum_request(&(0..10), Some(0), false).is_err());
        assert!(validate_checksum_request(&(0..10), Some(PAGE_SIZE + 1), false).is_err());
        assert!(validate_checksum_request(&(0..PAGE_SIZE + 1), Some(PAGE_SIZE), false).is_err());
        assert!(validate_checksum_request(&(2..6), Some(10), true).is_err());
        assert!(validate_checksum_request(&(0..0), Some(10), false).is_err());
        assert!(validate_checksum_request(&(5..5), None, false).is_err());
        let inverted = std::ops::Range { start: 10, end: 5 };
        assert!(validate_checksum_request(&inverted, Some(10), false).is_err());
        assert!(validate_checksum_request(&inverted, None, false).is_err());
    }
}
