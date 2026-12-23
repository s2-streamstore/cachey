use std::{
    io::Write as _,
    ops::{Range, RangeInclusive},
};

use http::{HeaderName, HeaderValue};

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

/// Formats an HTTP `Range: bytes=<start>-<end>` header value without an intermediate `String`
/// allocation.
#[must_use]
#[expect(
    clippy::missing_panics_doc,
    reason = "ASCII formatting of two u64 values into a 48-byte buffer is infallible"
)]
pub fn range_header_value(range: RangeInclusive<u64>) -> HeaderValue {
    let (start, end) = (*range.start(), *range.end());
    // Max length: "bytes=" (6) + u64::MAX (20) + "-" (1) + u64::MAX (20) = 47 bytes.
    let mut buf = [0u8; 48];
    let mut cursor = std::io::Cursor::new(&mut buf[..]);
    write!(cursor, "bytes={start}-{end}").expect("fits in stack buffer");
    let len = cursor.position() as usize;
    HeaderValue::from_bytes(&buf[..len]).expect("valid ASCII Range header")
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
    use super::{range_header_value, validate_checksum_request};
    use crate::PAGE_SIZE;

    #[test]
    fn range_header_formatting() {
        assert_eq!(range_header_value(0..=0), "bytes=0-0");
        assert_eq!(
            range_header_value((u64::MAX - 1)..=u64::MAX),
            format!("bytes={}-{}", u64::MAX - 1, u64::MAX).as_str()
        );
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
