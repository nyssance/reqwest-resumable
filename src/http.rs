//! Reading the parts of a response a resumed download depends on.

use reqwest::StatusCode;
use reqwest::header::{CONTENT_RANGE, ETAG, HeaderMap, LAST_MODIFIED, RETRY_AFTER};
use std::time::{Duration, SystemTime};

#[derive(Debug, PartialEq)]
pub enum Range {
    /// `bytes <start>-<end>/<total or *>`
    Part { start: u64, total: Option<u64> },
    /// `bytes */<total>`
    Unsatisfied { total: u64 },
}

pub fn content_range(headers: &HeaderMap) -> Option<Range> {
    let value = headers.get(CONTENT_RANGE)?.to_str().ok()?.trim();
    let (range, total) = value.strip_prefix("bytes")?.trim_start().split_once('/')?;
    if range.trim() == "*" {
        return Some(Range::Unsatisfied { total: total.trim().parse().ok()? });
    }
    let (start, end) = range.split_once('-')?;
    let (start, end) = (start.trim().parse::<u64>().ok()?, end.trim().parse::<u64>().ok()?);
    let total = match total.trim() {
        "*" => None,
        total => Some(total.parse::<u64>().ok()?),
    };
    (start <= end && total.is_none_or(|total| end < total)).then_some(Range::Part { start, total })
}

/// The total a ranged response announces must agree with what is known and cover what is on disk.
pub fn consistent(known: Option<u64>, announced: Option<u64>, offset: u64) -> bool {
    match (known, announced) {
        (Some(known), Some(announced)) => known == announced,
        (None, Some(announced)) => offset < announced,
        _ => true,
    }
}

/// What `If-Range` may carry: a strong entity tag, else the modification date.
pub fn validator(headers: &HeaderMap) -> Option<String> {
    let text = |name| headers.get(name).and_then(|value: &reqwest::header::HeaderValue| value.to_str().ok());
    text(ETAG).filter(|tag| tag.starts_with('"')).or_else(|| text(LAST_MODIFIED)).map(str::to_owned)
}

pub fn transient(status: StatusCode) -> bool {
    status.is_server_error() || matches!(status.as_u16(), 408 | 425 | 429)
}

/// `Retry-After` as seconds or as a date.
pub fn retry_after(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let date = httpdate::parse_http_date(value).ok()?;
    Some(date.duration_since(now).unwrap_or(Duration::ZERO))
}

/// Exponential, with the upper half jittered so that many clients do not retry in step.
pub fn backoff(initial: Duration, limit: Duration, fruitless: u32, noise: u32) -> Duration {
    let ceiling = initial.saturating_mul(1 << fruitless.saturating_sub(1).min(16)).min(limit);
    ceiling / 2 + ceiling.mul_f64(f64::from(noise % 1_000) / 2_000.0)
}

/// An error with its causes: reqwest's own message stops at "error sending request".
pub fn describe(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn headers(name: reqwest::header::HeaderName, value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(name, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn content_range_is_read_strictly() {
        let parse = |value: &str| content_range(&headers(CONTENT_RANGE, value));
        assert_eq!(parse("bytes 10-19/20"), Some(Range::Part { start: 10, total: Some(20) }));
        assert_eq!(parse("bytes 10-19/*"), Some(Range::Part { start: 10, total: None }));
        assert_eq!(parse("bytes */20"), Some(Range::Unsatisfied { total: 20 }));
        for malformed in ["bytes 19-10/20", "bytes 10-20/20", "items 0-1/2", "bytes 10-/20", "bytes */*", "bytes 1-2"] {
            assert_eq!(parse(malformed), None, "{malformed}");
        }
        assert_eq!(content_range(&HeaderMap::new()), None);
    }

    #[test]
    fn a_strong_entity_tag_is_preferred_and_a_weak_one_gives_way_to_the_date() {
        let mut both = headers(ETAG, "\"v1\"");
        both.insert(LAST_MODIFIED, HeaderValue::from_static("Mon, 23 Nov 2026 01:45:22 GMT"));
        assert_eq!(validator(&both).as_deref(), Some("\"v1\""));
        both.insert(ETAG, HeaderValue::from_static("W/\"weak\""));
        assert_eq!(validator(&both).as_deref(), Some("Mon, 23 Nov 2026 01:45:22 GMT"));
        assert_eq!(validator(&headers(ETAG, "W/\"weak\"")), None);
        assert_eq!(validator(&HeaderMap::new()), None);
    }

    #[test]
    fn retry_after_takes_seconds_or_a_date() {
        let now = httpdate::parse_http_date("Mon, 23 Nov 2026 01:45:00 GMT").unwrap();
        assert_eq!(retry_after(&headers(RETRY_AFTER, "7"), now), Some(Duration::from_secs(7)));
        assert_eq!(
            retry_after(&headers(RETRY_AFTER, "Mon, 23 Nov 2026 01:45:22 GMT"), now),
            Some(Duration::from_secs(22))
        );
        assert_eq!(retry_after(&headers(RETRY_AFTER, "Mon, 23 Nov 2026 01:44:00 GMT"), now), Some(Duration::ZERO));
        assert_eq!(retry_after(&headers(RETRY_AFTER, "soon"), now), None);
        assert_eq!(retry_after(&HeaderMap::new(), now), None);
    }

    #[test]
    fn the_pause_between_attempts_doubles_within_its_limit() {
        let (initial, limit) = (Duration::from_secs(1), Duration::from_secs(30));
        for (fruitless, ceiling) in [(1, 1), (2, 2), (3, 4), (6, 30), (40, 30)] {
            let ceiling = Duration::from_secs(ceiling);
            for noise in [0, 499, 999] {
                let pause = backoff(initial, limit, fruitless, noise);
                assert!(pause >= ceiling / 2 && pause <= ceiling, "{fruitless}/{noise}: {pause:?}");
            }
        }
    }

    #[test]
    fn busy_and_rate_limited_servers_are_asked_again_and_refusals_are_final() {
        for status in [500, 502, 503, 504, 408, 425, 429] {
            assert!(transient(StatusCode::from_u16(status).unwrap()), "{status}");
        }
        for status in [400, 401, 403, 404, 410] {
            assert!(!transient(StatusCode::from_u16(status).unwrap()), "{status}");
        }
    }
}
