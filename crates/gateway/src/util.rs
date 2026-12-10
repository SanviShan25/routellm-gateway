use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Calendar month key in UTC, e.g. `2026-12`. Budgets reset at the start of each month.
pub fn month_key(unix_secs: u64) -> String {
    // Civil-from-days (Howard Hinnant), avoids pulling in a date crate.
    let days = (unix_secs / 86_400) as i64;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    format!("{y:04}-{m:02}")
}

/// Seconds until the next UTC month starts (TTL for monthly counters, plus slack).
pub fn secs_until_next_month(unix_secs: u64) -> u64 {
    let current = month_key(unix_secs);
    let mut t = unix_secs - unix_secs % 86_400;
    while month_key(t) == current {
        t += 86_400;
    }
    t - unix_secs
}

/// Random API key with 256 bits of entropy.
pub fn new_api_key() -> String {
    format!("rlg-{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn month_keys() {
        assert_eq!(month_key(0), "1970-01");
        assert_eq!(month_key(1_798_761_599), "2026-12"); // 2026-12-31T23:59:59Z
        assert_eq!(month_key(1_798_761_600), "2027-01");
        assert_eq!(month_key(1_709_164_800), "2024-02"); // 2024-02-29 (leap day)
        assert_eq!(secs_until_next_month(1_798_761_599), 1);
    }

    #[test]
    fn api_keys_are_unique_and_prefixed() {
        let a = new_api_key();
        assert!(a.starts_with("rlg-"));
        assert_eq!(a.len(), 4 + 64);
        assert_ne!(a, new_api_key());
    }
}
