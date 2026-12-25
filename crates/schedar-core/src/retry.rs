//! Exponential retry backoff calculation matching RFC-0002 section 5.5.

use chrono::{DateTime, Duration, Utc};

/// Computes the retry delay in milliseconds using clamped exponential backoff:
/// `min(max_backoff_ms, base_backoff_ms * backoff_factor ^ max(attempt_count - 1, 0))`.
pub fn compute_retry_backoff_ms(
    attempt_count: i32,
    base_backoff_ms: i64,
    backoff_factor: f64,
    max_backoff_ms: i64,
) -> i64 {
    let base = base_backoff_ms.max(0);
    let max_ms = max_backoff_ms.max(0);
    if base == 0 || max_ms == 0 {
        return 0;
    }

    let factor = if backoff_factor.is_finite() && backoff_factor > 0.0 {
        backoff_factor
    } else {
        1.0
    };
    let exponent = attempt_count.saturating_sub(1).max(0);
    let scaled = (base as f64) * factor.powi(exponent);
    if !scaled.is_finite() || scaled >= max_ms as f64 {
        max_ms
    } else {
        scaled.round().max(0.0) as i64
    }
}

/// Computes the UTC timestamp when a failed task becomes eligible for retry.
pub fn compute_retry_ready_at(
    now: DateTime<Utc>,
    attempt_count: i32,
    base_backoff_ms: i64,
    backoff_factor: f64,
    max_backoff_ms: i64,
) -> DateTime<Utc> {
    let delay_ms = compute_retry_backoff_ms(
        attempt_count,
        base_backoff_ms,
        backoff_factor,
        max_backoff_ms,
    );
    now + Duration::milliseconds(delay_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_backoff_and_cap() {
        assert_eq!(compute_retry_backoff_ms(1, 10_000, 2.0, 300_000), 10_000);
        assert_eq!(compute_retry_backoff_ms(2, 10_000, 2.0, 300_000), 20_000);
        assert_eq!(compute_retry_backoff_ms(3, 10_000, 2.0, 300_000), 40_000);
        assert_eq!(compute_retry_backoff_ms(6, 10_000, 2.0, 300_000), 300_000);
        assert_eq!(compute_retry_backoff_ms(100, 10_000, 2.0, 300_000), 300_000);
    }

    #[test]
    fn backoff_edge_cases() {
        assert_eq!(compute_retry_backoff_ms(0, 10_000, 2.0, 300_000), 10_000);
        assert_eq!(compute_retry_backoff_ms(1, 0, 2.0, 300_000), 0);
        assert_eq!(compute_retry_backoff_ms(1, 10_000, 2.0, 0), 0);
        assert_eq!(compute_retry_backoff_ms(2, -50, 2.0, 1000), 0);
        assert_eq!(compute_retry_backoff_ms(3, 1_000, f64::NAN, 10_000), 1_000);
    }

    #[test]
    fn retry_ready_at_adds_duration() {
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let ready = compute_retry_ready_at(now, 3, 5_000, 2.0, 60_000);
        assert_eq!(ready, now + Duration::milliseconds(20_000));
    }
}
