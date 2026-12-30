//! Latency percentile computation and report rendering (ASCII table and JSON).

use std::fmt::Write as _;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Summary statistics derived from latency samples.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencySummary {
    pub count: usize,
    pub total_ms: f64,
    pub throughput_ops_per_sec: f64,
    pub min_ms: f64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

impl LatencySummary {
    /// Computes percentile statistics from `samples` and an optional explicit `elapsed` window
    /// (for parallel/batched throughput). When `elapsed` is `None`, the sum of samples is used.
    pub fn from_durations(samples: &[Duration], elapsed: Option<Duration>) -> Self {
        if samples.is_empty() {
            return Self {
                count: 0,
                total_ms: 0.0,
                throughput_ops_per_sec: 0.0,
                min_ms: 0.0,
                mean_ms: 0.0,
                p50_ms: 0.0,
                p95_ms: 0.0,
                p99_ms: 0.0,
                max_ms: 0.0,
            };
        }

        let mut ms: Vec<f64> = samples.iter().map(|d| d.as_secs_f64() * 1000.0).collect();
        ms.sort_by(f64::total_cmp);

        let sum_ms: f64 = ms.iter().sum();
        let total_ms = elapsed.map(|d| d.as_secs_f64() * 1000.0).unwrap_or(sum_ms);
        let throughput_ops_per_sec = if total_ms > 0.0 {
            (ms.len() as f64) / (total_ms / 1000.0)
        } else {
            0.0
        };

        Self {
            count: ms.len(),
            total_ms,
            throughput_ops_per_sec,
            min_ms: ms[0],
            mean_ms: sum_ms / (ms.len() as f64),
            p50_ms: percentile(&ms, 50.0),
            p95_ms: percentile(&ms, 95.0),
            p99_ms: percentile(&ms, 99.0),
            max_ms: ms[ms.len() - 1],
        }
    }

    /// Computes summary statistics from a single batched duration representing `item_count` items.
    pub fn from_batch(item_count: usize, elapsed: Duration) -> Self {
        let total_ms = elapsed.as_secs_f64() * 1000.0;
        let per_item_ms = if item_count > 0 {
            total_ms / (item_count as f64)
        } else {
            0.0
        };
        let throughput_ops_per_sec = if total_ms > 0.0 && item_count > 0 {
            (item_count as f64) / (total_ms / 1000.0)
        } else {
            0.0
        };

        Self {
            count: item_count,
            total_ms,
            throughput_ops_per_sec,
            min_ms: per_item_ms,
            mean_ms: per_item_ms,
            p50_ms: per_item_ms,
            p95_ms: per_item_ms,
            p99_ms: per_item_ms,
            max_ms: per_item_ms,
        }
    }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * (sorted.len() as f64)).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

/// Result row emitted by a single benchmark case.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchResult {
    pub suite: String,
    pub name: String,
    pub backend: String,
    pub unit: String,
    pub summary: LatencySummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
}

/// Complete report across all executed benchmark cases.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub scale: String,
    pub backend: String,
    pub results: Vec<BenchResult>,
}

impl BenchReport {
    /// Formats the benchmark results as an aligned ASCII table.
    pub fn render_table(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "Schedar Benchmark Report (scale={}, backend={})",
            self.scale, self.backend
        );
        let _ = writeln!(out, "{}", "-".repeat(108));
        let _ = writeln!(
            out,
            "{:<9} {:<30} {:>7} {:>11} {:>9} {:>9} {:>9} {:>9}  UNIT/NOTES",
            "SUITE", "BENCHMARK", "ITEMS", "THROUGHPUT", "P50(ms)", "P95(ms)", "P99(ms)", "MAX(ms)"
        );
        let _ = writeln!(out, "{}", "-".repeat(108));

        for r in &self.results {
            let suffix = match &r.notes {
                Some(n) => format!("{} ({n})", r.unit),
                None => r.unit.clone(),
            };
            let _ = writeln!(
                out,
                "{:<9} {:<30} {:>7} {:>11.1} {:>9.3} {:>9.3} {:>9.3} {:>9.3}  {}",
                r.suite,
                r.name,
                r.summary.count,
                r.summary.throughput_ops_per_sec,
                r.summary.p50_ms,
                r.summary.p95_ms,
                r.summary.p99_ms,
                r.summary.max_ms,
                suffix
            );
        }
        let _ = writeln!(out, "{}", "-".repeat(108));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_empty_samples() {
        let s = LatencySummary::from_durations(&[], None);
        assert_eq!(s.count, 0);
        assert_eq!(s.p50_ms, 0.0);
        assert_eq!(s.throughput_ops_per_sec, 0.0);
    }

    #[test]
    fn computes_nearest_rank_percentiles() {
        let samples: Vec<Duration> = (1..=10).map(Duration::from_millis).collect();
        let s = LatencySummary::from_durations(&samples, None);
        assert_eq!(s.count, 10);
        assert!((s.min_ms - 1.0).abs() < 1e-6);
        assert!((s.p50_ms - 5.0).abs() < 1e-6);
        assert!((s.p95_ms - 10.0).abs() < 1e-6);
        assert!((s.p99_ms - 10.0).abs() < 1e-6);
        assert!((s.max_ms - 10.0).abs() < 1e-6);
        assert!((s.mean_ms - 5.5).abs() < 1e-6);
    }

    #[test]
    fn serializes_report_to_json() {
        let report = BenchReport {
            scale: "quick".to_string(),
            backend: "sqlite".to_string(),
            results: vec![BenchResult {
                suite: "core".to_string(),
                name: "cron".to_string(),
                backend: "none".to_string(),
                unit: "ops/s".to_string(),
                summary: LatencySummary::from_batch(100, Duration::from_millis(10)),
                notes: None,
            }],
        };
        let json = serde_json::to_string(&report).unwrap();
        assert!(json.contains("\"scale\":\"quick\""));
        assert!(report.render_table().contains("cron"));
    }
}
