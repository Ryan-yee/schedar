//! Two-stage trigger engine: periodic DB prefetch claim + in-memory `DelayQueue`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use schedar_core::schedule::next_fire_time;
use schedar_core::ScheduleKind;
use schedar_storage::{ClaimedJob, FireScheduleRequest, FireScheduleResult, Storage};
use tokio_util::sync::CancellationToken;
use tokio_util::time::DelayQueue;
use uuid::Uuid;

use crate::hub::ControlHub;

/// Configuration subset used by the Trigger Engine.
#[derive(Debug, Clone)]
pub struct TriggerConfig {
    pub scheduler_id: String,
    pub prefetch_window_secs: i64,
    pub claim_ttl_secs: i64,
    pub poll_interval: Duration,
    pub batch_size: i64,
}

#[derive(Debug, Clone)]
struct ScheduledItem {
    job_id: Uuid,
    schedule_kind: ScheduleKind,
    cron_expr: Option<String>,
    timezone: String,
    expected_next_fire_at: DateTime<Utc>,
    misfire_grace_ms: i32,
}

impl ScheduledItem {
    fn from_claimed(job: ClaimedJob) -> Self {
        Self {
            job_id: job.id,
            schedule_kind: job.schedule_kind,
            cron_expr: job.cron_expr,
            timezone: job.timezone,
            expected_next_fire_at: job.next_fire_at,
            misfire_grace_ms: job.misfire_grace_ms,
        }
    }
}

/// Runs the two-stage trigger loop until `shutdown` is cancelled.
pub async fn run_trigger_loop(
    storage: Arc<dyn Storage>,
    hub: ControlHub,
    config: TriggerConfig,
    shutdown: CancellationToken,
) {
    let mut queue: DelayQueue<ScheduledItem> = DelayQueue::new();
    let mut dedup: HashSet<(Uuid, DateTime<Utc>)> = HashSet::new();
    let mut ticker = tokio::time::interval(config.poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    tracing::info!(
        scheduler_id = %config.scheduler_id,
        prefetch_window_secs = config.prefetch_window_secs,
        claim_ttl_secs = config.claim_ttl_secs,
        "trigger engine started"
    );

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                tracing::info!("trigger engine shutting down");
                break;
            }
            _ = ticker.tick() => {
                prefetch_due_jobs(&*storage, &config, &mut queue, &mut dedup).await;
            }
            Some(expired) = queue.next(), if !queue.is_empty() => {
                let item = expired.into_inner();
                dedup.remove(&(item.job_id, item.expected_next_fire_at));
                fire_item(&*storage, &hub, item).await;
            }
        }
    }
}

async fn prefetch_due_jobs(
    storage: &dyn Storage,
    config: &TriggerConfig,
    queue: &mut DelayQueue<ScheduledItem>,
    dedup: &mut HashSet<(Uuid, DateTime<Utc>)>,
) {
    let claimed = match storage
        .claim_due_jobs(
            &config.scheduler_id,
            config.prefetch_window_secs,
            config.claim_ttl_secs,
            config.batch_size,
        )
        .await
    {
        Ok(jobs) => jobs,
        Err(err) => {
            tracing::warn!(error = %err, "failed to prefetch due jobs");
            return;
        }
    };

    let now = Utc::now();
    for job in claimed {
        let key = (job.id, job.next_fire_at);
        if !dedup.insert(key) {
            continue;
        }
        let delay = (job.next_fire_at - now).to_std().unwrap_or(Duration::ZERO);
        queue.insert(ScheduledItem::from_claimed(job), delay);
    }
}

async fn fire_item(storage: &dyn Storage, hub: &ControlHub, item: ScheduledItem) {
    let now = Utc::now();
    let lag_ms = (now - item.expected_next_fire_at).num_milliseconds();
    if lag_ms > item.misfire_grace_ms as i64 {
        tracing::warn!(
            job_id = %item.job_id,
            scheduled_time = %item.expected_next_fire_at,
            lag_ms,
            "job trigger exceeded misfire grace window"
        );
    }

    let (new_next_fire_at, disable_job) = match item.schedule_kind {
        ScheduleKind::Cron => {
            let Some(expr) = item.cron_expr.as_deref() else {
                tracing::error!(job_id = %item.job_id, "cron job missing cron_expr; disabling");
                return;
            };
            let base = now.max(item.expected_next_fire_at);
            match next_fire_time(expr, &item.timezone, base) {
                Ok(next) => (Some(next), false),
                Err(err) => {
                    tracing::error!(
                        job_id = %item.job_id,
                        cron_expr = %expr,
                        timezone = %item.timezone,
                        error = %err,
                        "failed to compute next cron fire time"
                    );
                    (None, true)
                }
            }
        }
        ScheduleKind::Once => (None, true),
        ScheduleKind::None => return,
    };

    let req = FireScheduleRequest {
        job_id: item.job_id,
        expected_next_fire_at: item.expected_next_fire_at,
        scheduled_time: item.expected_next_fire_at,
        new_next_fire_at,
        disable_job,
        traceparent: None,
    };

    match storage.fire_job_schedule(req).await {
        Ok(FireScheduleResult::Fired { execution, .. }) => {
            if lag_ms >= 0 {
                metrics::histogram!("schedar_schedule_lag_seconds")
                    .record((lag_ms as f64) / 1000.0);
            }
            tracing::debug!(
                job_id = %item.job_id,
                execution_id = %execution.id,
                scheduled_time = %item.expected_next_fire_at,
                next_fire_at = ?new_next_fire_at,
                "fired scheduled job"
            );
            hub.notify_task_ready();
        }
        Ok(FireScheduleResult::SkippedConcurrency { next_fire_at }) => {
            tracing::debug!(
                job_id = %item.job_id,
                next_fire_at = ?next_fire_at,
                "skipped scheduled job due to concurrency policy"
            );
        }
        Ok(FireScheduleResult::AlreadyFired { .. }) => {
            tracing::debug!(
                job_id = %item.job_id,
                scheduled_time = %item.expected_next_fire_at,
                "schedule slot already fired"
            );
        }
        Ok(FireScheduleResult::NotDueOrDisabled) | Ok(FireScheduleResult::StaleNextFireAt) => {
            tracing::debug!(job_id = %item.job_id, "job no longer due or next_fire_at changed");
        }
        Err(err) => {
            tracing::warn!(job_id = %item.job_id, error = %err, "failed to fire scheduled job");
        }
    }
}
