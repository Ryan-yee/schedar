//! Two-stage trigger engine: periodic DB prefetch claim + in-memory `DelayQueue`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use schedar_core::schedule::plan_schedule_fire;
use schedar_core::{generate_traceparent, MisfirePolicy, ScheduleKind, TaskInstanceStatus};
use schedar_proto::v1;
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
    misfire_policy: MisfirePolicy,
    misfire_grace_ms: i32,
    max_misfire_catchup: i32,
}

impl ScheduledItem {
    fn from_claimed(job: ClaimedJob) -> Self {
        Self {
            job_id: job.id,
            schedule_kind: job.schedule_kind,
            cron_expr: job.cron_expr,
            timezone: job.timezone,
            expected_next_fire_at: job.next_fire_at,
            misfire_policy: job.misfire_policy,
            misfire_grace_ms: job.misfire_grace_ms,
            max_misfire_catchup: job.max_misfire_catchup,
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
    if lag_ms > i64::from(item.misfire_grace_ms.max(0)) {
        metrics::counter!(
            "schedar_schedule_misfires_total",
            "policy" => item.misfire_policy.as_str()
        )
        .increment(1);
        tracing::warn!(
            job_id = %item.job_id,
            scheduled_time = %item.expected_next_fire_at,
            policy = %item.misfire_policy,
            lag_ms,
            "job trigger exceeded misfire grace window"
        );
    }

    if item.schedule_kind == ScheduleKind::None {
        return;
    }

    let plan = match plan_schedule_fire(
        item.schedule_kind,
        item.cron_expr.as_deref(),
        &item.timezone,
        item.expected_next_fire_at,
        now,
        item.misfire_policy,
        item.misfire_grace_ms,
        item.max_misfire_catchup,
    ) {
        Ok(plan) => plan,
        Err(err) => {
            tracing::error!(
                job_id = %item.job_id,
                cron_expr = ?item.cron_expr,
                timezone = %item.timezone,
                error = %err,
                "failed to plan scheduled job fire"
            );
            return;
        }
    };

    if plan.skipped_slots > 0 {
        tracing::warn!(
            job_id = %item.job_id,
            policy = %item.misfire_policy,
            skipped_slots = plan.skipped_slots,
            "skipped overdue schedule slot(s) due to misfire policy or catchup cap"
        );
    }

    let req = FireScheduleRequest {
        job_id: item.job_id,
        expected_next_fire_at: item.expected_next_fire_at,
        scheduled_times: plan.slots_to_fire,
        new_next_fire_at: plan.next_fire_at,
        disable_job: plan.disable_job,
        traceparent: Some(generate_traceparent()),
    };

    match storage.fire_job_schedule(req).await {
        Ok(FireScheduleResult::Fired {
            executions,
            tasks,
            canceled_attempts,
        }) => {
            if lag_ms >= 0 {
                metrics::histogram!("schedar_schedule_lag_seconds")
                    .record((lag_ms as f64) / 1000.0);
            }
            for attempt in canceled_attempts {
                let Some(worker_id) = attempt.worker_id else {
                    continue;
                };
                if let Err(err) = hub
                    .notify_cancel(
                        worker_id,
                        attempt.task_instance_id,
                        attempt.attempt_id,
                        v1::CancelReason::ConcurrencyReplaced,
                    )
                    .await
                {
                    tracing::debug!(
                        worker_id = %worker_id,
                        task_instance_id = %attempt.task_instance_id,
                        attempt_id = %attempt.attempt_id,
                        error = %err,
                        "could not push CancelTask(CONCURRENCY_REPLACED) immediately"
                    );
                }
            }
            let ready_count = tasks
                .iter()
                .filter(|t| t.status == TaskInstanceStatus::Ready)
                .count();
            tracing::debug!(
                job_id = %item.job_id,
                fired_executions = executions.len(),
                created_tasks = tasks.len(),
                ready_tasks = ready_count,
                next_fire_at = ?plan.next_fire_at,
                "fired scheduled job"
            );
            if ready_count > 0 {
                hub.notify_task_ready();
            }
        }
        Ok(FireScheduleResult::SkippedMisfire { next_fire_at }) => {
            tracing::info!(
                job_id = %item.job_id,
                next_fire_at = ?next_fire_at,
                "skipped misfired schedule slot per ignore policy"
            );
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
