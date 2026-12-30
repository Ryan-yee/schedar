//! Human-readable table and JSON rendering helpers for `schedarctl`.

use std::io;

use anyhow::Result;
use schedar_core::{
    AlertChannel, AlertDelivery, Backfill, Execution, Job, ScheduleKind, SecretMetadata, Worker,
    Workflow, WorkflowVersion,
};
use serde::Serialize;

use crate::client::{
    ExecutionDetailDto, LogChunkItem, SchedarClient, TestAlertResultDto, WorkflowDetailDto,
};

pub fn print_json<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

pub fn print_jobs(jobs: &[Job], namespace: &str, json: bool) -> Result<()> {
    if json {
        return print_json(&jobs);
    }
    if jobs.is_empty() {
        println!("No jobs in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<38} {:<24} {:<9} {:<8} {:<18} NEXT FIRE",
        "ID", "NAME", "ENABLED", "EXEC", "SCHEDULE"
    );
    for job in jobs {
        let sched = match job.schedule_kind {
            ScheduleKind::Cron => job.cron_expr.as_deref().unwrap_or("-"),
            ScheduleKind::Once => "once",
            ScheduleKind::None => "none",
        };
        let next = job
            .next_fire_at
            .map(|t| t.to_rfc3339())
            .unwrap_or_else(|| "-".into());
        println!(
            "{:<38} {:<24} {:<9} {:<8} {:<18} {}",
            job.id, job.name, job.enabled, job.executor_type, sched, next
        );
    }
    Ok(())
}

pub fn print_triggered_execution(exec: &Execution, json: bool) -> Result<()> {
    if json {
        return print_json(exec);
    }
    println!("Triggered execution {} (status: {})", exec.id, exec.status);
    Ok(())
}

pub fn print_executions(execs: &[Execution], namespace: &str, json: bool) -> Result<()> {
    if json {
        return print_json(&execs);
    }
    if execs.is_empty() {
        println!("No executions in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<38} {:<38} {:<10} {:<10} CREATED AT",
        "EXECUTION ID", "TARGET ID", "TRIGGER", "STATUS"
    );
    for exec in execs {
        println!(
            "{:<38} {:<38} {:<10} {:<10} {}",
            exec.id,
            exec.target_id,
            exec.trigger_kind,
            exec.status,
            exec.created_at.to_rfc3339()
        );
    }
    Ok(())
}

pub fn print_execution_detail(detail: &ExecutionDetailDto, json: bool) -> Result<()> {
    if json {
        return print_json(&serde_json::json!({
            "execution": detail.execution,
            "tasks": detail.tasks,
            "attempts": detail.attempts,
        }));
    }
    println!(
        "Execution: {} ({})",
        detail.execution.id, detail.execution.status
    );
    println!(
        "  Target:  {} {}",
        detail.execution.target_kind, detail.execution.target_id
    );
    println!("  Trigger: {}", detail.execution.trigger_kind);
    if let Some(err) = &detail.execution.error_message {
        println!("  Error:   {err}");
    }
    println!("Tasks ({}):", detail.tasks.len());
    for task in &detail.tasks {
        println!(
            "  {} node={} status={} attempts={}/{}",
            task.id, task.node_key, task.status, task.attempt_count, task.max_attempts
        );
    }
    println!("Attempts ({}):", detail.attempts.len());
    for att in &detail.attempts {
        println!(
            "  {} #{} status={} exit_code={}",
            att.id,
            att.attempt_no,
            att.status,
            att.exit_code
                .map(|c| c.to_string())
                .unwrap_or_else(|| "-".into())
        );
    }
    Ok(())
}

pub fn print_canceled_execution(exec: &Execution, json: bool) -> Result<()> {
    if json {
        return print_json(exec);
    }
    println!("Execution {} status: {}", exec.id, exec.status);
    Ok(())
}

pub fn print_workers(workers: &[Worker], json: bool) -> Result<()> {
    if json {
        return print_json(&workers);
    }
    if workers.is_empty() {
        println!("No workers registered.");
        return Ok(());
    }
    println!(
        "{:<24} {:<12} {:<10} {:<10} {:<16} LAST HEARTBEAT",
        "WORKER KEY", "GROUP", "STATUS", "SLOTS", "EXECUTORS"
    );
    for w in workers {
        let executors = w
            .executors
            .iter()
            .map(|e| e.as_str())
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "{:<24} {:<12} {:<10} {:<10} {:<16} {}",
            w.worker_key,
            w.worker_group,
            w.status,
            format!("{}/{}", w.used_slots, w.max_slots),
            executors,
            w.last_heartbeat_at.to_rfc3339()
        );
    }
    Ok(())
}

pub fn print_log_item(stdout: &mut impl io::Write, item: &LogChunkItem, json: bool) {
    if json {
        if let Ok(line) = serde_json::to_string(item) {
            println!("{line}");
        }
    } else {
        let _ = SchedarClient::write_log_chunk(stdout, item);
    }
}

pub fn print_log_list(
    stdout: &mut impl io::Write,
    items: &[LogChunkItem],
    json: bool,
) -> Result<()> {
    if json {
        return print_json(&items);
    }
    for item in items {
        SchedarClient::write_log_chunk(stdout, item)?;
    }
    Ok(())
}

pub fn print_log_done(status: &str, json: bool) {
    if !json {
        eprintln!("--- attempt finished: {status} ---");
    }
}

pub fn print_secrets(secrets: &[SecretMetadata], namespace: &str, json: bool) -> Result<()> {
    if json {
        return print_json(&secrets);
    }
    if secrets.is_empty() {
        println!("No secrets in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<28} {:<6} {:<30} UPDATED AT",
        "NAME", "VER", "DESCRIPTION"
    );
    for s in secrets {
        println!(
            "{:<28} v{:<5} {:<30} {}",
            s.name,
            s.key_version,
            s.description,
            s.updated_at.to_rfc3339()
        );
    }
    Ok(())
}

pub fn print_secret_meta(secret: &SecretMetadata, json: bool) -> Result<()> {
    if json {
        return print_json(secret);
    }
    println!("Stored secret `{}` (v{})", secret.name, secret.key_version);
    Ok(())
}

pub fn print_alert_channels(channels: &[AlertChannel], namespace: &str, json: bool) -> Result<()> {
    if json {
        return print_json(&channels);
    }
    if channels.is_empty() {
        println!("No alert channels in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<38} {:<20} {:<10} {:<8} {:<8} EVENTS",
        "ID", "NAME", "KIND", "ENABLED", "RETRIES"
    );
    for ch in channels {
        let events = ch
            .events
            .iter()
            .map(|e| e.as_str())
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "{:<38} {:<20} {:<10} {:<8} {:<8} {}",
            ch.id, ch.name, ch.kind, ch.enabled, ch.max_retries, events
        );
    }
    Ok(())
}

pub fn print_alert_channel(channel: &AlertChannel, json: bool) -> Result<()> {
    if json {
        return print_json(channel);
    }
    println!(
        "Created alert channel `{}` ({}, id={})",
        channel.name, channel.kind, channel.id
    );
    Ok(())
}

pub fn print_alert_test_result(res: &TestAlertResultDto, json: bool) -> Result<()> {
    if json {
        return print_json(res);
    }
    if res.delivered {
        println!(
            "Test alert delivered (HTTP {}).",
            res.http_status
                .map(|c| c.to_string())
                .unwrap_or_else(|| "-".into())
        );
    } else {
        println!(
            "Test alert failed (HTTP {}): {}",
            res.http_status
                .map(|c| c.to_string())
                .unwrap_or_else(|| "-".into()),
            res.error.as_deref().unwrap_or("unknown error")
        );
    }
    Ok(())
}

pub fn print_alert_deliveries(
    deliveries: &[AlertDelivery],
    namespace: &str,
    json: bool,
) -> Result<()> {
    if json {
        return print_json(&deliveries);
    }
    if deliveries.is_empty() {
        println!("No alert deliveries in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<38} {:<20} {:<12} {:<8} {:<6} ERROR",
        "ID", "EVENT", "STATUS", "ATTEMPT", "HTTP"
    );
    for d in deliveries {
        println!(
            "{:<38} {:<20} {:<12} {:<8} {:<6} {}",
            d.id,
            d.event_kind,
            d.status,
            format!("{}/{}", d.attempt_count, d.max_attempts),
            d.last_http_status
                .map(|c| c.to_string())
                .unwrap_or_else(|| "-".into()),
            d.last_error.as_deref().unwrap_or("-")
        );
    }
    Ok(())
}

pub fn print_workflows(workflows: &[Workflow], namespace: &str, json: bool) -> Result<()> {
    if json {
        return print_json(&workflows);
    }
    if workflows.is_empty() {
        println!("No workflows in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<38} {:<24} {:<6} {:<9} {:<18} NEXT FIRE",
        "ID", "NAME", "VER", "ENABLED", "SCHEDULE"
    );
    for wf in workflows {
        let sched = match wf.schedule_kind {
            ScheduleKind::Cron => wf.cron_expr.as_deref().unwrap_or("-"),
            ScheduleKind::Once => "once",
            ScheduleKind::None => "none",
        };
        let next = wf
            .next_fire_at
            .map(|t| t.to_rfc3339())
            .unwrap_or_else(|| "-".into());
        println!(
            "{:<38} {:<24} v{:<5} {:<9} {:<18} {}",
            wf.id, wf.name, wf.active_version, wf.enabled, sched, next
        );
    }
    Ok(())
}

pub fn print_workflow_detail(detail: &WorkflowDetailDto, json: bool) -> Result<()> {
    if json {
        return print_json(detail);
    }
    println!(
        "Workflow: {} ({}, v{})",
        detail.workflow.name, detail.workflow.id, detail.active_version.version
    );
    println!("  Enabled:  {}", detail.workflow.enabled);
    println!("  Policy:   {}", detail.workflow.concurrency_policy);
    println!("  Checksum: {}", detail.active_version.checksum);
    let node_count = detail
        .active_version
        .dag_json
        .get("nodes")
        .and_then(|v| v.as_array())
        .map_or(0, Vec::len);
    let edge_count = detail
        .active_version
        .dag_json
        .get("edges")
        .and_then(|v| v.as_array())
        .map_or(0, Vec::len);
    println!("  DAG:      {node_count} node(s), {edge_count} edge(s)");
    Ok(())
}

pub fn print_workflow_versions(versions: &[WorkflowVersion], json: bool) -> Result<()> {
    if json {
        return print_json(&versions);
    }
    if versions.is_empty() {
        println!("No workflow versions found.");
        return Ok(());
    }
    println!(
        "{:<6} {:<18} {:<16} CREATED AT",
        "VER", "CHECKSUM", "CREATED BY"
    );
    for v in versions {
        let short_sum = if v.checksum.len() > 16 {
            &v.checksum[..16]
        } else {
            &v.checksum
        };
        println!(
            "v{:<5} {:<18} {:<16} {}",
            v.version,
            short_sum,
            v.created_by,
            v.created_at.to_rfc3339()
        );
    }
    Ok(())
}

pub fn print_backfills(backfills: &[Backfill], namespace: &str, json: bool) -> Result<()> {
    if json {
        return print_json(&backfills);
    }
    if backfills.is_empty() {
        println!("No backfills in namespace `{namespace}`.");
        return Ok(());
    }
    println!(
        "{:<38} {:<10} {:<10} {:<10} {:<12} CREATED AT",
        "ID", "TARGET", "STATUS", "PROGRESS", "SKIP/FAIL"
    );
    for bf in backfills {
        println!(
            "{:<38} {:<10} {:<10} {:<10} {:<12} {}",
            bf.id,
            bf.target_kind,
            bf.status,
            format!("{}/{}", bf.next_slot_index, bf.total_slots),
            format!("{}/{}", bf.skipped_slots, bf.failed_slots),
            bf.created_at.to_rfc3339()
        );
    }
    Ok(())
}

pub fn print_backfill(bf: &Backfill, json: bool) -> Result<()> {
    if json {
        return print_json(bf);
    }
    println!("Backfill: {} ({})", bf.id, bf.status);
    println!("  Target:   {} {}", bf.target_kind, bf.target_id);
    println!(
        "  Window:   {} .. {}",
        bf.start_time.to_rfc3339(),
        bf.end_time.to_rfc3339()
    );
    println!(
        "  Slots:    {}/{} scheduled (completed={}, failed={}, skipped={})",
        bf.next_slot_index, bf.total_slots, bf.completed_slots, bf.failed_slots, bf.skipped_slots
    );
    Ok(())
}

pub fn print_worker_status(worker: &Worker, json: bool) -> Result<()> {
    if json {
        return print_json(worker);
    }
    println!(
        "Worker {} ({}) status: {}",
        worker.worker_key, worker.id, worker.status
    );
    Ok(())
}

pub fn print_reconcile_plan(plan: &schedar_core::ReconcilePlan, json: bool) -> Result<()> {
    if json {
        return print_json(plan);
    }
    for entry in &plan.entries {
        match &entry.action {
            schedar_core::PlanAction::Create => {
                println!(
                    "+ {} {}/{} (create)",
                    entry.kind, entry.namespace, entry.name
                );
            }
            schedar_core::PlanAction::Update { changes } => {
                println!(
                    "~ {} {}/{} (update)",
                    entry.kind, entry.namespace, entry.name
                );
                for ch in changes {
                    let before = ch
                        .before
                        .as_ref()
                        .map(|v| serde_json::to_string(v).unwrap_or_default())
                        .unwrap_or_else(|| "<none>".into());
                    let after = ch
                        .after
                        .as_ref()
                        .map(|v| serde_json::to_string(v).unwrap_or_default())
                        .unwrap_or_else(|| "<none>".into());
                    println!("    {}: {} -> {}", ch.path, before, after);
                }
            }
            schedar_core::PlanAction::Delete => {
                println!(
                    "- {} {}/{} (delete)",
                    entry.kind, entry.namespace, entry.name
                );
            }
            schedar_core::PlanAction::Unchanged => {
                println!(
                    "= {} {}/{} (unchanged)",
                    entry.kind, entry.namespace, entry.name
                );
            }
        }
        for note in &entry.notes {
            println!("    note: {note}");
        }
    }
    println!(
        "Summary: {} to create, {} to update, {} to delete, {} unchanged.",
        plan.summary.create, plan.summary.update, plan.summary.delete, plan.summary.unchanged
    );
    Ok(())
}

pub fn print_apply_report(report: &crate::gitops::ApplyReport, json: bool) -> Result<()> {
    if json {
        return print_json(report);
    }
    if report.dry_run {
        println!("[dry-run] No changes were applied.");
    }
    print_reconcile_plan(&report.plan, false)?;
    if !report.created_webhook_tokens.is_empty() {
        println!("\nCreated webhook trigger tokens (shown once):");
        for tok in &report.created_webhook_tokens {
            println!(
                "  {}/{} (id={}): {}",
                tok.namespace, tok.name, tok.id, tok.token
            );
        }
    }
    Ok(())
}
