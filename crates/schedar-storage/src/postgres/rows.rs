//! PostgreSQL row decoding helpers.

use schedar_core::{
    Execution, ExecutorType, Job, Namespace, SchedulerNode, TaskAttempt, TaskInstance,
    TaskLogChunk, Worker, Workflow, WorkflowVersion,
};
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::common::parse_enum;
use crate::error::StorageResult;

pub(super) fn row_to_namespace(row: &PgRow) -> StorageResult<Namespace> {
    Ok(Namespace {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn row_to_job(row: &PgRow) -> StorageResult<Job> {
    let schedule_kind: String = row.try_get("schedule_kind")?;
    let misfire_policy: String = row.try_get("misfire_policy")?;
    let concurrency_policy: String = row.try_get("concurrency_policy")?;
    let executor_type: String = row.try_get("executor_type")?;
    let dispatch_mode: String = row.try_get("dispatch_mode")?;

    Ok(Job {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        enabled: row.try_get("enabled")?,
        schedule_kind: parse_enum("jobs.schedule_kind", &schedule_kind)?,
        cron_expr: row.try_get("cron_expr")?,
        timezone: row.try_get("timezone")?,
        run_at: row.try_get("run_at")?,
        next_fire_at: row.try_get("next_fire_at")?,
        misfire_policy: parse_enum("jobs.misfire_policy", &misfire_policy)?,
        misfire_grace_ms: row.try_get("misfire_grace_ms")?,
        max_misfire_catchup: row.try_get("max_misfire_catchup")?,
        concurrency_policy: parse_enum("jobs.concurrency_policy", &concurrency_policy)?,
        executor_type: parse_enum("jobs.executor_type", &executor_type)?,
        executor_config: row.try_get("executor_config")?,
        default_params: row.try_get("default_params")?,
        secret_refs: row.try_get("secret_refs")?,
        dispatch_mode: parse_enum("jobs.dispatch_mode", &dispatch_mode)?,
        shard_total: row.try_get("shard_total")?,
        target_group: row.try_get("target_group")?,
        target_tags: row.try_get("target_tags")?,
        priority: row.try_get("priority")?,
        timeout_ms: row.try_get("timeout_ms")?,
        max_attempts: row.try_get("max_attempts")?,
        retry_backoff_ms: row.try_get("retry_backoff_ms")?,
        retry_backoff_factor: row.try_get("retry_backoff_factor")?,
        retry_max_backoff_ms: row.try_get("retry_max_backoff_ms")?,
        claim_owner: row.try_get("claim_owner")?,
        claim_until: row.try_get("claim_until")?,
        last_fired_at: row.try_get("last_fired_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn row_to_execution(row: &PgRow) -> StorageResult<Execution> {
    let target_kind: String = row.try_get("target_kind")?;
    let trigger_kind: String = row.try_get("trigger_kind")?;
    let status: String = row.try_get("status")?;

    Ok(Execution {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        target_kind: parse_enum("executions.target_kind", &target_kind)?,
        target_id: row.try_get("target_id")?,
        workflow_version: row.try_get("workflow_version")?,
        parent_execution_id: row.try_get("parent_execution_id")?,
        backfill_id: row.try_get("backfill_id")?,
        trigger_kind: parse_enum("executions.trigger_kind", &trigger_kind)?,
        scheduled_time: row.try_get("scheduled_time")?,
        status: parse_enum("executions.status", &status)?,
        params_json: row.try_get("params_json")?,
        context_json: row.try_get("context_json")?,
        timeout_ms: row.try_get("timeout_ms")?,
        traceparent: row.try_get("traceparent")?,
        error_message: row.try_get("error_message")?,
        cancel_requested_at: row.try_get("cancel_requested_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn row_to_task_instance(row: &PgRow) -> StorageResult<TaskInstance> {
    let task_role: String = row.try_get("task_role")?;
    let executor_type: String = row.try_get("executor_type")?;
    let status: String = row.try_get("status")?;

    Ok(TaskInstance {
        id: row.try_get("id")?,
        execution_id: row.try_get("execution_id")?,
        namespace_id: row.try_get("namespace_id")?,
        node_key: row.try_get("node_key")?,
        parent_task_id: row.try_get("parent_task_id")?,
        spawn_batch_id: row.try_get("spawn_batch_id")?,
        task_role: parse_enum("task_instances.task_role", &task_role)?,
        shard_index: row.try_get("shard_index")?,
        shard_total: row.try_get("shard_total")?,
        pinned_worker_id: row.try_get("pinned_worker_id")?,
        executor_type: parse_enum("task_instances.executor_type", &executor_type)?,
        executor_config: row.try_get("executor_config")?,
        params_json: row.try_get("params_json")?,
        secret_refs: row.try_get("secret_refs")?,
        target_group: row.try_get("target_group")?,
        target_tags: row.try_get("target_tags")?,
        priority: row.try_get("priority")?,
        timeout_ms: row.try_get("timeout_ms")?,
        status: parse_enum("task_instances.status", &status)?,
        attempt_count: row.try_get("attempt_count")?,
        max_attempts: row.try_get("max_attempts")?,
        retry_backoff_ms: row.try_get("retry_backoff_ms")?,
        retry_backoff_factor: row.try_get("retry_backoff_factor")?,
        retry_max_backoff_ms: row.try_get("retry_max_backoff_ms")?,
        current_attempt_id: row.try_get("current_attempt_id")?,
        leased_worker_id: row.try_get("leased_worker_id")?,
        lease_expires_at: row.try_get("lease_expires_at")?,
        ready_at: row.try_get("ready_at")?,
        cancel_requested_at: row.try_get("cancel_requested_at")?,
        output_json: row.try_get("output_json")?,
        error_code: row.try_get("error_code")?,
        error_message: row.try_get("error_message")?,
        progress_percent: row.try_get("progress_percent")?,
        progress_message: row.try_get("progress_message")?,
        reused_from_attempt_id: row.try_get("reused_from_attempt_id")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn row_to_task_attempt(row: &PgRow) -> StorageResult<TaskAttempt> {
    let status: String = row.try_get("status")?;

    Ok(TaskAttempt {
        id: row.try_get("id")?,
        task_instance_id: row.try_get("task_instance_id")?,
        execution_id: row.try_get("execution_id")?,
        attempt_no: row.try_get("attempt_no")?,
        worker_id: row.try_get("worker_id")?,
        scheduler_id: row.try_get("scheduler_id")?,
        status: parse_enum("task_attempts.status", &status)?,
        exit_code: row.try_get("exit_code")?,
        error_code: row.try_get("error_code")?,
        error_message: row.try_get("error_message")?,
        output_json: row.try_get("output_json")?,
        metrics_json: row.try_get("metrics_json")?,
        log_uri: row.try_get("log_uri")?,
        log_bytes: row.try_get("log_bytes")?,
        log_truncated: row.try_get("log_truncated")?,
        lease_expires_at: row.try_get("lease_expires_at")?,
        dispatched_at: row.try_get("dispatched_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}

pub(super) fn row_to_worker(row: &PgRow) -> StorageResult<Worker> {
    let executors_raw: Vec<String> = row.try_get("executors")?;
    let executors = executors_raw
        .iter()
        .map(|s| parse_enum("workers.executors", s))
        .collect::<StorageResult<Vec<ExecutorType>>>()?;
    let status: String = row.try_get("status")?;

    Ok(Worker {
        id: row.try_get("id")?,
        worker_key: row.try_get("worker_key")?,
        worker_group: row.try_get("worker_group")?,
        hostname: row.try_get("hostname")?,
        ip_addr: row.try_get("ip_addr")?,
        tags: row.try_get("tags")?,
        executors,
        capabilities: row.try_get("capabilities")?,
        version: row.try_get("version")?,
        max_slots: row.try_get("max_slots")?,
        used_slots: row.try_get("used_slots")?,
        status: parse_enum("workers.status", &status)?,
        connected_scheduler: row.try_get("connected_scheduler")?,
        last_heartbeat_at: row.try_get("last_heartbeat_at")?,
        metrics_json: row.try_get("metrics_json")?,
        registered_at: row.try_get("registered_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn row_to_log_chunk(row: &PgRow) -> StorageResult<TaskLogChunk> {
    let stream: String = row.try_get("stream")?;
    Ok(TaskLogChunk {
        attempt_id: row.try_get("attempt_id")?,
        seq: row.try_get("seq")?,
        stream: parse_enum("task_log_chunks.stream", &stream)?,
        data: row.try_get("data")?,
        ts: row.try_get("ts")?,
    })
}

pub(super) fn row_to_scheduler_node(row: &PgRow) -> StorageResult<SchedulerNode> {
    let status: String = row.try_get("status")?;
    Ok(SchedulerNode {
        id: row.try_get("id")?,
        advertise_addr: row.try_get("advertise_addr")?,
        status: parse_enum("scheduler_nodes.status", &status)?,
        version: row.try_get("version")?,
        started_at: row.try_get("started_at")?,
        last_heartbeat_at: row.try_get("last_heartbeat_at")?,
    })
}

pub(super) fn row_to_workflow(row: &PgRow) -> StorageResult<Workflow> {
    let schedule_kind: String = row.try_get("schedule_kind")?;
    let misfire_policy: String = row.try_get("misfire_policy")?;
    let concurrency_policy: String = row.try_get("concurrency_policy")?;

    Ok(Workflow {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        enabled: row.try_get("enabled")?,
        active_version: row.try_get("active_version")?,
        schedule_kind: parse_enum("workflows.schedule_kind", &schedule_kind)?,
        cron_expr: row.try_get("cron_expr")?,
        timezone: row.try_get("timezone")?,
        run_at: row.try_get("run_at")?,
        next_fire_at: row.try_get("next_fire_at")?,
        misfire_policy: parse_enum("workflows.misfire_policy", &misfire_policy)?,
        misfire_grace_ms: row.try_get("misfire_grace_ms")?,
        max_misfire_catchup: row.try_get("max_misfire_catchup")?,
        concurrency_policy: parse_enum("workflows.concurrency_policy", &concurrency_policy)?,
        claim_owner: row.try_get("claim_owner")?,
        claim_until: row.try_get("claim_until")?,
        last_fired_at: row.try_get("last_fired_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) fn row_to_workflow_version(row: &PgRow) -> StorageResult<WorkflowVersion> {
    Ok(WorkflowVersion {
        id: row.try_get("id")?,
        workflow_id: row.try_get("workflow_id")?,
        version: row.try_get("version")?,
        dag_json: row.try_get("dag_json")?,
        checksum: row.try_get("checksum")?,
        created_by: row.try_get("created_by")?,
        created_at: row.try_get("created_at")?,
    })
}
