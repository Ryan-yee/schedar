//! SQLite row decoding helpers.

use schedar_core::{
    Execution, Job, Namespace, SchedulerNode, TaskAttempt, TaskInstance, TaskLogChunk, Worker,
    Workflow, WorkflowVersion,
};
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::common::{
    ms_to_dt, opt_ms_to_dt, parse_enum, parse_executor_vec, parse_json, parse_opt_json,
    parse_opt_uuid, parse_string_vec, parse_uuid,
};
use crate::error::StorageResult;

pub(super) fn row_to_namespace(row: &SqliteRow) -> StorageResult<Namespace> {
    Ok(Namespace {
        id: parse_uuid("namespaces.id", row.try_get("id")?)?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        created_at: ms_to_dt("namespaces.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("namespaces.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) fn row_to_job(row: &SqliteRow) -> StorageResult<Job> {
    let enabled: i64 = row.try_get("enabled")?;
    let schedule_kind: String = row.try_get("schedule_kind")?;
    let misfire_policy: String = row.try_get("misfire_policy")?;
    let concurrency_policy: String = row.try_get("concurrency_policy")?;
    let executor_type: String = row.try_get("executor_type")?;
    let executor_config: String = row.try_get("executor_config")?;
    let default_params: String = row.try_get("default_params")?;
    let secret_refs: String = row.try_get("secret_refs")?;
    let dispatch_mode: String = row.try_get("dispatch_mode")?;
    let target_tags: String = row.try_get("target_tags")?;

    Ok(Job {
        id: parse_uuid("jobs.id", row.try_get("id")?)?,
        namespace_id: parse_uuid("jobs.namespace_id", row.try_get("namespace_id")?)?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        enabled: enabled != 0,
        schedule_kind: parse_enum("jobs.schedule_kind", &schedule_kind)?,
        cron_expr: row.try_get("cron_expr")?,
        timezone: row.try_get("timezone")?,
        run_at: opt_ms_to_dt("jobs.run_at", row.try_get("run_at")?)?,
        next_fire_at: opt_ms_to_dt("jobs.next_fire_at", row.try_get("next_fire_at")?)?,
        misfire_policy: parse_enum("jobs.misfire_policy", &misfire_policy)?,
        misfire_grace_ms: row.try_get::<i64, _>("misfire_grace_ms")? as i32,
        max_misfire_catchup: row.try_get::<i64, _>("max_misfire_catchup")? as i32,
        concurrency_policy: parse_enum("jobs.concurrency_policy", &concurrency_policy)?,
        executor_type: parse_enum("jobs.executor_type", &executor_type)?,
        executor_config: parse_json("jobs.executor_config", &executor_config)?,
        default_params: parse_json("jobs.default_params", &default_params)?,
        secret_refs: parse_string_vec("jobs.secret_refs", &secret_refs)?,
        dispatch_mode: parse_enum("jobs.dispatch_mode", &dispatch_mode)?,
        shard_total: row.try_get::<i64, _>("shard_total")? as i32,
        target_group: row.try_get("target_group")?,
        target_tags: parse_string_vec("jobs.target_tags", &target_tags)?,
        priority: row.try_get::<i64, _>("priority")? as i32,
        timeout_ms: row.try_get("timeout_ms")?,
        max_attempts: row.try_get::<i64, _>("max_attempts")? as i32,
        retry_backoff_ms: row.try_get("retry_backoff_ms")?,
        retry_backoff_factor: row.try_get("retry_backoff_factor")?,
        retry_max_backoff_ms: row.try_get("retry_max_backoff_ms")?,
        claim_owner: row.try_get("claim_owner")?,
        claim_until: opt_ms_to_dt("jobs.claim_until", row.try_get("claim_until")?)?,
        last_fired_at: opt_ms_to_dt("jobs.last_fired_at", row.try_get("last_fired_at")?)?,
        created_at: ms_to_dt("jobs.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("jobs.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) fn row_to_execution(row: &SqliteRow) -> StorageResult<Execution> {
    let target_kind: String = row.try_get("target_kind")?;
    let trigger_kind: String = row.try_get("trigger_kind")?;
    let status: String = row.try_get("status")?;
    let params_json: String = row.try_get("params_json")?;
    let context_json: String = row.try_get("context_json")?;
    let workflow_version: Option<i64> = row.try_get("workflow_version")?;

    Ok(Execution {
        id: parse_uuid("executions.id", row.try_get("id")?)?,
        namespace_id: parse_uuid("executions.namespace_id", row.try_get("namespace_id")?)?,
        target_kind: parse_enum("executions.target_kind", &target_kind)?,
        target_id: parse_uuid("executions.target_id", row.try_get("target_id")?)?,
        workflow_version: workflow_version.map(|v| v as i32),
        parent_execution_id: parse_opt_uuid(
            "executions.parent_execution_id",
            row.try_get("parent_execution_id")?,
        )?,
        backfill_id: parse_opt_uuid("executions.backfill_id", row.try_get("backfill_id")?)?,
        trigger_kind: parse_enum("executions.trigger_kind", &trigger_kind)?,
        scheduled_time: opt_ms_to_dt("executions.scheduled_time", row.try_get("scheduled_time")?)?,
        status: parse_enum("executions.status", &status)?,
        params_json: parse_json("executions.params_json", &params_json)?,
        context_json: parse_json("executions.context_json", &context_json)?,
        timeout_ms: row.try_get("timeout_ms")?,
        traceparent: row.try_get("traceparent")?,
        error_message: row.try_get("error_message")?,
        cancel_requested_at: opt_ms_to_dt(
            "executions.cancel_requested_at",
            row.try_get("cancel_requested_at")?,
        )?,
        started_at: opt_ms_to_dt("executions.started_at", row.try_get("started_at")?)?,
        finished_at: opt_ms_to_dt("executions.finished_at", row.try_get("finished_at")?)?,
        created_at: ms_to_dt("executions.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("executions.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) fn row_to_task_instance(row: &SqliteRow) -> StorageResult<TaskInstance> {
    let parent_raw: String = row.try_get("parent_task_id")?;
    let parent_task_id = if parent_raw.is_empty() {
        None
    } else {
        Some(parse_uuid("task_instances.parent_task_id", &parent_raw)?)
    };
    let task_role: String = row.try_get("task_role")?;
    let executor_type: String = row.try_get("executor_type")?;
    let executor_config: String = row.try_get("executor_config")?;
    let params_json: String = row.try_get("params_json")?;
    let secret_refs: String = row.try_get("secret_refs")?;
    let target_tags: String = row.try_get("target_tags")?;
    let status: String = row.try_get("status")?;
    let output_json: Option<String> = row.try_get("output_json")?;

    Ok(TaskInstance {
        id: parse_uuid("task_instances.id", row.try_get("id")?)?,
        execution_id: parse_uuid("task_instances.execution_id", row.try_get("execution_id")?)?,
        namespace_id: parse_uuid("task_instances.namespace_id", row.try_get("namespace_id")?)?,
        node_key: row.try_get("node_key")?,
        parent_task_id,
        spawn_batch_id: row.try_get("spawn_batch_id")?,
        task_role: parse_enum("task_instances.task_role", &task_role)?,
        shard_index: row.try_get::<i64, _>("shard_index")? as i32,
        shard_total: row.try_get::<i64, _>("shard_total")? as i32,
        pinned_worker_id: parse_opt_uuid(
            "task_instances.pinned_worker_id",
            row.try_get("pinned_worker_id")?,
        )?,
        executor_type: parse_enum("task_instances.executor_type", &executor_type)?,
        executor_config: parse_json("task_instances.executor_config", &executor_config)?,
        params_json: parse_json("task_instances.params_json", &params_json)?,
        secret_refs: parse_string_vec("task_instances.secret_refs", &secret_refs)?,
        target_group: row.try_get("target_group")?,
        target_tags: parse_string_vec("task_instances.target_tags", &target_tags)?,
        priority: row.try_get::<i64, _>("priority")? as i32,
        timeout_ms: row.try_get("timeout_ms")?,
        status: parse_enum("task_instances.status", &status)?,
        attempt_count: row.try_get::<i64, _>("attempt_count")? as i32,
        max_attempts: row.try_get::<i64, _>("max_attempts")? as i32,
        retry_backoff_ms: row.try_get("retry_backoff_ms")?,
        retry_backoff_factor: row.try_get("retry_backoff_factor")?,
        retry_max_backoff_ms: row.try_get("retry_max_backoff_ms")?,
        current_attempt_id: parse_opt_uuid(
            "task_instances.current_attempt_id",
            row.try_get("current_attempt_id")?,
        )?,
        leased_worker_id: parse_opt_uuid(
            "task_instances.leased_worker_id",
            row.try_get("leased_worker_id")?,
        )?,
        lease_expires_at: opt_ms_to_dt(
            "task_instances.lease_expires_at",
            row.try_get("lease_expires_at")?,
        )?,
        ready_at: ms_to_dt("task_instances.ready_at", row.try_get("ready_at")?)?,
        cancel_requested_at: opt_ms_to_dt(
            "task_instances.cancel_requested_at",
            row.try_get("cancel_requested_at")?,
        )?,
        output_json: parse_opt_json("task_instances.output_json", output_json)?,
        error_code: row.try_get("error_code")?,
        error_message: row.try_get("error_message")?,
        progress_percent: row.try_get::<i64, _>("progress_percent")? as i32,
        progress_message: row.try_get("progress_message")?,
        reused_from_attempt_id: parse_opt_uuid(
            "task_instances.reused_from_attempt_id",
            row.try_get("reused_from_attempt_id")?,
        )?,
        started_at: opt_ms_to_dt("task_instances.started_at", row.try_get("started_at")?)?,
        finished_at: opt_ms_to_dt("task_instances.finished_at", row.try_get("finished_at")?)?,
        created_at: ms_to_dt("task_instances.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("task_instances.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) fn row_to_task_attempt(row: &SqliteRow) -> StorageResult<TaskAttempt> {
    let status: String = row.try_get("status")?;
    let exit_code: Option<i64> = row.try_get("exit_code")?;
    let output_json: Option<String> = row.try_get("output_json")?;
    let metrics_json: Option<String> = row.try_get("metrics_json")?;
    let log_truncated: i64 = row.try_get("log_truncated")?;

    Ok(TaskAttempt {
        id: parse_uuid("task_attempts.id", row.try_get("id")?)?,
        task_instance_id: parse_uuid(
            "task_attempts.task_instance_id",
            row.try_get("task_instance_id")?,
        )?,
        execution_id: parse_uuid("task_attempts.execution_id", row.try_get("execution_id")?)?,
        attempt_no: row.try_get::<i64, _>("attempt_no")? as i32,
        worker_id: parse_opt_uuid("task_attempts.worker_id", row.try_get("worker_id")?)?,
        scheduler_id: row.try_get("scheduler_id")?,
        status: parse_enum("task_attempts.status", &status)?,
        exit_code: exit_code.map(|v| v as i32),
        error_code: row.try_get("error_code")?,
        error_message: row.try_get("error_message")?,
        output_json: parse_opt_json("task_attempts.output_json", output_json)?,
        metrics_json: parse_opt_json("task_attempts.metrics_json", metrics_json)?,
        log_uri: row.try_get("log_uri")?,
        log_bytes: row.try_get("log_bytes")?,
        log_truncated: log_truncated != 0,
        lease_expires_at: opt_ms_to_dt(
            "task_attempts.lease_expires_at",
            row.try_get("lease_expires_at")?,
        )?,
        dispatched_at: ms_to_dt("task_attempts.dispatched_at", row.try_get("dispatched_at")?)?,
        started_at: opt_ms_to_dt("task_attempts.started_at", row.try_get("started_at")?)?,
        finished_at: opt_ms_to_dt("task_attempts.finished_at", row.try_get("finished_at")?)?,
    })
}

pub(super) fn row_to_worker(row: &SqliteRow) -> StorageResult<Worker> {
    let tags: String = row.try_get("tags")?;
    let executors: String = row.try_get("executors")?;
    let capabilities: String = row.try_get("capabilities")?;
    let status: String = row.try_get("status")?;
    let metrics_json: String = row.try_get("metrics_json")?;

    Ok(Worker {
        id: parse_uuid("workers.id", row.try_get("id")?)?,
        worker_key: row.try_get("worker_key")?,
        worker_group: row.try_get("worker_group")?,
        hostname: row.try_get("hostname")?,
        ip_addr: row.try_get("ip_addr")?,
        tags: parse_string_vec("workers.tags", &tags)?,
        executors: parse_executor_vec("workers.executors", &executors)?,
        capabilities: parse_string_vec("workers.capabilities", &capabilities)?,
        version: row.try_get("version")?,
        max_slots: row.try_get::<i64, _>("max_slots")? as i32,
        used_slots: row.try_get::<i64, _>("used_slots")? as i32,
        status: parse_enum("workers.status", &status)?,
        connected_scheduler: row.try_get("connected_scheduler")?,
        last_heartbeat_at: ms_to_dt(
            "workers.last_heartbeat_at",
            row.try_get("last_heartbeat_at")?,
        )?,
        metrics_json: parse_json("workers.metrics_json", &metrics_json)?,
        registered_at: ms_to_dt("workers.registered_at", row.try_get("registered_at")?)?,
        updated_at: ms_to_dt("workers.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) fn row_to_log_chunk(row: &SqliteRow) -> StorageResult<TaskLogChunk> {
    let stream: String = row.try_get("stream")?;
    Ok(TaskLogChunk {
        attempt_id: parse_uuid("task_log_chunks.attempt_id", row.try_get("attempt_id")?)?,
        seq: row.try_get("seq")?,
        stream: parse_enum("task_log_chunks.stream", &stream)?,
        data: row.try_get("data")?,
        ts: ms_to_dt("task_log_chunks.ts", row.try_get("ts")?)?,
    })
}

pub(super) fn row_to_scheduler_node(row: &SqliteRow) -> StorageResult<SchedulerNode> {
    let status: String = row.try_get("status")?;
    Ok(SchedulerNode {
        id: row.try_get("id")?,
        advertise_addr: row.try_get("advertise_addr")?,
        status: parse_enum("scheduler_nodes.status", &status)?,
        version: row.try_get("version")?,
        started_at: ms_to_dt("scheduler_nodes.started_at", row.try_get("started_at")?)?,
        last_heartbeat_at: ms_to_dt(
            "scheduler_nodes.last_heartbeat_at",
            row.try_get("last_heartbeat_at")?,
        )?,
    })
}

pub(super) fn row_to_workflow(row: &SqliteRow) -> StorageResult<Workflow> {
    let enabled: i64 = row.try_get("enabled")?;
    let schedule_kind: String = row.try_get("schedule_kind")?;
    let misfire_policy: String = row.try_get("misfire_policy")?;
    let concurrency_policy: String = row.try_get("concurrency_policy")?;

    Ok(Workflow {
        id: parse_uuid("workflows.id", row.try_get("id")?)?,
        namespace_id: parse_uuid("workflows.namespace_id", row.try_get("namespace_id")?)?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        enabled: enabled != 0,
        active_version: row.try_get::<i64, _>("active_version")? as i32,
        schedule_kind: parse_enum("workflows.schedule_kind", &schedule_kind)?,
        cron_expr: row.try_get("cron_expr")?,
        timezone: row.try_get("timezone")?,
        run_at: opt_ms_to_dt("workflows.run_at", row.try_get("run_at")?)?,
        next_fire_at: opt_ms_to_dt("workflows.next_fire_at", row.try_get("next_fire_at")?)?,
        misfire_policy: parse_enum("workflows.misfire_policy", &misfire_policy)?,
        misfire_grace_ms: row.try_get::<i64, _>("misfire_grace_ms")? as i32,
        max_misfire_catchup: row.try_get::<i64, _>("max_misfire_catchup")? as i32,
        concurrency_policy: parse_enum("workflows.concurrency_policy", &concurrency_policy)?,
        claim_owner: row.try_get("claim_owner")?,
        claim_until: opt_ms_to_dt("workflows.claim_until", row.try_get("claim_until")?)?,
        last_fired_at: opt_ms_to_dt("workflows.last_fired_at", row.try_get("last_fired_at")?)?,
        created_at: ms_to_dt("workflows.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("workflows.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) fn row_to_workflow_version(row: &SqliteRow) -> StorageResult<WorkflowVersion> {
    let dag_raw: String = row.try_get("dag_json")?;
    Ok(WorkflowVersion {
        id: parse_uuid("workflow_versions.id", row.try_get("id")?)?,
        workflow_id: parse_uuid("workflow_versions.workflow_id", row.try_get("workflow_id")?)?,
        version: row.try_get::<i64, _>("version")? as i32,
        dag_json: parse_json("workflow_versions.dag_json", &dag_raw)?,
        checksum: row.try_get("checksum")?,
        created_by: row.try_get("created_by")?,
        created_at: ms_to_dt("workflow_versions.created_at", row.try_get("created_at")?)?,
    })
}
