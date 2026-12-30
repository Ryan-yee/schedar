//! SQLite workflow CRUD and immutable version snapshot management.

use chrono::{DateTime, Utc};
use schedar_core::{dag_checksum, Workflow, WorkflowVersion};
use uuid::Uuid;

use crate::common::{apply_update_workflow, validate_create_workflow};
use crate::error::{StorageError, StorageResult};
use crate::sqlite::rows::{row_to_workflow, row_to_workflow_version};
use crate::sqlite::{map_sqlite_conflict, SqliteStore};
use crate::traits::{CreateWorkflow, UpdateWorkflow, WorkflowDetail, WorkflowFilter};

pub(in crate::sqlite) async fn create_workflow(
    store: &SqliteStore,
    req: CreateWorkflow,
) -> StorageResult<WorkflowDetail> {
    validate_create_workflow(&req)?;
    let wf_id = Uuid::now_v7();
    let ver_id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();
    let checksum = dag_checksum(&req.dag);
    let dag_str = serde_json::to_string(&req.dag)?;
    let created_by = if req.created_by.trim().is_empty() {
        "system"
    } else {
        req.created_by.trim()
    };

    let mut tx = store.begin_immediate().await?;
    sqlx::query(
        r#"
        INSERT INTO workflows (
            id, namespace_id, name, description, enabled, active_version,
            schedule_kind, cron_expr, timezone, run_at, next_fire_at,
            misfire_policy, misfire_grace_ms, max_misfire_catchup, concurrency_policy,
            created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(wf_id.to_string())
    .bind(req.namespace_id.to_string())
    .bind(req.name.trim())
    .bind(&req.description)
    .bind(if req.enabled { 1_i64 } else { 0_i64 })
    .bind(req.schedule_kind.as_str())
    .bind(&req.cron_expr)
    .bind(&req.timezone)
    .bind(req.run_at.map(|t| t.timestamp_millis()))
    .bind(req.next_fire_at.map(|t| t.timestamp_millis()))
    .bind(req.misfire_policy.as_str())
    .bind(req.misfire_grace_ms)
    .bind(req.max_misfire_catchup)
    .bind(req.concurrency_policy.as_str())
    .bind(now_ms)
    .bind(now_ms)
    .execute(&mut *tx)
    .await
    .map_err(|e| map_sqlite_conflict(e, "workflow already exists"))?;

    sqlx::query(
        r#"
        INSERT INTO workflow_versions (id, workflow_id, version, dag_json, checksum, created_by, created_at)
        VALUES (?, ?, 1, ?, ?, ?, ?)
        "#,
    )
    .bind(ver_id.to_string())
    .bind(wf_id.to_string())
    .bind(&dag_str)
    .bind(&checksum)
    .bind(created_by)
    .bind(now_ms)
    .execute(&mut *tx)
    .await?;

    let wf_row = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(wf_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    let ver_row = sqlx::query("SELECT * FROM workflow_versions WHERE id = ?")
        .bind(ver_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;

    Ok(WorkflowDetail {
        workflow: row_to_workflow(&wf_row)?,
        active_version: row_to_workflow_version(&ver_row)?,
    })
}

pub(in crate::sqlite) async fn get_workflow(
    store: &SqliteStore,
    workflow_id: Uuid,
) -> StorageResult<Option<WorkflowDetail>> {
    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
        .fetch_optional(store.read_pool())
        .await?
    else {
        return Ok(None);
    };
    let workflow = row_to_workflow(&wf_row)?;
    let ver_row =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = ? AND version = ?")
            .bind(workflow_id.to_string())
            .bind(workflow.active_version)
            .fetch_one(store.read_pool())
            .await?;
    Ok(Some(WorkflowDetail {
        workflow,
        active_version: row_to_workflow_version(&ver_row)?,
    }))
}

pub(in crate::sqlite) async fn list_workflows(
    store: &SqliteStore,
    filter: WorkflowFilter,
) -> StorageResult<Vec<Workflow>> {
    let limit = filter.limit.unwrap_or(50).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let ns = filter.namespace_id.map(|id| id.to_string());
    let enabled = filter.enabled.map(|v| if v { 1_i64 } else { 0_i64 });
    let name_like = filter.name_contains.map(|s| format!("%{s}%"));

    let rows = sqlx::query(
        r#"
        SELECT * FROM workflows
        WHERE (? IS NULL OR namespace_id = ?)
          AND (? IS NULL OR enabled = ?)
          AND (? IS NULL OR name LIKE ?)
        ORDER BY created_at DESC
        LIMIT ? OFFSET ?
        "#,
    )
    .bind(&ns)
    .bind(&ns)
    .bind(enabled)
    .bind(enabled)
    .bind(&name_like)
    .bind(&name_like)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.read_pool())
    .await?;

    rows.iter().map(row_to_workflow).collect()
}

pub(in crate::sqlite) async fn list_workflow_versions(
    store: &SqliteStore,
    workflow_id: Uuid,
) -> StorageResult<Vec<WorkflowVersion>> {
    let rows =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = ? ORDER BY version DESC")
            .bind(workflow_id.to_string())
            .fetch_all(store.read_pool())
            .await?;
    rows.iter().map(row_to_workflow_version).collect()
}

pub(in crate::sqlite) async fn update_workflow(
    store: &SqliteStore,
    workflow_id: Uuid,
    req: UpdateWorkflow,
) -> StorageResult<WorkflowDetail> {
    let now_ms = Utc::now().timestamp_millis();
    let mut tx = store.begin_immediate().await?;
    let wf_row = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow",
            id: workflow_id.to_string(),
        })?;
    let mut wf = row_to_workflow(&wf_row)?;
    apply_update_workflow(&mut wf, &req)?;

    let cur_ver_row =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = ? AND version = ?")
            .bind(workflow_id.to_string())
            .bind(wf.active_version)
            .fetch_one(&mut *tx)
            .await?;
    let mut active_version = row_to_workflow_version(&cur_ver_row)?;

    if let Some(new_dag) = req.dag {
        let new_checksum = dag_checksum(&new_dag);
        let new_dag_str = serde_json::to_string(&new_dag)?;
        if new_checksum != active_version.checksum {
            let next_version = wf.active_version + 1;
            let ver_id = Uuid::now_v7();
            let updated_by = req
                .updated_by
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("system");

            sqlx::query(
                r#"
                INSERT INTO workflow_versions (id, workflow_id, version, dag_json, checksum, created_by, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(ver_id.to_string())
            .bind(workflow_id.to_string())
            .bind(next_version)
            .bind(&new_dag_str)
            .bind(&new_checksum)
            .bind(updated_by)
            .bind(now_ms)
            .execute(&mut *tx)
            .await?;
            wf.active_version = next_version;
            let ver_row = sqlx::query("SELECT * FROM workflow_versions WHERE id = ?")
                .bind(ver_id.to_string())
                .fetch_one(&mut *tx)
                .await?;
            active_version = row_to_workflow_version(&ver_row)?;
        } else {
            // UI-only layout change: update `dag_json` in place without bumping version.
            sqlx::query("UPDATE workflow_versions SET dag_json = ? WHERE id = ?")
                .bind(&new_dag_str)
                .bind(active_version.id.to_string())
                .execute(&mut *tx)
                .await?;
            active_version.dag_json = serde_json::to_value(&new_dag)?;
        }
    }

    sqlx::query(
        r#"
        UPDATE workflows
        SET description = ?, enabled = ?, active_version = ?,
            schedule_kind = ?, cron_expr = ?, timezone = ?, run_at = ?, next_fire_at = ?,
            misfire_policy = ?, misfire_grace_ms = ?, max_misfire_catchup = ?, concurrency_policy = ?,
            updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(&wf.description)
    .bind(if wf.enabled { 1_i64 } else { 0_i64 })
    .bind(wf.active_version)
    .bind(wf.schedule_kind.as_str())
    .bind(&wf.cron_expr)
    .bind(&wf.timezone)
    .bind(wf.run_at.map(|t| t.timestamp_millis()))
    .bind(wf.next_fire_at.map(|t| t.timestamp_millis()))
    .bind(wf.misfire_policy.as_str())
    .bind(wf.misfire_grace_ms)
    .bind(wf.max_misfire_catchup)
    .bind(wf.concurrency_policy.as_str())
    .bind(now_ms)
    .bind(workflow_id.to_string())
    .execute(&mut *tx)
    .await?;

    let updated_row = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;

    Ok(WorkflowDetail {
        workflow: row_to_workflow(&updated_row)?,
        active_version,
    })
}

pub(in crate::sqlite) async fn delete_workflow(
    store: &SqliteStore,
    workflow_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(in crate::sqlite) async fn set_workflow_enabled(
    store: &SqliteStore,
    workflow_id: Uuid,
    enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
) -> StorageResult<Workflow> {
    let now_ms = Utc::now().timestamp_millis();
    let res = sqlx::query(
        r#"
        UPDATE workflows
        SET enabled = ?, next_fire_at = ?, claim_owner = NULL, claim_until = NULL, updated_at = ?
        WHERE id = ?
        "#,
    )
    .bind(if enabled { 1_i64 } else { 0_i64 })
    .bind(next_fire_at.map(|t| t.timestamp_millis()))
    .bind(now_ms)
    .bind(workflow_id.to_string())
    .execute(store.write_pool())
    .await?;
    if res.rows_affected() == 0 {
        return Err(StorageError::NotFound {
            entity: "workflow",
            id: workflow_id.to_string(),
        });
    }
    let row = sqlx::query("SELECT * FROM workflows WHERE id = ?")
        .bind(workflow_id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_workflow(&row)
}
