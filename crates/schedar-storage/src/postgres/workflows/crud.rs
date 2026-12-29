//! PostgreSQL workflow CRUD and immutable version snapshot management.

use chrono::{DateTime, Utc};
use schedar_core::{dag_checksum, Workflow, WorkflowVersion};
use uuid::Uuid;

use crate::common::{apply_update_workflow, validate_create_workflow};
use crate::error::{StorageError, StorageResult};
use crate::postgres::rows::{row_to_workflow, row_to_workflow_version};
use crate::postgres::{map_pg_conflict, PostgresStore};
use crate::traits::{CreateWorkflow, UpdateWorkflow, WorkflowDetail, WorkflowFilter};

pub(in crate::postgres) async fn create_workflow(
    store: &PostgresStore,
    req: CreateWorkflow,
) -> StorageResult<WorkflowDetail> {
    validate_create_workflow(&req)?;
    let wf_id = Uuid::now_v7();
    let ver_id = Uuid::now_v7();
    let checksum = dag_checksum(&req.dag);
    let dag_val = serde_json::to_value(&req.dag)?;
    let created_by = if req.created_by.trim().is_empty() {
        "system"
    } else {
        req.created_by.trim()
    };

    let mut tx = store.pool().begin().await?;
    let wf_row = sqlx::query(
        r#"
        INSERT INTO workflows (
            id, namespace_id, name, description, enabled, active_version,
            schedule_kind, cron_expr, timezone, run_at, next_fire_at,
            misfire_policy, misfire_grace_ms, max_misfire_catchup, concurrency_policy
        )
        VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $8, $9, $10, $11, $12, $13, $14)
        RETURNING *
        "#,
    )
    .bind(wf_id)
    .bind(req.namespace_id)
    .bind(req.name.trim())
    .bind(&req.description)
    .bind(req.enabled)
    .bind(req.schedule_kind.as_str())
    .bind(&req.cron_expr)
    .bind(&req.timezone)
    .bind(req.run_at)
    .bind(req.next_fire_at)
    .bind(req.misfire_policy.as_str())
    .bind(req.misfire_grace_ms)
    .bind(req.max_misfire_catchup)
    .bind(req.concurrency_policy.as_str())
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| map_pg_conflict(e, "workflow already exists"))?;

    let ver_row = sqlx::query(
        r#"
        INSERT INTO workflow_versions (id, workflow_id, version, dag_json, checksum, created_by)
        VALUES ($1, $2, 1, $3, $4, $5)
        RETURNING *
        "#,
    )
    .bind(ver_id)
    .bind(wf_id)
    .bind(&dag_val)
    .bind(&checksum)
    .bind(created_by)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(WorkflowDetail {
        workflow: row_to_workflow(&wf_row)?,
        active_version: row_to_workflow_version(&ver_row)?,
    })
}

pub(in crate::postgres) async fn get_workflow(
    store: &PostgresStore,
    workflow_id: Uuid,
) -> StorageResult<Option<WorkflowDetail>> {
    let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = $1")
        .bind(workflow_id)
        .fetch_optional(store.pool())
        .await?
    else {
        return Ok(None);
    };
    let workflow = row_to_workflow(&wf_row)?;
    let ver_row =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = $1 AND version = $2")
            .bind(workflow_id)
            .bind(workflow.active_version)
            .fetch_one(store.pool())
            .await?;
    Ok(Some(WorkflowDetail {
        workflow,
        active_version: row_to_workflow_version(&ver_row)?,
    }))
}

pub(in crate::postgres) async fn list_workflows(
    store: &PostgresStore,
    filter: WorkflowFilter,
) -> StorageResult<Vec<Workflow>> {
    let limit = filter.limit.unwrap_or(50).clamp(0, 500);
    let offset = filter.offset.unwrap_or(0).max(0);
    let name_like = filter.name_contains.map(|s| format!("%{s}%"));

    let rows = sqlx::query(
        r#"
        SELECT * FROM workflows
        WHERE ($1::uuid IS NULL OR namespace_id = $1)
          AND ($2::boolean IS NULL OR enabled = $2)
          AND ($3::text IS NULL OR name ILIKE $3)
        ORDER BY created_at DESC
        LIMIT $4 OFFSET $5
        "#,
    )
    .bind(filter.namespace_id)
    .bind(filter.enabled)
    .bind(&name_like)
    .bind(limit)
    .bind(offset)
    .fetch_all(store.pool())
    .await?;

    rows.iter().map(row_to_workflow).collect()
}

pub(in crate::postgres) async fn list_workflow_versions(
    store: &PostgresStore,
    workflow_id: Uuid,
) -> StorageResult<Vec<WorkflowVersion>> {
    let rows =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = $1 ORDER BY version DESC")
            .bind(workflow_id)
            .fetch_all(store.pool())
            .await?;
    rows.iter().map(row_to_workflow_version).collect()
}

pub(in crate::postgres) async fn update_workflow(
    store: &PostgresStore,
    workflow_id: Uuid,
    req: UpdateWorkflow,
) -> StorageResult<WorkflowDetail> {
    let mut tx = store.pool().begin().await?;
    let wf_row = sqlx::query("SELECT * FROM workflows WHERE id = $1 FOR UPDATE")
        .bind(workflow_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow",
            id: workflow_id.to_string(),
        })?;
    let mut wf = row_to_workflow(&wf_row)?;
    apply_update_workflow(&mut wf, &req)?;

    let cur_ver_row =
        sqlx::query("SELECT * FROM workflow_versions WHERE workflow_id = $1 AND version = $2")
            .bind(workflow_id)
            .bind(wf.active_version)
            .fetch_one(&mut *tx)
            .await?;
    let mut active_version = row_to_workflow_version(&cur_ver_row)?;

    if let Some(new_dag) = req.dag {
        let new_checksum = dag_checksum(&new_dag);
        let new_dag_val = serde_json::to_value(&new_dag)?;
        if new_checksum != active_version.checksum {
            let next_version = wf.active_version + 1;
            let ver_id = Uuid::now_v7();
            let updated_by = req
                .updated_by
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("system");

            let ver_row = sqlx::query(
                r#"
                INSERT INTO workflow_versions (id, workflow_id, version, dag_json, checksum, created_by)
                VALUES ($1, $2, $3, $4, $5, $6)
                RETURNING *
                "#,
            )
            .bind(ver_id)
            .bind(workflow_id)
            .bind(next_version)
            .bind(&new_dag_val)
            .bind(&new_checksum)
            .bind(updated_by)
            .fetch_one(&mut *tx)
            .await?;
            wf.active_version = next_version;
            active_version = row_to_workflow_version(&ver_row)?;
        } else {
            sqlx::query("UPDATE workflow_versions SET dag_json = $1 WHERE id = $2")
                .bind(&new_dag_val)
                .bind(active_version.id)
                .execute(&mut *tx)
                .await?;
            active_version.dag_json = new_dag_val;
        }
    }

    let updated_row = sqlx::query(
        r#"
        UPDATE workflows
        SET description = $1, enabled = $2, active_version = $3,
            schedule_kind = $4, cron_expr = $5, timezone = $6, run_at = $7, next_fire_at = $8,
            misfire_policy = $9, misfire_grace_ms = $10, max_misfire_catchup = $11, concurrency_policy = $12,
            updated_at = NOW()
        WHERE id = $13
        RETURNING *
        "#,
    )
    .bind(&wf.description)
    .bind(wf.enabled)
    .bind(wf.active_version)
    .bind(wf.schedule_kind.as_str())
    .bind(&wf.cron_expr)
    .bind(&wf.timezone)
    .bind(wf.run_at)
    .bind(wf.next_fire_at)
    .bind(wf.misfire_policy.as_str())
    .bind(wf.misfire_grace_ms)
    .bind(wf.max_misfire_catchup)
    .bind(wf.concurrency_policy.as_str())
    .bind(workflow_id)
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(WorkflowDetail {
        workflow: row_to_workflow(&updated_row)?,
        active_version,
    })
}

pub(in crate::postgres) async fn delete_workflow(
    store: &PostgresStore,
    workflow_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM workflows WHERE id = $1")
        .bind(workflow_id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(in crate::postgres) async fn set_workflow_enabled(
    store: &PostgresStore,
    workflow_id: Uuid,
    enabled: bool,
    next_fire_at: Option<DateTime<Utc>>,
) -> StorageResult<Workflow> {
    let row = sqlx::query(
        r#"
        UPDATE workflows
        SET enabled = $1, next_fire_at = $2, claim_owner = NULL, claim_until = NULL, updated_at = NOW()
        WHERE id = $3
        RETURNING *
        "#,
    )
    .bind(enabled)
    .bind(next_fire_at)
    .bind(workflow_id)
    .fetch_optional(store.pool())
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow",
        id: workflow_id.to_string(),
    })?;
    row_to_workflow(&row)
}

