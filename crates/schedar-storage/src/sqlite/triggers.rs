//! SQLite inbound webhook triggers and cross-workflow terminal event triggers.

use chrono::Utc;
use schedar_core::{
    ExecutionStatus, TargetKind, TaskInstanceStatus, TriggerKind, WebhookTrigger, WorkflowTrigger,
    WorkflowTriggerStatus,
};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, Transaction};
use uuid::Uuid;

use super::rows::row_to_workflow;
use super::workflows::{insert_workflow_execution_and_tasks, load_active_dag_tx};
use super::{map_sqlite_conflict, SqliteStore};
use crate::common::{ms_to_dt, parse_enum, parse_uuid};
use crate::error::{StorageError, StorageResult};
use crate::traits::{CreateWebhookTrigger, CreateWorkflowTrigger, WebhookTriggerRecord};

fn row_to_webhook_trigger(row: &SqliteRow) -> StorageResult<WebhookTriggerRecord> {
    let target_kind: String = row.try_get("target_kind")?;
    let signing_secret: Option<String> = row.try_get("signing_secret")?;
    let has_signing_secret = signing_secret
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());

    let trigger = WebhookTrigger {
        id: parse_uuid("webhook_triggers.id", row.try_get("id")?)?,
        namespace_id: parse_uuid(
            "webhook_triggers.namespace_id",
            row.try_get("namespace_id")?,
        )?,
        name: row.try_get("name")?,
        target_kind: parse_enum("webhook_triggers.target_kind", &target_kind)?,
        target_id: parse_uuid("webhook_triggers.target_id", row.try_get("target_id")?)?,
        token_prefix: row.try_get("token_prefix")?,
        has_signing_secret,
        enabled: row.try_get::<i64, _>("enabled")? != 0,
        created_at: ms_to_dt("webhook_triggers.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("webhook_triggers.updated_at", row.try_get("updated_at")?)?,
    };
    Ok(WebhookTriggerRecord {
        trigger,
        signing_secret,
    })
}

fn row_to_workflow_trigger(row: &SqliteRow) -> StorageResult<WorkflowTrigger> {
    let source_kind: String = row.try_get("source_kind")?;
    let on_status: String = row.try_get("on_status")?;
    Ok(WorkflowTrigger {
        id: parse_uuid("workflow_triggers.id", row.try_get("id")?)?,
        namespace_id: parse_uuid(
            "workflow_triggers.namespace_id",
            row.try_get("namespace_id")?,
        )?,
        name: row.try_get("name")?,
        source_kind: parse_enum("workflow_triggers.source_kind", &source_kind)?,
        source_id: parse_uuid("workflow_triggers.source_id", row.try_get("source_id")?)?,
        on_status: parse_enum("workflow_triggers.on_status", &on_status)?,
        target_workflow_id: parse_uuid(
            "workflow_triggers.target_workflow_id",
            row.try_get("target_workflow_id")?,
        )?,
        enabled: row.try_get::<i64, _>("enabled")? != 0,
        created_at: ms_to_dt("workflow_triggers.created_at", row.try_get("created_at")?)?,
        updated_at: ms_to_dt("workflow_triggers.updated_at", row.try_get("updated_at")?)?,
    })
}

pub(super) async fn create_webhook_trigger(
    store: &SqliteStore,
    req: CreateWebhookTrigger,
) -> StorageResult<WebhookTrigger> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "webhook trigger name cannot be empty".into(),
        ));
    }
    let id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();
    let secret = req.signing_secret.filter(|s| !s.trim().is_empty());

    sqlx::query(
        r#"
        INSERT INTO webhook_triggers (
            id, namespace_id, name, target_kind, target_id, token_prefix, token_hash,
            signing_secret, enabled, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(id.to_string())
    .bind(req.namespace_id.to_string())
    .bind(req.name.trim())
    .bind(req.target_kind.as_str())
    .bind(req.target_id.to_string())
    .bind(&req.token_prefix)
    .bind(&req.token_hash)
    .bind(&secret)
    .bind(if req.enabled { 1_i64 } else { 0_i64 })
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await
    .map_err(|e| map_sqlite_conflict(e, "webhook trigger already exists"))?;

    let row = sqlx::query("SELECT * FROM webhook_triggers WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    Ok(row_to_webhook_trigger(&row)?.trigger)
}

pub(super) async fn list_webhook_triggers(
    store: &SqliteStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<WebhookTrigger>> {
    let ns = namespace_id.map(|id| id.to_string());
    let rows = sqlx::query(
        "SELECT * FROM webhook_triggers WHERE (? IS NULL OR namespace_id = ?) ORDER BY created_at DESC",
    )
    .bind(&ns)
    .bind(&ns)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter()
        .map(|r| Ok(row_to_webhook_trigger(r)?.trigger))
        .collect()
}

pub(super) async fn delete_webhook_trigger(
    store: &SqliteStore,
    trigger_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM webhook_triggers WHERE id = ?")
        .bind(trigger_id.to_string())
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn lookup_webhook_trigger_by_hash(
    store: &SqliteStore,
    token_hash: &str,
) -> StorageResult<Option<WebhookTriggerRecord>> {
    let row = sqlx::query("SELECT * FROM webhook_triggers WHERE token_hash = ? AND enabled = 1")
        .bind(token_hash)
        .fetch_optional(store.read_pool())
        .await?;
    row.as_ref().map(row_to_webhook_trigger).transpose()
}

pub(super) async fn create_workflow_trigger(
    store: &SqliteStore,
    req: CreateWorkflowTrigger,
) -> StorageResult<WorkflowTrigger> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "workflow trigger name cannot be empty".into(),
        ));
    }
    let id = Uuid::now_v7();
    let now_ms = Utc::now().timestamp_millis();

    sqlx::query(
        r#"
        INSERT INTO workflow_triggers (
            id, namespace_id, name, source_kind, source_id, on_status,
            target_workflow_id, enabled, created_at, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        "#,
    )
    .bind(id.to_string())
    .bind(req.namespace_id.to_string())
    .bind(req.name.trim())
    .bind(req.source_kind.as_str())
    .bind(req.source_id.to_string())
    .bind(req.on_status.as_str())
    .bind(req.target_workflow_id.to_string())
    .bind(if req.enabled { 1_i64 } else { 0_i64 })
    .bind(now_ms)
    .bind(now_ms)
    .execute(store.write_pool())
    .await
    .map_err(|e| map_sqlite_conflict(e, "workflow trigger already exists"))?;

    let row = sqlx::query("SELECT * FROM workflow_triggers WHERE id = ?")
        .bind(id.to_string())
        .fetch_one(store.write_pool())
        .await?;
    row_to_workflow_trigger(&row)
}

pub(super) async fn list_workflow_triggers(
    store: &SqliteStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<WorkflowTrigger>> {
    let ns = namespace_id.map(|id| id.to_string());
    let rows = sqlx::query(
        "SELECT * FROM workflow_triggers WHERE (? IS NULL OR namespace_id = ?) ORDER BY created_at DESC",
    )
    .bind(&ns)
    .bind(&ns)
    .fetch_all(store.read_pool())
    .await?;
    rows.iter().map(row_to_workflow_trigger).collect()
}

pub(super) async fn delete_workflow_trigger(
    store: &SqliteStore,
    trigger_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM workflow_triggers WHERE id = ?")
        .bind(trigger_id.to_string())
        .execute(store.write_pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

/// Fires any enabled cross-workflow triggers subscribed to `(source_kind, source_id)` when
/// an execution reaches a terminal state. Returns the number of newly activated `ready` tasks.
#[allow(clippy::too_many_arguments)]
pub(super) async fn fire_workflow_triggers_tx(
    tx: &mut Transaction<'_, Sqlite>,
    source_kind: TargetKind,
    source_id: Uuid,
    source_execution_id: Uuid,
    final_status: ExecutionStatus,
    source_context: &serde_json::Value,
    now_ms: i64,
) -> StorageResult<usize> {
    let rows = sqlx::query(
        r#"
        SELECT * FROM workflow_triggers
        WHERE source_kind = ? AND source_id = ? AND enabled = 1
        ORDER BY created_at ASC
        "#,
    )
    .bind(source_kind.as_str())
    .bind(source_id.to_string())
    .fetch_all(&mut **tx)
    .await?;

    if rows.is_empty() {
        return Ok(0);
    }

    let now = chrono::DateTime::from_timestamp_millis(now_ms).unwrap_or_else(Utc::now);
    let mut activated = 0usize;
    for row in rows {
        let trig = row_to_workflow_trigger(&row)?;
        let matches = match trig.on_status {
            WorkflowTriggerStatus::Succeeded => final_status == ExecutionStatus::Succeeded,
            WorkflowTriggerStatus::Failed => matches!(
                final_status,
                ExecutionStatus::Failed | ExecutionStatus::TimedOut
            ),
            WorkflowTriggerStatus::Any => final_status.is_terminal(),
        };
        if !matches {
            continue;
        }
        let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = ?")
            .bind(trig.target_workflow_id.to_string())
            .fetch_optional(&mut **tx)
            .await?
        else {
            continue;
        };
        let wf = row_to_workflow(&wf_row)?;
        let dag = load_active_dag_tx(tx, &wf).await?;
        let params = serde_json::json!({
            "source_kind": source_kind.as_str(),
            "source_id": source_id,
            "source_execution_id": source_execution_id,
            "source_status": final_status.as_str(),
            "source_context": source_context,
        });
        if let Some((_exec, tasks)) = insert_workflow_execution_and_tasks(
            tx,
            &wf,
            &dag,
            TriggerKind::Api,
            None,
            params,
            None,
            false,
            now,
            Some(source_execution_id),
            None,
        )
        .await?
        {
            activated += tasks
                .iter()
                .filter(|t| t.status == TaskInstanceStatus::Ready)
                .count();
        }
    }

    Ok(activated)
}
