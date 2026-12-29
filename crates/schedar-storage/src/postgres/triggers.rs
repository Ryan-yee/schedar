//! PostgreSQL inbound webhook triggers and cross-workflow terminal event triggers.

use schedar_core::{
    ExecutionStatus, TargetKind, TaskInstanceStatus, TriggerKind, WebhookTrigger, WorkflowTrigger,
    WorkflowTriggerStatus,
};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::rows::row_to_workflow;
use super::workflows::{insert_workflow_execution_and_tasks, load_active_dag_tx};
use super::{map_pg_conflict, PostgresStore};
use crate::common::parse_enum;
use crate::error::{StorageError, StorageResult};
use crate::traits::{
    CreateWebhookTrigger, CreateWorkflowTrigger, UpdateWebhookTrigger, UpdateWorkflowTrigger,
    WebhookTriggerRecord,
};

fn row_to_webhook_trigger(row: &PgRow) -> StorageResult<WebhookTriggerRecord> {
    let target_kind: String = row.try_get("target_kind")?;
    let signing_secret: Option<String> = row.try_get("signing_secret")?;
    let has_signing_secret = signing_secret
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty());

    let trigger = WebhookTrigger {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        name: row.try_get("name")?,
        target_kind: parse_enum("webhook_triggers.target_kind", &target_kind)?,
        target_id: row.try_get("target_id")?,
        token_prefix: row.try_get("token_prefix")?,
        has_signing_secret,
        enabled: row.try_get("enabled")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    };
    Ok(WebhookTriggerRecord {
        trigger,
        signing_secret,
    })
}

fn row_to_workflow_trigger(row: &PgRow) -> StorageResult<WorkflowTrigger> {
    let source_kind: String = row.try_get("source_kind")?;
    let on_status: String = row.try_get("on_status")?;
    Ok(WorkflowTrigger {
        id: row.try_get("id")?,
        namespace_id: row.try_get("namespace_id")?,
        name: row.try_get("name")?,
        source_kind: parse_enum("workflow_triggers.source_kind", &source_kind)?,
        source_id: row.try_get("source_id")?,
        on_status: parse_enum("workflow_triggers.on_status", &on_status)?,
        target_workflow_id: row.try_get("target_workflow_id")?,
        enabled: row.try_get("enabled")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(super) async fn create_webhook_trigger(
    store: &PostgresStore,
    req: CreateWebhookTrigger,
) -> StorageResult<WebhookTrigger> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "webhook trigger name cannot be empty".into(),
        ));
    }
    let id = Uuid::now_v7();
    let secret = req.signing_secret.filter(|s| !s.trim().is_empty());

    let row = sqlx::query(
        r#"
        INSERT INTO webhook_triggers (
            id, namespace_id, name, target_kind, target_id, token_prefix, token_hash,
            signing_secret, enabled
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(req.name.trim())
    .bind(req.target_kind.as_str())
    .bind(req.target_id)
    .bind(&req.token_prefix)
    .bind(&req.token_hash)
    .bind(&secret)
    .bind(req.enabled)
    .fetch_one(store.pool())
    .await
    .map_err(|e| map_pg_conflict(e, "webhook trigger already exists"))?;

    Ok(row_to_webhook_trigger(&row)?.trigger)
}

pub(super) async fn get_webhook_trigger(
    store: &PostgresStore,
    trigger_id: Uuid,
) -> StorageResult<Option<WebhookTrigger>> {
    let row = sqlx::query("SELECT * FROM webhook_triggers WHERE id = $1")
        .bind(trigger_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref()
        .map(|r| Ok(row_to_webhook_trigger(r)?.trigger))
        .transpose()
}

pub(super) async fn update_webhook_trigger(
    store: &PostgresStore,
    trigger_id: Uuid,
    req: UpdateWebhookTrigger,
) -> StorageResult<WebhookTrigger> {
    let mut tx = store.pool().begin().await?;
    let row = sqlx::query("SELECT * FROM webhook_triggers WHERE id = $1 FOR UPDATE")
        .bind(trigger_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "webhook_trigger",
            id: trigger_id.to_string(),
        })?;
    let mut existing = row_to_webhook_trigger(&row)?;

    if let Some(name) = req.name {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(StorageError::InvalidArgument(
                "webhook trigger name cannot be empty".into(),
            ));
        }
        existing.trigger.name = trimmed.to_string();
    }
    if let Some(target_kind) = req.target_kind {
        existing.trigger.target_kind = target_kind;
    }
    if let Some(target_id) = req.target_id {
        existing.trigger.target_id = target_id;
    }
    if let Some(secret_opt) = req.signing_secret {
        existing.signing_secret = secret_opt.and_then(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(s)
            }
        });
    }
    if let Some(enabled) = req.enabled {
        existing.trigger.enabled = enabled;
    }

    // Never touch token_prefix or token_hash so existing webhook invoke URLs stay valid.
    let updated_row = sqlx::query(
        r#"
        UPDATE webhook_triggers
        SET name = $1, target_kind = $2, target_id = $3, signing_secret = $4, enabled = $5, updated_at = NOW()
        WHERE id = $6
        RETURNING *
        "#,
    )
    .bind(&existing.trigger.name)
    .bind(existing.trigger.target_kind.as_str())
    .bind(existing.trigger.target_id)
    .bind(&existing.signing_secret)
    .bind(existing.trigger.enabled)
    .bind(trigger_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| map_pg_conflict(e, "webhook trigger name conflict"))?;

    tx.commit().await?;
    Ok(row_to_webhook_trigger(&updated_row)?.trigger)
}

pub(super) async fn list_webhook_triggers(
    store: &PostgresStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<WebhookTrigger>> {
    let rows = sqlx::query(
        "SELECT * FROM webhook_triggers WHERE ($1::uuid IS NULL OR namespace_id = $1) ORDER BY created_at DESC",
    )
    .bind(namespace_id)
    .fetch_all(store.pool())
    .await?;
    rows.iter()
        .map(|r| Ok(row_to_webhook_trigger(r)?.trigger))
        .collect()
}

pub(super) async fn delete_webhook_trigger(
    store: &PostgresStore,
    trigger_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM webhook_triggers WHERE id = $1")
        .bind(trigger_id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

pub(super) async fn lookup_webhook_trigger_by_hash(
    store: &PostgresStore,
    token_hash: &str,
) -> StorageResult<Option<WebhookTriggerRecord>> {
    let row =
        sqlx::query("SELECT * FROM webhook_triggers WHERE token_hash = $1 AND enabled = TRUE")
            .bind(token_hash)
            .fetch_optional(store.pool())
            .await?;
    row.as_ref().map(row_to_webhook_trigger).transpose()
}

pub(super) async fn create_workflow_trigger(
    store: &PostgresStore,
    req: CreateWorkflowTrigger,
) -> StorageResult<WorkflowTrigger> {
    if req.name.trim().is_empty() {
        return Err(StorageError::InvalidArgument(
            "workflow trigger name cannot be empty".into(),
        ));
    }
    let id = Uuid::now_v7();

    let row = sqlx::query(
        r#"
        INSERT INTO workflow_triggers (
            id, namespace_id, name, source_kind, source_id, on_status,
            target_workflow_id, enabled
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(req.namespace_id)
    .bind(req.name.trim())
    .bind(req.source_kind.as_str())
    .bind(req.source_id)
    .bind(req.on_status.as_str())
    .bind(req.target_workflow_id)
    .bind(req.enabled)
    .fetch_one(store.pool())
    .await
    .map_err(|e| map_pg_conflict(e, "workflow trigger already exists"))?;

    row_to_workflow_trigger(&row)
}

pub(super) async fn get_workflow_trigger(
    store: &PostgresStore,
    trigger_id: Uuid,
) -> StorageResult<Option<WorkflowTrigger>> {
    let row = sqlx::query("SELECT * FROM workflow_triggers WHERE id = $1")
        .bind(trigger_id)
        .fetch_optional(store.pool())
        .await?;
    row.as_ref().map(row_to_workflow_trigger).transpose()
}

pub(super) async fn update_workflow_trigger(
    store: &PostgresStore,
    trigger_id: Uuid,
    req: UpdateWorkflowTrigger,
) -> StorageResult<WorkflowTrigger> {
    let mut tx = store.pool().begin().await?;
    let row = sqlx::query("SELECT * FROM workflow_triggers WHERE id = $1 FOR UPDATE")
        .bind(trigger_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            entity: "workflow_trigger",
            id: trigger_id.to_string(),
        })?;
    let mut existing = row_to_workflow_trigger(&row)?;

    if let Some(name) = req.name {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(StorageError::InvalidArgument(
                "workflow trigger name cannot be empty".into(),
            ));
        }
        existing.name = trimmed.to_string();
    }
    if let Some(source_kind) = req.source_kind {
        existing.source_kind = source_kind;
    }
    if let Some(source_id) = req.source_id {
        existing.source_id = source_id;
    }
    if let Some(on_status) = req.on_status {
        existing.on_status = on_status;
    }
    if let Some(target_workflow_id) = req.target_workflow_id {
        existing.target_workflow_id = target_workflow_id;
    }
    if let Some(enabled) = req.enabled {
        existing.enabled = enabled;
    }

    let updated_row = sqlx::query(
        r#"
        UPDATE workflow_triggers
        SET name = $1, source_kind = $2, source_id = $3, on_status = $4, target_workflow_id = $5, enabled = $6, updated_at = NOW()
        WHERE id = $7
        RETURNING *
        "#,
    )
    .bind(&existing.name)
    .bind(existing.source_kind.as_str())
    .bind(existing.source_id)
    .bind(existing.on_status.as_str())
    .bind(existing.target_workflow_id)
    .bind(existing.enabled)
    .bind(trigger_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| map_pg_conflict(e, "workflow trigger name conflict"))?;

    tx.commit().await?;
    row_to_workflow_trigger(&updated_row)
}

pub(super) async fn list_workflow_triggers(
    store: &PostgresStore,
    namespace_id: Option<Uuid>,
) -> StorageResult<Vec<WorkflowTrigger>> {
    let rows = sqlx::query(
        "SELECT * FROM workflow_triggers WHERE ($1::uuid IS NULL OR namespace_id = $1) ORDER BY created_at DESC",
    )
    .bind(namespace_id)
    .fetch_all(store.pool())
    .await?;
    rows.iter().map(row_to_workflow_trigger).collect()
}

pub(super) async fn delete_workflow_trigger(
    store: &PostgresStore,
    trigger_id: Uuid,
) -> StorageResult<bool> {
    let res = sqlx::query("DELETE FROM workflow_triggers WHERE id = $1")
        .bind(trigger_id)
        .execute(store.pool())
        .await?;
    Ok(res.rows_affected() > 0)
}

/// Fires any enabled cross-workflow triggers subscribed to `(source_kind, source_id)` when
/// an execution reaches a terminal state. Returns the number of newly activated `ready` tasks.
pub(super) async fn fire_workflow_triggers_tx(
    tx: &mut Transaction<'_, Postgres>,
    source_kind: TargetKind,
    source_id: Uuid,
    source_execution_id: Uuid,
    final_status: ExecutionStatus,
    source_context: &serde_json::Value,
) -> StorageResult<usize> {
    let rows = sqlx::query(
        r#"
        SELECT * FROM workflow_triggers
        WHERE source_kind = $1 AND source_id = $2 AND enabled = TRUE
        ORDER BY created_at ASC
        "#,
    )
    .bind(source_kind.as_str())
    .bind(source_id)
    .fetch_all(&mut **tx)
    .await?;

    if rows.is_empty() {
        return Ok(0);
    }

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
        let Some(wf_row) = sqlx::query("SELECT * FROM workflows WHERE id = $1")
            .bind(trig.target_workflow_id)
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
