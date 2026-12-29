//! PostgreSQL workflow CRUD, versioning, scheduling, and DAG fan-in / `dynamic_map` execution engine.

mod crud;
mod evaluator;
mod rerun;
mod schedule;

use schedar_core::{DagDefinition, Workflow};
use sqlx::{Postgres, Transaction};

use crate::error::{StorageError, StorageResult};

pub(super) use crud::{
    create_workflow, delete_workflow, get_workflow, list_workflow_versions, list_workflows,
    set_workflow_enabled, update_workflow,
};
pub(super) use evaluator::evaluate_workflow_dag_tx;
pub(super) use rerun::rerun_execution;
pub(super) use schedule::{
    claim_due_workflows, fire_workflow_schedule, insert_workflow_execution_and_tasks,
    promote_next_queued_workflow_execution_tx, trigger_workflow_manual, trigger_workflow_with_kind,
};

pub(super) async fn load_active_dag_tx(
    tx: &mut Transaction<'_, Postgres>,
    workflow: &Workflow,
) -> StorageResult<DagDefinition> {
    let val: serde_json::Value = sqlx::query_scalar(
        "SELECT dag_json FROM workflow_versions WHERE workflow_id = $1 AND version = $2",
    )
    .bind(workflow.id)
    .bind(workflow.active_version)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| StorageError::NotFound {
        entity: "workflow_version",
        id: format!("{}:v{}", workflow.id, workflow.active_version),
    })?;
    serde_json::from_value(val).map_err(|e| {
        StorageError::Internal(format!("invalid DAG JSON in workflow_versions: {e}"))
    })
}
