//! DAG workflow, webhook trigger, and cross-workflow trigger storage sub-trait.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use schedar_core::{
    ConcurrencyPolicy, DagDefinition, Execution, MisfirePolicy, ScheduleKind, TargetKind,
    TaskInstance, TriggerKind, WebhookTrigger, Workflow, WorkflowTrigger, WorkflowTriggerStatus,
    WorkflowVersion,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::job::FireScheduleResult;
use crate::error::{StorageError, StorageResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkflow {
    pub namespace_id: Uuid,
    pub name: String,
    pub description: String,
    pub enabled: bool,

    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub run_at: Option<DateTime<Utc>>,
    pub next_fire_at: Option<DateTime<Utc>>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,

    pub dag: DagDefinition,
    pub created_by: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateWorkflow {
    pub description: Option<String>,
    pub enabled: Option<bool>,

    pub schedule_kind: Option<ScheduleKind>,
    pub cron_expr: Option<Option<String>>,
    pub timezone: Option<String>,
    pub run_at: Option<Option<DateTime<Utc>>>,
    pub next_fire_at: Option<Option<DateTime<Utc>>>,
    pub misfire_policy: Option<MisfirePolicy>,
    pub misfire_grace_ms: Option<i32>,
    pub max_misfire_catchup: Option<i32>,
    pub concurrency_policy: Option<ConcurrencyPolicy>,

    pub dag: Option<DagDefinition>,
    pub updated_by: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkflowFilter {
    pub namespace_id: Option<Uuid>,
    pub enabled: Option<bool>,
    pub name_contains: Option<String>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowDetail {
    pub workflow: Workflow,
    pub active_version: WorkflowVersion,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClaimedWorkflow {
    pub id: Uuid,
    pub namespace_id: Uuid,
    pub schedule_kind: ScheduleKind,
    pub cron_expr: Option<String>,
    pub timezone: String,
    pub next_fire_at: DateTime<Utc>,
    pub misfire_policy: MisfirePolicy,
    pub misfire_grace_ms: i32,
    pub max_misfire_catchup: i32,
    pub concurrency_policy: ConcurrencyPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FireWorkflowScheduleRequest {
    pub workflow_id: Uuid,
    pub expected_next_fire_at: DateTime<Utc>,
    pub scheduled_times: Vec<DateTime<Utc>>,
    pub new_next_fire_at: Option<DateTime<Utc>>,
    pub disable_workflow: bool,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TriggerWorkflowRequest {
    pub workflow_id: Uuid,
    pub params_json: serde_json::Value,
    pub traceparent: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWebhookTrigger {
    pub namespace_id: Uuid,
    pub name: String,
    pub target_kind: TargetKind,
    pub target_id: Uuid,
    pub token_prefix: String,
    pub token_hash: String,
    pub signing_secret: Option<String>,
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateWebhookTrigger {
    pub name: Option<String>,
    pub target_kind: Option<TargetKind>,
    pub target_id: Option<Uuid>,
    /// `None` preserves existing secret; `Some(None)` clears it; `Some(Some(s))` updates it.
    pub signing_secret: Option<Option<String>>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct WebhookTriggerRecord {
    pub trigger: WebhookTrigger,
    pub signing_secret: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateWorkflowTrigger {
    pub namespace_id: Uuid,
    pub name: String,
    pub source_kind: TargetKind,
    pub source_id: Uuid,
    pub on_status: WorkflowTriggerStatus,
    pub target_workflow_id: Uuid,
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateWorkflowTrigger {
    pub name: Option<String>,
    pub source_kind: Option<TargetKind>,
    pub source_id: Option<Uuid>,
    pub on_status: Option<WorkflowTriggerStatus>,
    pub target_workflow_id: Option<Uuid>,
    pub enabled: Option<bool>,
}

#[async_trait]
pub trait WorkflowStore: Send + Sync + 'static {
    async fn create_workflow(&self, _req: CreateWorkflow) -> StorageResult<WorkflowDetail> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn get_workflow(&self, _workflow_id: Uuid) -> StorageResult<Option<WorkflowDetail>> {
        Ok(None)
    }

    async fn list_workflows(&self, _filter: WorkflowFilter) -> StorageResult<Vec<Workflow>> {
        Ok(Vec::new())
    }

    async fn list_workflow_versions(
        &self,
        _workflow_id: Uuid,
    ) -> StorageResult<Vec<WorkflowVersion>> {
        Ok(Vec::new())
    }

    async fn update_workflow(
        &self,
        _workflow_id: Uuid,
        _req: UpdateWorkflow,
    ) -> StorageResult<WorkflowDetail> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn delete_workflow(&self, _workflow_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn set_workflow_enabled(
        &self,
        _workflow_id: Uuid,
        _enabled: bool,
        _next_fire_at: Option<DateTime<Utc>>,
    ) -> StorageResult<Workflow> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn claim_due_workflows(
        &self,
        _scheduler_id: &str,
        _prefetch_window_secs: i64,
        _claim_ttl_secs: i64,
        _limit: i64,
    ) -> StorageResult<Vec<ClaimedWorkflow>> {
        Ok(Vec::new())
    }

    async fn fire_workflow_schedule(
        &self,
        _req: FireWorkflowScheduleRequest,
    ) -> StorageResult<FireScheduleResult> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn trigger_workflow_manual(
        &self,
        _req: TriggerWorkflowRequest,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        Err(StorageError::Internal(
            "workflows are not supported by this storage implementation".into(),
        ))
    }

    async fn trigger_workflow_with_kind(
        &self,
        workflow_id: Uuid,
        _trigger_kind: TriggerKind,
        params_json: serde_json::Value,
        traceparent: Option<String>,
    ) -> StorageResult<(Execution, Vec<TaskInstance>)> {
        self.trigger_workflow_manual(TriggerWorkflowRequest {
            workflow_id,
            params_json,
            traceparent,
        })
        .await
    }

    async fn create_webhook_trigger(
        &self,
        _req: CreateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        Err(StorageError::Internal(
            "webhook triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn get_webhook_trigger(
        &self,
        _trigger_id: Uuid,
    ) -> StorageResult<Option<WebhookTrigger>> {
        Ok(None)
    }

    async fn update_webhook_trigger(
        &self,
        _trigger_id: Uuid,
        _req: UpdateWebhookTrigger,
    ) -> StorageResult<WebhookTrigger> {
        Err(StorageError::Internal(
            "webhook triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn list_webhook_triggers(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WebhookTrigger>> {
        Ok(Vec::new())
    }

    async fn delete_webhook_trigger(&self, _trigger_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }

    async fn lookup_webhook_trigger_by_hash(
        &self,
        _token_hash: &str,
    ) -> StorageResult<Option<WebhookTriggerRecord>> {
        Ok(None)
    }

    async fn create_workflow_trigger(
        &self,
        _req: CreateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        Err(StorageError::Internal(
            "workflow triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn get_workflow_trigger(
        &self,
        _trigger_id: Uuid,
    ) -> StorageResult<Option<WorkflowTrigger>> {
        Ok(None)
    }

    async fn update_workflow_trigger(
        &self,
        _trigger_id: Uuid,
        _req: UpdateWorkflowTrigger,
    ) -> StorageResult<WorkflowTrigger> {
        Err(StorageError::Internal(
            "workflow triggers are not supported by this storage implementation".into(),
        ))
    }

    async fn list_workflow_triggers(
        &self,
        _namespace_id: Option<Uuid>,
    ) -> StorageResult<Vec<WorkflowTrigger>> {
        Ok(Vec::new())
    }

    async fn delete_workflow_trigger(&self, _trigger_id: Uuid) -> StorageResult<bool> {
        Ok(false)
    }
}
