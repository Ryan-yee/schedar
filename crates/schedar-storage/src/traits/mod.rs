//! Domain-segregated storage sub-traits, DTOs, and the composed `Storage` supertrait.

mod alert;
mod backfill;
mod execution;
mod job;
mod namespace;
mod secret;
mod worker;
mod workflow;

pub use crate::error::{StorageError, StorageResult};
pub use alert::{
    AlertDeliveryFilter, AlertStore, ClaimedAlertDelivery, CompleteAlertDeliveryRequest,
    CreateAlertChannel, UpdateAlertChannel,
};
pub use backfill::{BackfillFilter, BackfillStore, CreateBackfill};
pub use execution::{
    CancelAffectedTask, CompleteTaskRequest, CompleteTaskResult, DispatchedTaskRecord,
    ExecutionDetail, ExecutionFilter, ExecutionStore, GcPurgeStats, NewLogChunk, PromotedRetry,
    ReapExpiredResult, RerunExecutionRequest, SpawnSubtasksRequest, SpawnSubtasksResult,
    SubtaskSpecInput,
};
pub use job::{
    ClaimedJob, CreateJob, FireScheduleRequest, FireScheduleResult, JobFilter, JobStore, UpdateJob,
};
pub use namespace::{CreateNamespace, NamespaceStore};
pub use secret::{
    AuditLogFilter, CreateApiKey, NewAuditLog, RotateSecretCiphertext, SecretStore, UpsertSecret,
};
pub use worker::{
    CancelNotifyReason, RegisterWorkerRequest, RevokeAttempt, RevokeReason, StorageEvent,
    UpsertSchedulerNodeRequest, WorkerStore,
};
pub use workflow::{
    ClaimedWorkflow, CreateWebhookTrigger, CreateWorkflow, CreateWorkflowTrigger,
    FireWorkflowScheduleRequest, TriggerWorkflowRequest, UpdateWebhookTrigger, UpdateWorkflow,
    UpdateWorkflowTrigger, WebhookTriggerRecord, WorkflowDetail, WorkflowFilter, WorkflowStore,
};

/// Composed storage supertrait implemented automatically for every type implementing
/// all 8 domain-focused sub-traits.
pub trait Storage:
    NamespaceStore
    + JobStore
    + WorkflowStore
    + ExecutionStore
    + WorkerStore
    + SecretStore
    + AlertStore
    + BackfillStore
    + Send
    + Sync
    + 'static
{
}

impl<T> Storage for T where
    T: NamespaceStore
        + JobStore
        + WorkflowStore
        + ExecutionStore
        + WorkerStore
        + SecretStore
        + AlertStore
        + BackfillStore
        + Send
        + Sync
        + 'static
{
}
