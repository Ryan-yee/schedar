//! Namespace and cluster metadata storage sub-trait.

use async_trait::async_trait;
use schedar_core::{ClusterStats, Namespace};
use serde::{Deserialize, Serialize};

use crate::error::StorageResult;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateNamespace {
    pub name: String,
    pub description: String,
}

#[async_trait]
pub trait NamespaceStore: Send + Sync + 'static {
    async fn migrate(&self) -> StorageResult<()>;

    async fn ensure_default_namespace(&self) -> StorageResult<Namespace>;

    async fn list_namespaces(&self) -> StorageResult<Vec<Namespace>>;

    async fn create_namespace(&self, req: CreateNamespace) -> StorageResult<Namespace>;

    async fn get_namespace_by_name(&self, name: &str) -> StorageResult<Option<Namespace>>;

    async fn get_cluster_stats(&self) -> StorageResult<ClusterStats>;
}
