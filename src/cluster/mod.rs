pub mod directory;
pub mod failover;
pub mod random;

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;

use crate::common::extension::ExtensionRegistry;
use crate::common::node::Node;
use crate::common::url::Url;
use crate::error::AppError;
use crate::protocol::invocation::Invocation;
use crate::protocol::invoker::Invoker;

pub type Result<T> = std::result::Result<T, AppError>;

// Global extension registries (matching dubbo-go's package-level var pattern)
static LOADBALANCE_REGISTRY: LazyLock<ExtensionRegistry<dyn LoadBalance>> =
    LazyLock::new(ExtensionRegistry::new);
static CLUSTER_REGISTRY: LazyLock<ExtensionRegistry<ClusterConstructor>> =
    LazyLock::new(ExtensionRegistry::new);

/// Cluster constructor: takes LoadBalance, returns a Cluster instance.
/// Factory pattern because each subscribe() needs a fresh Cluster with its own LoadBalance.
pub type ClusterConstructor = dyn Fn(Arc<dyn LoadBalance>) -> Arc<dyn Cluster> + Send + Sync;

/// Register a LoadBalance implementation with a name.
pub fn register_loadbalance(name: &str, lb: Arc<dyn LoadBalance>) {
    LOADBALANCE_REGISTRY.register(name, lb);
}

/// Get a LoadBalance by name, fallback to "random" if not found.
pub fn get_loadbalance(name: &str) -> Option<Arc<dyn LoadBalance>> {
    LOADBALANCE_REGISTRY.get_with_default(name, crate::common::constants::DEFAULT_LOADBALANCE)
}

/// Register a Cluster constructor with a name.
pub fn register_cluster(name: &str, constructor: Arc<ClusterConstructor>) {
    CLUSTER_REGISTRY.register(name, constructor);
}

/// Get a Cluster constructor by name, fallback to "failover" if not found.
pub fn get_cluster(name: &str) -> Option<Arc<ClusterConstructor>> {
    CLUSTER_REGISTRY.get_with_default(name, crate::common::constants::DEFAULT_CLUSTER)
}

#[async_trait]
pub trait Cluster: Send + Sync {
    async fn join(&self, directory: Arc<dyn Directory>) -> Arc<dyn Invoker>;
}

pub trait LoadBalance: Send + Sync {
    fn select(&self, invokers: &[Arc<dyn Invoker>], invocation: &dyn Invocation) -> Arc<dyn Invoker>;
}

pub trait Directory: Node {
    fn list(&self, invocation: &dyn Invocation) -> Vec<Arc<dyn Invoker>>;
}

pub trait Router: Send + Sync {
    fn route(&self, invokers: Vec<Arc<dyn Invoker>>, url: &Url, invocation: &dyn Invocation) -> Vec<Arc<dyn Invoker>>;
    fn priority(&self) -> i64;
}
