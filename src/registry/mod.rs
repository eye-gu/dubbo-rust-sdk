pub mod nacos;

use std::sync::Arc;
use async_trait::async_trait;
use crate::common::url::Url;
use crate::common::node::Node;
use crate::error::AppError;

pub type Result<T> = std::result::Result<T, AppError>;

#[async_trait]
pub trait Registry: Node {
    async fn register(&self, url: &Url) -> Result<()>;
    async fn unregister(&self, url: &Url) -> Result<()>;
    async fn subscribe(&self, url: &Url, listener: Arc<dyn NotifyListener>) -> Result<()>;
    async fn unsubscribe(&self, url: &Url, listener: Arc<dyn NotifyListener>) -> Result<()>;
}

#[async_trait]
pub trait NotifyListener: Send + Sync {
    async fn notify(&self, event: ServiceEvent);
}

pub struct ServiceEvent {
    pub service_name: String,
    pub action: ServiceEventAction,
    pub urls: Vec<Url>,
}

pub enum ServiceEventAction {
    Added,
    Modified,
    Deleted,
}
