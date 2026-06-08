pub mod invoker;
pub mod exporter;
pub mod invocation;
pub mod result;
pub mod dubbo;

use async_trait::async_trait;
use std::sync::Arc;
use crate::common::url::Url;
use crate::error::AppError;
use invoker::Invoker;
use exporter::Exporter;

pub type Result<T> = std::result::Result<T, AppError>;

#[async_trait]
pub trait Protocol: Send + Sync {
    async fn export(&self, invoker: Arc<dyn Invoker>) -> Result<Arc<dyn Exporter>>;
    async fn refer(&self, url: Url) -> Result<Arc<dyn Invoker>>;
    fn destroy(&self);
}
