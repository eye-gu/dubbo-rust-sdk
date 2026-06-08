pub mod exchange;
pub mod dubbo;

use async_trait::async_trait;
use crate::error::AppError;
use exchange::{Request, Response};

pub type Result<T> = std::result::Result<T, AppError>;

#[async_trait]
pub trait Client: Send + Sync {
    async fn send(&self, request: Request) -> Result<()>;
    fn close(&self);
    fn is_available(&self) -> bool;
}

#[async_trait]
pub trait Server: Send + Sync {
    async fn start(&self) -> Result<()>;
    fn stop(&self);
}

#[async_trait]
pub trait ChannelHandler: Send + Sync {
    async fn received(&self, request: Request) -> Option<Response>;
}
