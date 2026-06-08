use std::sync::Arc;
use super::invoker::Invoker;

pub trait Exporter: Send + Sync {
    fn get_invoker(&self) -> Arc<dyn Invoker>;
    fn unexport(&self);
}
