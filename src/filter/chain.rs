use std::sync::Arc;
use async_trait::async_trait;
use crate::common::node::Node;
use crate::common::url::Url;
use crate::protocol::invoker::Invoker;
use crate::protocol::invocation::Invocation;
use crate::remoting::exchange::Response;
use super::Filter;

pub struct FilterInvoker {
    filter: Arc<dyn Filter>,
    next: Arc<dyn Invoker>,
}

impl FilterInvoker {
    pub fn new(filter: Arc<dyn Filter>, next: Arc<dyn Invoker>) -> Self {
        Self { filter, next }
    }
}

impl Node for FilterInvoker {
    fn get_url(&self) -> &Url {
        self.next.get_url()
    }

    fn is_available(&self) -> bool {
        self.next.is_available()
    }

    fn destroy(&self) {
        self.next.destroy()
    }
}

#[async_trait]
impl Invoker for FilterInvoker {
    async fn invoke(&self, invocation: &dyn Invocation) -> crate::Result<Response> {
        self.filter.invoke(self.next.as_ref(), invocation).await
    }
}

pub fn build_invoker_chain(
    invoker: Arc<dyn Invoker>,
    filters: Vec<Arc<dyn Filter>>,
) -> Arc<dyn Invoker> {
    let mut current = invoker;
    for filter in filters.into_iter().rev() {
        current = Arc::new(FilterInvoker::new(filter, current));
    }
    current
}
