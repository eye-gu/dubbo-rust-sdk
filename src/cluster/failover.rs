use std::sync::Arc;
use async_trait::async_trait;
use crate::cluster::{Cluster, Directory, LoadBalance, register_cluster};
use crate::protocol::invoker::Invoker;
use crate::protocol::invocation::Invocation;
use crate::remoting::exchange::Response;
use crate::common::node::Node;
use crate::common::url::Url;
use crate::common::constants;
use crate::error::AppError;
use log::warn;

pub struct FailoverCluster {
    retries: usize,
    loadbalance: Arc<dyn LoadBalance>,
}

impl FailoverCluster {
    pub fn new(retries: usize, loadbalance: Arc<dyn LoadBalance>) -> Self {
        Self { retries, loadbalance }
    }
}

#[async_trait]
impl Cluster for FailoverCluster {
    async fn join(&self, directory: Arc<dyn Directory>) -> Arc<dyn Invoker> {
        Arc::new(FailoverClusterInvoker {
            directory,
            loadbalance: self.loadbalance.clone(),
            retries: self.retries,
        })
    }
}

/// Register FailoverCluster constructor into the global extension registry.
pub fn register() {
    register_cluster(constants::DEFAULT_CLUSTER, Arc::new(|lb: Arc<dyn LoadBalance>| -> Arc<dyn Cluster> {
        Arc::new(FailoverCluster::new(2, lb))
    }));
}

struct FailoverClusterInvoker {
    directory: Arc<dyn Directory>,
    loadbalance: Arc<dyn LoadBalance>,
    retries: usize,
}

impl Node for FailoverClusterInvoker {
    fn get_url(&self) -> &Url {
        self.directory.get_url()
    }

    fn is_available(&self) -> bool {
        self.directory.is_available()
    }

    fn destroy(&self) {
        self.directory.destroy()
    }
}

#[async_trait]
impl Invoker for FailoverClusterInvoker {
    async fn invoke(&self, invocation: &dyn Invocation) -> crate::Result<Response> {
        let invokers = self.directory.list(invocation);
        if invokers.is_empty() {
            return Err(AppError::Custom("no available invokers".to_string()));
        }

        let mut last_err = None;
        for _ in 0..=self.retries {
            let invoker = self.loadbalance.select(&invokers, invocation);
            match invoker.invoke(invocation).await {
                Ok(resp) => {
                    // Application-level error in response — treat as retryable
                    if let Some(err) = &resp.err {
                        last_err = Some(String::from_utf8_lossy(err).to_string());
                        warn!("invoke returned error, retrying: {}", last_err.as_ref().unwrap());
                        continue;
                    }
                    return Ok(resp);
                }
                Err(e) => {
                    last_err = Some(e.to_string());
                    warn!("invoke failed, retrying: {}", e);
                }
            }
        }

        Err(AppError::Custom(last_err.unwrap_or_else(|| "all retries exhausted".to_string())))
    }
}
