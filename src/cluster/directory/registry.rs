use std::sync::{Arc, RwLock};

use crate::cluster::Directory;
use crate::common::node::Node;
use crate::common::url::Url;
use crate::protocol::invoker::Invoker;
use crate::protocol::invocation::Invocation;
use crate::protocol::Protocol;
use crate::registry::{NotifyListener, ServiceEvent};

pub struct RegistryDirectory {
    registry: Arc<dyn crate::registry::Registry>,
    protocol: Arc<dyn Protocol>,
    url: Url,
    invokers: Arc<RwLock<Vec<Arc<dyn Invoker>>>>,
}

impl RegistryDirectory {
    pub fn new(registry: Arc<dyn crate::registry::Registry>, protocol: Arc<dyn Protocol>, url: Url) -> Self {
        Self {
            registry,
            protocol,
            url,
            invokers: Arc::new(RwLock::new(Vec::new())),
        }
    }

    pub async fn subscribe(&self) -> crate::registry::Result<()> {
        let listener = Arc::new(RegistryDirectoryListener {
            invokers: self.invokers.clone(),
            protocol: self.protocol.clone(),
            subscribe_url: self.url.clone(),
        });
        self.registry.subscribe(&self.url, listener).await
    }

}

impl Node for RegistryDirectory {
    fn get_url(&self) -> &Url {
        &self.url
    }

    fn is_available(&self) -> bool {
        true
    }

    fn destroy(&self) {}
}

impl Directory for RegistryDirectory {
    fn list(&self, _invocation: &dyn Invocation) -> Vec<Arc<dyn Invoker>> {
        self.invokers.read().unwrap().clone()
    }
}

struct RegistryDirectoryListener {
    invokers: Arc<RwLock<Vec<Arc<dyn Invoker>>>>,
    protocol: Arc<dyn Protocol>,
    subscribe_url: Url,
}

#[async_trait::async_trait]
impl NotifyListener for RegistryDirectoryListener {
    async fn notify(&self, event: ServiceEvent) {
        let mut new_invokers = Vec::new();
        for provider_url in &event.urls {
            // Enrich with service metadata from subscribe URL
            let mut url = provider_url.clone();
            url.path = self.subscribe_url.path.clone();
            if url.get_param("version").is_none() {
                url.set_param("version".into(), self.subscribe_url.get_param_or_default("version", "1.0.0"));
            }
            if url.get_param("group").is_none() {
                url.set_param("group".into(), self.subscribe_url.get_param_or_default("group", ""));
            }

            match self.protocol.refer(url).await {
                Ok(invoker) => new_invokers.push(invoker),
                Err(e) => log::warn!("refer failed for {}: {}", provider_url.address(), e),
            }
        }
        log::info!("RegistryDirectory updated: {} invokers", new_invokers.len());
        *self.invokers.write().unwrap() = new_invokers;
    }
}
