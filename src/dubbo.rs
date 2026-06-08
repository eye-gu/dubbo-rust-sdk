use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;

use crate::common::url::Url;
use crate::config::{ReferenceConfig, RegistryConfig};
use crate::cluster::directory::registry::RegistryDirectory;
use crate::cluster::{failover, get_cluster, get_loadbalance};
use crate::filter::{chain::build_invoker_chain, get_filters};
use crate::protocol::dubbo::DubboProtocol;
use crate::protocol::invoker::Invoker;
use crate::protocol::invocation::RpcInvocation;
use crate::registry::Registry;
use crate::registry::nacos::{NacosRegistry, NacosRegistryConfig};
use crate::remoting::exchange::Response;

pub struct Dubbo {
    registries: HashMap<String, Arc<dyn Registry>>,
    protocol: Arc<DubboProtocol>,
    cluster_invokers: DashMap<String, Arc<dyn Invoker>>,
}

impl Dubbo {
    pub fn new() -> Self {
        // Register built-in extensions
        crate::cluster::random::register();
        failover::register();

        Self {
            registries: HashMap::new(),
            protocol: Arc::new(DubboProtocol::new()),
            cluster_invokers: DashMap::new(),
        }
    }

    pub async fn add_registry(&mut self, name: &str, config: RegistryConfig) -> crate::registry::Result<()> {
        match config.protocol.as_str() {
            "nacos" => {
                let registry = NacosRegistry::new(NacosRegistryConfig {
                    registry_address: config.address,
                    namespace: config.namespace,
                    username: config.username,
                    password: config.password,
                }).await?;
                self.registries.insert(name.to_string(), Arc::new(registry));
            }
            _ => return Err(crate::error::AppError::Registry(format!("unsupported registry: {}", config.protocol))),
        }
        Ok(())
    }

    /// Subscribe to a service via registry. Creates the full invocation chain:
    /// FilterChain → ClusterInvoker → Directory → LoadBalance → DubboInvoker
    pub async fn subscribe(&self, ref_config: &ReferenceConfig) -> crate::registry::Result<()> {
        let registry = self.registries.get("default")
            .ok_or_else(|| crate::error::AppError::Registry("no registry configured".to_string()))?;

        let service_key = build_service_key(ref_config);

        let mut url = Url::new("dubbo", "", 0, &ref_config.interface_name);
        url.set_param("version".to_string(), ref_config.version.clone());
        url.set_param("group".to_string(), ref_config.group.clone());

        // Directory bridges registry notifications to invoker list
        let directory = Arc::new(RegistryDirectory::new(
            registry.clone(),
            self.protocol.clone(),
            url,
        ));
        directory.subscribe().await?;

        // Select LoadBalance from registry by config
        let loadbalance = get_loadbalance(&ref_config.loadbalance)
            .ok_or_else(|| crate::error::AppError::Custom(
                format!("no loadbalance registered for: {}", ref_config.loadbalance)
            ))?;

        // Select Cluster from registry by config, then build invocation chain
        let cluster_ctor = get_cluster(&ref_config.cluster)
            .ok_or_else(|| crate::error::AppError::Custom(
                format!("no cluster registered for: {}", ref_config.cluster)
            ))?;
        let cluster = cluster_ctor(loadbalance);
        let cluster_invoker = cluster.join(directory).await;

        // Build filter chain around cluster invoker
        let filters = get_filters(&ref_config.filters);
        let invoker = if filters.is_empty() {
            cluster_invoker
        } else {
            build_invoker_chain(cluster_invoker, filters)
        };

        self.cluster_invokers.insert(service_key, invoker);
        Ok(())
    }

    /// Send an RPC request through the cluster invocation chain.
    pub async fn send(
        &self,
        config: &ReferenceConfig,
        method_name: &str,
        method_parameter_types: &str,
        json: String,
    ) -> crate::Result<Response> {
        let service_key = build_service_key(config);

        let cluster_invoker = self.cluster_invokers.get(&service_key)
            .ok_or_else(|| crate::error::AppError::Custom(format!("service not subscribed: {}", service_key)))?;

        let invocation = RpcInvocation::new(
            method_name.to_string(),
            method_parameter_types.to_string(),
            json,
            build_attachments_map(config),
        );

        cluster_invoker.invoke(&invocation).await
    }
}

fn build_service_key(config: &ReferenceConfig) -> String {
    if config.group.is_empty() {
        format!("{}:{}", config.interface_name, config.version)
    } else {
        format!("{}:{}:{}", config.group, config.interface_name, config.version)
    }
}

fn build_attachments_map(config: &ReferenceConfig) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    map.insert("path".to_string(), config.interface_name.clone());
    map.insert("interface".to_string(), config.interface_name.clone());
    map.insert("version".to_string(), config.version.clone());
    if !config.group.is_empty() {
        map.insert("group".to_string(), config.group.clone());
    }
    map
}
