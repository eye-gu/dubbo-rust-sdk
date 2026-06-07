use std::collections::HashMap;
use std::sync::Arc;

use crate::common::url::Url;
use crate::config::{ReferenceConfig, RegistryConfig};
use crate::protocol::dubbo::DubboProtocol;
use crate::registry::{Registry, NotifyListener, ServiceEvent};
use crate::registry::nacos::{NacosRegistry, NacosRegistryConfig};
use crate::remoting::dubbo::ProtocolEvent;
use crate::remoting::exchange::{Request, Response};

pub struct Dubbo {
    dubbo_protocol_version: String,
    registries: HashMap<String, Arc<dyn Registry>>,
    protocol: DubboProtocol,
}

impl Dubbo {
    pub fn new() -> Self {
        Self {
            dubbo_protocol_version: "2.0.2".to_string(),
            registries: HashMap::new(),
            protocol: DubboProtocol::new(),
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

    /// Subscribe to a service via registry. Discovered instances are pushed to the protocol
    /// for connection management.
    pub async fn subscribe(&self, config: &ReferenceConfig) -> crate::registry::Result<()> {
        let registry = self.registries.get("default")
            .ok_or_else(|| crate::error::AppError::Registry("no registry configured".to_string()))?;

        let service_unique_name = if config.group.is_empty() {
            format!("{}:{}", config.interface_name, config.version)
        } else {
            format!("{}:{}:{}", config.group, config.interface_name, config.version)
        };

        let mut url = Url::new("dubbo", "", 0, &config.interface_name);
        url.set_param("version".to_string(), config.version.clone());
        url.set_param("group".to_string(), config.group.clone());

        let protocol_sender = self.protocol.sender();
        let listener: Arc<dyn NotifyListener> = Arc::new(ProtocolNotifyListener {
            service_unique_name,
            protocol_sender,
        });

        registry.subscribe(&url, listener).await
    }

    /// Send an RPC request.
    pub async fn send(
        &self,
        config: &ReferenceConfig,
        method_name: &str,
        method_parameter_types: &str,
        json: String,
    ) -> crate::Result<Response> {
        let service_unique_name = if config.group.is_empty() {
            format!("{}:{}", config.interface_name, config.version)
        } else {
            format!("{}:{}:{}", config.group, config.interface_name, config.version)
        };

        let attachments = build_attachments(config);

        let request = Request::new(
            self.dubbo_protocol_version.clone(),
            config.interface_name.clone(),
            config.version.clone(),
            method_name.to_string(),
            method_parameter_types.to_string(),
            json,
            attachments,
            service_unique_name,
        );

        self.protocol.send_request(request).await
            .map_err(|e| crate::error::AppError::Custom(e.to_string()))
    }
}

fn build_attachments(config: &ReferenceConfig) -> String {
    let mut map = serde_json::Map::new();
    map.insert("path".into(), serde_json::Value::String(config.interface_name.clone()));
    map.insert("version".into(), serde_json::Value::String(config.version.clone()));
    map.insert("group".into(), serde_json::Value::String(config.group.clone()));
    map.insert("interface".into(), serde_json::Value::String(config.interface_name.clone()));
    serde_json::Value::Object(map).to_string()
}

/// Bridges registry NotifyListener events to ProtocolEvent::ServiceUrlCheck
struct ProtocolNotifyListener {
    service_unique_name: String,
    protocol_sender: tokio::sync::mpsc::Sender<ProtocolEvent>,
}

#[async_trait::async_trait]
impl NotifyListener for ProtocolNotifyListener {
    async fn notify(&self, event: ServiceEvent) {
        let urls: Vec<Arc<Url>> = event.urls.into_iter().map(Arc::new).collect();
        if let Err(e) = self.protocol_sender.send(ProtocolEvent::ServiceUrlCheck(
            self.service_unique_name.clone(),
            urls,
        )).await {
            log::error!("send ServiceUrlCheck fail: {}", e);
        }
    }
}
