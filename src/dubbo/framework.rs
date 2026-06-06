use std::sync::Arc;

use crate::dubbo::protocol::{DubboProtocol, ProtocolEvent};
use crate::dubbo::registry::NacosRegistry;
use crate::dubbo::url::InterfaceConfig;
use crate::dubbo::frame::{Request, Response};
use crate::Result;

pub use crate::dubbo::registry::RegistryConfig;


pub struct Framework {
    pub dubbo_protocol_version: Arc<String>,
    pub registry: NacosRegistry,
    pub protocol: DubboProtocol,
    pub share: Arc<FrameworkShare>,
}

pub struct FrameworkShare {
    pub protocol_sender: tokio::sync::mpsc::Sender<ProtocolEvent>,
}

impl Framework {
    pub async fn new(config: FrameworkConfig) -> Result<Framework> {
        let (protocol_sender, protocol_receiver) = tokio::sync::mpsc::channel(32);

        let share = Arc::new(FrameworkShare {
            protocol_sender,
        });

        let registry = NacosRegistry::new(config.registry_config).await?;
        let protocol = DubboProtocol::new(protocol_receiver, share.clone());

        Ok(Framework {
            dubbo_protocol_version: Arc::new(config.dubbo_protocol_version),
            registry,
            protocol,
            share,
        })
    }

    pub async fn send(&self, interface: &InterfaceConfig, json: String) -> Result<Response> {
        let attachments = build_attachments(interface);
        let request = Request::new(
            (*self.dubbo_protocol_version).clone(),
            interface.service.service_name.clone(),
            interface.service.service_version.clone(),
            interface.method_name.clone(),
            interface.method_parameter_types.clone(),
            json,
            attachments,
            interface.service.service_unique_name.clone(),
        );
        self.protocol.send(request).await
    }

    pub async fn add_api(&self, api: &InterfaceConfig) -> Result<()> {
        self.registry.subscribe(&api.service, self.share.protocol_sender.clone()).await;
        Ok(())
    }
}

fn build_attachments(interface: &InterfaceConfig) -> String {
    let mut map = serde_json::Map::new();
    map.insert("path".into(), serde_json::Value::String(interface.service.service_name.clone()));
    map.insert("version".into(), serde_json::Value::String(interface.service.service_version.clone()));
    map.insert("group".into(), serde_json::Value::String(interface.service.group.clone()));
    map.insert("interface".into(), serde_json::Value::String(interface.service.service_name.clone()));
    serde_json::Value::Object(map).to_string()
}


pub struct FrameworkConfig {
    pub dubbo_protocol_version: String,
    pub registry_config: RegistryConfig,
}
