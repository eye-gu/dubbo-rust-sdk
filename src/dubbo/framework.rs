use std::sync::Arc;
use tokio::sync::mpsc::Sender;
use crate::dubbo::protocol::{DubboProtocol, ProtocolEvent};
use crate::dubbo::registry::{NacosRegistry, RegistryEvent, ServiceConfig};
use crate::dubbo::url::InterfaceConfig;
use crate::Result;


pub struct Framework {
    pub dubbo_protocol_version: Arc<String>,
    pub registry: NacosRegistry,
    pub protocol: DubboProtocol,
    pub share: Arc<FrameworkShare>,
}

pub struct FrameworkShare {
    registry_sender:Sender<RegistryEvent>,
    pub protocol_sender:Sender<ProtocolEvent>,
}

impl Framework {
    pub fn new(config:FrameworkConfig) -> Framework {
        let (registry_sender, registry_receiver) = tokio::sync::mpsc::channel(8);
        let (protocol_sender, protocol_receiver) = tokio::sync::mpsc::channel(32);

        let share = Arc::new(FrameworkShare {
            registry_sender,
            protocol_sender,
        });

        let registry = NacosRegistry::new(config.registry_config, registry_receiver, share.clone());
        let protocol = DubboProtocol::new(protocol_receiver, share.clone());

        Framework {
            dubbo_protocol_version: Arc::new(serde_json::to_string(&config.dubbo_protocol_version).unwrap()),
            registry,
            protocol,
            share,
        }
    }

    pub async fn send(&self, _interface:&InterfaceConfig, _json:Arc<String>) {
        // todo
    }

    pub async fn add_api(&self, api: &InterfaceConfig) -> Result<()> {
        let service_config = ServiceConfig {
            service_name: api.service.service_name.to_string(),
            service_version: api.service.service_version.to_string(),
            group: api.service.group.to_string(),
            service_unique_name: api.service.service_unique_name.to_string(),
        };
        let result = self.share.registry_sender.send(RegistryEvent::AddService(service_config)).await;
        return match result {
            Ok(_) => Ok(()),
            Err(e) => Err(e)?
        }
    }
}


pub struct FrameworkConfig {
    pub dubbo_protocol_version: String,
    pub registry_config : RegistryConfig,
}

pub struct RegistryConfig {
    pub registry_address: String,
    pub namespace: String
}