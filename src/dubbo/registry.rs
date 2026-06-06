use std::sync::Arc;

use nacos_sdk::api::naming::{NamingChangeEvent, NamingEventListener, NamingService, NamingServiceBuilder};
use nacos_sdk::api::props::ClientProps;
use tokio::sync::mpsc::Sender;

use crate::dubbo::protocol::ProtocolEvent;
use crate::dubbo::url::ServiceConfig;
use crate::error::AppError;
use crate::util::utils;
use crate::Result;

const DEFAULT_NACOS_GROUP: &str = "DEFAULT_GROUP";

pub struct NacosRegistry {
    naming_service: NamingService,
    nacos_group: String,
}

impl NacosRegistry {
    pub async fn new(config: RegistryConfig) -> Result<NacosRegistry> {
        let client_props = ClientProps::new()
            .server_addr(&config.registry_address)
            .namespace(&config.namespace)
            .auth_username(&config.username)
            .auth_password(&config.password);

        let naming_service = NamingServiceBuilder::new(client_props)
            .enable_auth_plugin_http()
            .build()
            .await
            .map_err(|e| AppError::Registry(format!("failed to build NamingService: {}", e)))?;

        Ok(NacosRegistry {
            naming_service,
            nacos_group: DEFAULT_NACOS_GROUP.to_string(),
        })
    }

    pub async fn subscribe(&self, service: &ServiceConfig, protocol_sender: Sender<ProtocolEvent>) {
        let service_name = service.nacos_service_name();
        log::info!("subscribing: service_name={}, nacos_group={}, unique_name={}", service_name, self.nacos_group, service.service_unique_name);
        let unique_name = service.service_unique_name.clone();
        let listener = Arc::new(InstanceChangeListener {
            service_unique_name: unique_name,
            protocol_sender,
        });

        if let Err(e) = self.naming_service.subscribe(
            service_name,
            Some(self.nacos_group.clone()),
            Vec::new(),
            listener,
        ).await {
            log::error!("subscribe service {} fail: {}", service.service_unique_name, e);
        } else {
            log::info!("subscribe ok: {}", service.service_unique_name);
        }
    }
}

struct InstanceChangeListener {
    service_unique_name: String,
    protocol_sender: Sender<ProtocolEvent>,
}

impl NamingEventListener for InstanceChangeListener {
    fn event(&self, event: Arc<NamingChangeEvent>) {
        let instances = match &event.instances {
            Some(instances) => instances,
            None => {
                log::warn!("received event with no instances for {}", self.service_unique_name);
                return;
            }
        };

        log::info!("received {} instances for {}, healthy: {}", instances.len(), self.service_unique_name, instances.iter().filter(|i| i.healthy).count());

        let urls: Vec<Arc<crate::dubbo::url::Url>> = instances.iter()
            .filter(|i| i.healthy)
            .map(|i| {
                Arc::new(crate::dubbo::url::Url {
                    address: format!("{}:{}", i.ip, i.port),
                    ip: i.ip.clone(),
                    port: i.port as u16,
                    timeout: utils::opt_parse(i.metadata.get("timeout"), 60000),
                    token: None,
                })
            })
            .collect();

        let sender = self.protocol_sender.clone();
        let service_unique_name = self.service_unique_name.clone();
        tokio::spawn(async move {
            if let Err(e) = sender.send(ProtocolEvent::ServiceUrlCheck(service_unique_name, urls)).await {
                log::error!("send ServiceUrlCheck fail: {}", e);
            }
        });
    }
}

pub struct RegistryConfig {
    pub registry_address: String,
    pub namespace: String,
    pub username: String,
    pub password: String,
}
