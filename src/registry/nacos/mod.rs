use std::sync::Arc;

use async_trait::async_trait;
use nacos_sdk::api::naming::{NamingChangeEvent, NamingEventListener, NamingService, NamingServiceBuilder};
use nacos_sdk::api::props::ClientProps;

use crate::common::url::Url;
use crate::common::node::Node;
use crate::registry::{Registry, NotifyListener, ServiceEvent, ServiceEventAction, Result};
use crate::error::AppError;
use crate::util::utils;

const DEFAULT_NACOS_GROUP: &str = "DEFAULT_GROUP";

pub struct NacosRegistryConfig {
    pub registry_address: String,
    pub namespace: String,
    pub username: String,
    pub password: String,
}

pub struct NacosRegistry {
    naming_service: NamingService,
    nacos_group: String,
    url: Url,
}

impl NacosRegistry {
    pub async fn new(config: NacosRegistryConfig) -> Result<NacosRegistry> {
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

        let url = Url::new("nacos", &config.registry_address, 0, "registry");

        Ok(NacosRegistry {
            naming_service,
            nacos_group: DEFAULT_NACOS_GROUP.to_string(),
            url,
        })
    }
}

impl Node for NacosRegistry {
    fn get_url(&self) -> &Url {
        &self.url
    }

    fn is_available(&self) -> bool {
        true
    }

    fn destroy(&self) {
        // cleanup
    }
}

#[async_trait]
impl Registry for NacosRegistry {
    async fn register(&self, _url: &Url) -> Result<()> {
        todo!("NacosRegistry::register")
    }

    async fn unregister(&self, _url: &Url) -> Result<()> {
        todo!("NacosRegistry::unregister")
    }

    async fn subscribe(&self, url: &Url, listener: Arc<dyn NotifyListener>) -> Result<()> {
        let version = url.get_param_or_default("version", "1.0.0");
        let group = url.get_param_or_default("group", "");
        let service_name = if group.is_empty() {
            format!("providers:{}:{}", url.path, version)
        } else {
            format!("providers:{}:{}:{}", url.path, version, group)
        };
        log::info!("subscribing: service_name={}, nacos_group={}", service_name, self.nacos_group);

        let listener_wrapper = Arc::new(NacosListenerAdapter { listener });
        if let Err(e) = self.naming_service.subscribe(
            service_name,
            Some(self.nacos_group.clone()),
            Vec::new(),
            listener_wrapper,
        ).await {
            return Err(AppError::Registry(format!("subscribe fail: {}", e)));
        }
        Ok(())
    }

    async fn unsubscribe(&self, _url: &Url, _listener: Arc<dyn NotifyListener>) -> Result<()> {
        todo!("NacosRegistry::unsubscribe")
    }
}

struct NacosListenerAdapter {
    listener: Arc<dyn NotifyListener>,
}

impl NamingEventListener for NacosListenerAdapter {
    fn event(&self, event: Arc<NamingChangeEvent>) {
        let instances = match &event.instances {
            Some(instances) => instances,
            None => return,
        };

        let urls: Vec<Url> = instances.iter()
            .filter(|i| i.healthy)
            .map(|i| {
                let mut url = Url::new("dubbo", &i.ip, i.port as u16, "");
                url.set_param("timeout".to_string(), utils::opt_parse(i.metadata.get("timeout"), "60000".to_string()));
                url
            })
            .collect();

        let listener = self.listener.clone();
        tokio::spawn(async move {
            listener.notify(ServiceEvent {
                service_name: String::new(),
                action: ServiceEventAction::Added,
                urls,
            }).await;
        });
    }
}
