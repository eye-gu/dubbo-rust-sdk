use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use dashmap::{DashMap, DashSet};
use tokio::task::JoinHandle;
use crate::dubbo::url::Url;
use serde_derive::{Serialize, Deserialize};
use tokio::sync::mpsc::Receiver;
use tokio::time::sleep;
use crate::dubbo::framework::{FrameworkShare, RegistryConfig};
use crate::util;
use crate::util::http_utils::get_json;
use crate::util::utils::convert;
use crate::Result;


pub struct NacosRegistry {
    share : Arc<RegistryShare>,
    event_handle: JoinHandle<()>,
    handle: JoinHandle<()>,
}

struct RegistryShare {
    framework_share: Arc<FrameworkShare>,
    registry_address: String,
    namespace: String,
    all_services :DashSet<ServiceConfig>,
    all_address:DashMap<String, Url>,
}

impl NacosRegistry {

    pub fn new(config:RegistryConfig, receiver:Receiver<RegistryEvent>, framework_share: Arc<FrameworkShare>) -> NacosRegistry {
        let share = Arc::new(RegistryShare {
            framework_share,
            registry_address: config.registry_address,
            namespace: config.namespace,
            all_services: DashSet::new(),
            all_address: DashMap::new(),
        });

        let handle = handle_registry(share.clone());
        let event_handle = handle_event(share.clone(), receiver);

        NacosRegistry {
            share,
            event_handle,
            handle,
        }
    }
}


fn handle_event(share:Arc<RegistryShare>, mut receiver:Receiver<RegistryEvent>) -> JoinHandle<()> {
    return tokio::spawn(async move {
        loop {
            let option = receiver.recv().await;
            match option {
                None => break,
                Some(event) => {
                    match event {
                        RegistryEvent::AddService(service_config) => {
                            share.all_services.insert(service_config);
                        },
                    }
                }
            }
        }
    });
}

fn handle_registry(share:Arc<RegistryShare>) -> JoinHandle<()> {
    return tokio::spawn(async move {
        loop {
            sleep(Duration::from_millis(1000)).await;
            let mut all_address:HashMap<String, Url> = HashMap::with_capacity(128);
            let _service_url_map: HashMap<String, Vec<Arc<Url>>> = HashMap::with_capacity(256);

            for service in share.all_services.iter() {
                let result = get_hosts(share.clone(), &service).await;
                match result {
                    Err(e) => println!("get service {}:{}:{} instance list fail:{}", service.service_name, service.service_version, service.group, e),
                    Ok(hosts) => {
                        for host in hosts.iter() {
                            handle_all_service(host, &mut all_address);
                        }
                    }
                }
            }


            for (address, _url) in all_address.into_iter() {
                let _option = share.all_address.get_mut(&address);
            }
        }
    });
}

fn handle_all_service(host: &Host, all_address:&mut HashMap<String, Url>) {
    let address = format!("{}:{}", host.ip, host.port);
    let option = all_address.get_mut(&address);
    match option {
        None => {
            let url = Url {
                address: address.clone(),
                ip: host.ip.clone(),
                port: host.port,
                timeout: util::utils::convert(host.metadata.get("timeout"), 60000),
                token: None,
            };
            all_address.insert(address, url);
        },
        Some(url) => {
            let timeout:u64 = convert(host.metadata.get("timeout"), 60000);
            if timeout < url.timeout {
                url.timeout = timeout;
            }
        },
    }
}


async fn get_hosts(share:Arc<RegistryShare>, service:&ServiceConfig) -> Result<Vec<Host>>  {
    let uri = format!("{}/nacos/v1/ns/instance/list?serviceName=providers:{}:{}:{}&namespaceId={}&healthyOnly=true",
                      share.registry_address, service.service_name, service.service_version, service.group, share.namespace);
    let value = get_json(&uri).await?;
    let response: InstanceListResponse = serde_json::from_value(value)?;
    return Ok(response.hosts);
}

#[derive(Serialize, Deserialize, Debug)]
struct InstanceListResponse {
    hosts: Vec<Host>
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Host {
    pub ip:String,
    pub port: u16,
    pub metadata: HashMap<String, String>,
}



pub enum RegistryEvent {
    AddService(ServiceConfig),
}


#[derive(Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct ServiceConfig {
    pub service_name: String,
    pub service_version: String,
    pub group: String,
    pub service_unique_name: String,
}