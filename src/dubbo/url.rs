use std::sync::Arc;
use serde_derive::{Serialize, Deserialize};


#[derive(Debug, Eq, PartialEq, Hash, Serialize, Deserialize, Clone)]
pub struct Url {
    pub address: String,
    pub ip: String,
    pub port: u16,
    pub timeout: u64,
    // pub connections: u8,
    pub token: Option<String>,
}

pub struct ServiceConfig {
    pub service_name: Arc<String>,
    pub service_version: Arc<String>,
    pub group: Arc<String>,
    pub service_unique_name: Arc<String>,
}

pub struct InterfaceConfig {
    pub service : ServiceConfig,
    pub method_name: Arc<String>,
    pub method_parameter_types: Arc<String>,
}