use serde::{Serialize, Deserialize};


#[derive(Debug, Eq, PartialEq, Hash, Serialize, Deserialize, Clone)]
pub struct Url {
    pub address: String,
    pub ip: String,
    pub port: u16,
    pub timeout: u64,
    pub token: Option<String>,
}

#[derive(Debug, Eq, PartialEq, Hash, Clone)]
pub struct ServiceConfig {
    pub service_name: String,
    pub service_version: String,
    /// Dubbo service group, empty means no group
    pub group: String,
    pub service_unique_name: String,
}

impl ServiceConfig {
    pub fn new(service_name: &str, service_version: &str) -> Self {
        Self::with_group(service_name, service_version, "")
    }

    pub fn with_group(service_name: &str, service_version: &str, group: &str) -> Self {
        let service_unique_name = if group.is_empty() {
            format!("{}:{}", service_name, service_version)
        } else {
            format!("{}:{}:{}", group, service_name, service_version)
        };
        Self {
            service_name: service_name.to_string(),
            service_version: service_version.to_string(),
            group: group.to_string(),
            service_unique_name,
        }
    }

    /// Nacos service name for subscription: `providers:{interface}:{version}[:{dubbo_group}]`
    pub fn nacos_service_name(&self) -> String {
        if self.group.is_empty() {
            format!("providers:{}:{}", self.service_name, self.service_version)
        } else {
            format!("providers:{}:{}:{}", self.service_name, self.service_version, self.group)
        }
    }
}

#[derive(Debug)]
pub struct InterfaceConfig {
    pub service: ServiceConfig,
    pub method_name: String,
    pub method_parameter_types: String,
}
