pub struct ServiceConfig {
    pub interface_name: String,
    pub version: String,
    pub group: String,
    pub registry: RegistryConfig,
}

pub struct ReferenceConfig {
    pub interface_name: String,
    pub version: String,
    pub group: String,
    pub registry: RegistryConfig,
    pub cluster: String,
    pub loadbalance: String,
    /// Filter names in execution order. Looked up from the filter extension registry.
    /// Empty by default (no filters).
    pub filters: Vec<String>,
}

pub struct RegistryConfig {
    pub protocol: String,
    pub address: String,
    pub namespace: String,
    pub username: String,
    pub password: String,
}

impl Default for ReferenceConfig {
    fn default() -> Self {
        Self {
            interface_name: String::new(),
            version: "1.0.0".to_string(),
            group: String::new(),
            registry: RegistryConfig {
                protocol: "nacos".to_string(),
                address: "127.0.0.1:8848".to_string(),
                namespace: "public".to_string(),
                username: "nacos".to_string(),
                password: "nacos".to_string(),
            },
            cluster: "failover".to_string(),
            loadbalance: "random".to_string(),
            filters: Vec::new(),
        }
    }
}
