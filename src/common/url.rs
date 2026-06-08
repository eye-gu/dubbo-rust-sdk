use std::collections::HashMap;
use serde::{Serialize, Deserialize};

use super::constants;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Url {
    pub protocol: String,
    pub ip: String,
    pub port: u16,
    pub path: String,
    pub params: HashMap<String, String>,
}

impl Url {
    pub fn new(protocol: &str, ip: &str, port: u16, path: &str) -> Self {
        Self {
            protocol: protocol.to_string(),
            ip: ip.to_string(),
            port,
            path: path.to_string(),
            params: HashMap::new(),
        }
    }

    pub fn address(&self) -> String {
        format!("{}:{}", self.ip, self.port)
    }

    pub fn get_param(&self, key: &str) -> Option<&str> {
        self.params.get(key).map(|s| s.as_str())
    }

    pub fn get_param_or_default(&self, key: &str, default: &str) -> String {
        self.params.get(key).cloned().unwrap_or_else(|| default.to_string())
    }

    pub fn set_param(&mut self, key: String, value: String) {
        self.params.insert(key, value);
    }

    pub fn timeout(&self) -> u64 {
        self.get_param(constants::TIMEOUT_KEY)
            .and_then(|v| v.parse().ok())
            .unwrap_or(constants::DEFAULT_TIMEOUT)
    }
}
