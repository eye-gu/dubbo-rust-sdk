use std::sync::Arc;
use dubbo_rust_sdk::dubbo::framework::{Framework, FrameworkConfig, RegistryConfig};
use dubbo_rust_sdk::dubbo::url::{InterfaceConfig, ServiceConfig};

#[tokio::main]
async fn main() {
    let config = FrameworkConfig{
        dubbo_protocol_version: "2.0.2".to_string(),
        registry_config: RegistryConfig { registry_address: "http://127.0.0.1:8848/".to_string(), namespace: "dev".to_string() }
    };


    let service_config = ServiceConfig {
        service_name: Arc::new(String::from(serde_json::to_string("com.example.dubbo.api.NonProtoDemoService").unwrap())),
        service_version: Arc::new(serde_json::to_string("1.0.0").unwrap()),
        group: Arc::new("group".to_string()),
        service_unique_name: Arc::new(String::from("group:com.example.dubbo.api.NonProtoDemoService:1.0.0"))
    };

    let interface = InterfaceConfig {
        service:service_config,
        method_name: Arc::new(serde_json::to_string("sayHelloNonProto").unwrap()),
        method_parameter_types: Arc::new(serde_json::to_string("Lcom/example/dubbo/api/NonProtoDemoRequest;").unwrap()),
    };


    let framework = Framework::new(config);
    framework.add_api(&interface);

    framework.send(&interface, Arc::new("{\"name\":\"ggg\"}".to_string())).await
}
