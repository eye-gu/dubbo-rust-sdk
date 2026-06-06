use dubbo_rust_sdk::dubbo::framework::{Framework, FrameworkConfig, RegistryConfig};
use dubbo_rust_sdk::dubbo::url::{InterfaceConfig, ServiceConfig};

#[tokio::main]
async fn main() {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();
    let config = FrameworkConfig {
        dubbo_protocol_version: "2.0.2".to_string(),
        registry_config: RegistryConfig {
            registry_address: "127.0.0.1:8848".to_string(),
            namespace: "public".to_string(),
            username: "nacos".to_string(),
            password: "nacos".to_string(),
        },
    };

    let service_config = ServiceConfig::with_group(
        "com.example.dubbo2.api.GreetingService",
        "1.0.0",
        "group",
    );

    let interface = InterfaceConfig {
        service: service_config,
        method_name: "sayHello".to_string(),
        method_parameter_types: "Lcom/example/dubbo2/api/GreetingRequest;".to_string(),
    };

    let framework = Framework::new(config).await.expect("failed to init framework");
    framework.add_api(&interface).await.expect("add api fail");
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    match framework.send(&interface, "{\"name\":\"ggg\"}".to_string()).await {
        Ok(resp) => {
            println!("response status: {}", resp.status);
            if let Some(json) = &resp.json {
                println!("response json: {}", String::from_utf8_lossy(json));
            }
            if let Some(err) = resp.err {
                println!("response error: {}", String::from_utf8_lossy(&err));
            }
        }
        Err(e) => println!("send fail: {}", e),
    }

    println!("RPC call completed, keeping alive for heartbeat...");
    tokio::signal::ctrl_c().await.expect("failed to listen for ctrl+c");
    println!("shutting down");
}
