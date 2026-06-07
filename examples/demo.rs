use dubbo_rust_sdk::dubbo::Dubbo;
use dubbo_rust_sdk::config::{ReferenceConfig, RegistryConfig};

#[tokio::main]
async fn main() {
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();

    let mut dubbo = Dubbo::new();

    dubbo.add_registry("default", RegistryConfig {
        protocol: "nacos".to_string(),
        address: "127.0.0.1:8848".to_string(),
        namespace: "public".to_string(),
        username: "nacos".to_string(),
        password: "nacos".to_string(),
    }).await.expect("failed to add registry");

    let config = ReferenceConfig {
        interface_name: "com.example.dubbo2.api.GreetingService".to_string(),
        version: "1.0.0".to_string(),
        group: "group".to_string(),
        ..Default::default()
    };

    dubbo.subscribe(&config).await.expect("subscribe fail");
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    match dubbo.send(
        &config,
        "sayHello",
        "Lcom/example/dubbo2/api/GreetingRequest;",
        "{\"name\":\"ggg\"}".to_string(),
    ).await {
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
