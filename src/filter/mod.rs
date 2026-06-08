pub mod chain;

use std::sync::{Arc, LazyLock};

use crate::common::extension::ExtensionRegistry;
use crate::protocol::invoker::Invoker;
use crate::protocol::invocation::Invocation;
use crate::remoting::exchange::Response;

// Global Filter extension registry
static FILTER_REGISTRY: LazyLock<ExtensionRegistry<dyn Filter>> =
    LazyLock::new(ExtensionRegistry::new);

/// Register a Filter implementation with a name.
pub fn register_filter(name: &str, filter: Arc<dyn Filter>) {
    FILTER_REGISTRY.register(name, filter);
}

/// Get a Filter by name. Returns None if not registered.
pub fn get_filter(name: &str) -> Option<Arc<dyn Filter>> {
    FILTER_REGISTRY.get(name)
}

/// Look up multiple filters by name from the registry.
/// Skips names that are not registered (no error).
pub fn get_filters(names: &[String]) -> Vec<Arc<dyn Filter>> {
    names.iter()
        .filter_map(|name| get_filter(name))
        .collect()
}

pub trait Filter: Send + Sync {
    fn invoke(
        &self,
        invoker: &dyn Invoker,
        invocation: &dyn Invocation,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = crate::Result<Response>> + Send + '_>>;
}
