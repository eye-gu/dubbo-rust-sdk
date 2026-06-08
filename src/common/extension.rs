use std::collections::HashMap;
use std::sync::{Arc, RwLock};

pub struct ExtensionRegistry<T: ?Sized> {
    items: RwLock<HashMap<String, Arc<T>>>,
}

impl<T: ?Sized> ExtensionRegistry<T> {
    pub fn new() -> Self {
        Self {
            items: RwLock::new(HashMap::new()),
        }
    }

    pub fn register(&self, name: &str, ext: Arc<T>) {
        let mut items = self.items.write().unwrap();
        items.insert(name.to_string(), ext);
    }

    pub fn get(&self, name: &str) -> Option<Arc<T>> {
        let items = self.items.read().unwrap();
        items.get(name).cloned()
    }

    /// Get extension by name, fallback to default if not found.
    pub fn get_with_default(&self, name: &str, default_name: &str) -> Option<Arc<T>> {
        self.get(name).or_else(|| self.get(default_name))
    }
}
