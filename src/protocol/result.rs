use std::collections::HashMap;

pub trait RpcResult: Send + Sync {
    fn value(&self) -> Option<&str>;
    fn error(&self) -> Option<&str>;
    fn attachments(&self) -> &HashMap<String, String>;
}
