use std::collections::HashMap;

pub trait Invocation: Send + Sync {
    fn method_name(&self) -> &str;
    fn parameter_types(&self) -> &str;
    fn arguments(&self) -> &str;
    fn attachments(&self) -> &HashMap<String, String>;
    fn set_attachment(&self, key: String, value: String);
}

/// Concrete invocation carrying method-level RPC parameters.
pub struct RpcInvocation {
    method_name: String,
    parameter_types: String,
    arguments: String,
    attachments: HashMap<String, String>,
}

impl RpcInvocation {
    pub fn new(
        method_name: String,
        parameter_types: String,
        arguments: String,
        attachments: HashMap<String, String>,
    ) -> Self {
        Self {
            method_name,
            parameter_types,
            arguments,
            attachments,
        }
    }
}

impl Invocation for RpcInvocation {
    fn method_name(&self) -> &str {
        &self.method_name
    }

    fn parameter_types(&self) -> &str {
        &self.parameter_types
    }

    fn arguments(&self) -> &str {
        &self.arguments
    }

    fn attachments(&self) -> &HashMap<String, String> {
        &self.attachments
    }

    fn set_attachment(&self, _key: String, _value: String) {
        // RpcInvocation attachments are set at construction time
    }
}
