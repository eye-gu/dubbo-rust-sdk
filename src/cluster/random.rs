use std::sync::Arc;

use crate::cluster::{LoadBalance, register_loadbalance};
use crate::protocol::invocation::Invocation;
use crate::protocol::invoker::Invoker;
use rand::RngExt;

pub struct RandomLoadBalance;

impl LoadBalance for RandomLoadBalance {
    fn select(&self, invokers: &[Arc<dyn Invoker>], _invocation: &dyn Invocation) -> Arc<dyn Invoker> {
        let idx = rand::rng().random_range(0..invokers.len());
        Arc::clone(&invokers[idx])
    }
}

/// Register RandomLoadBalance into the global extension registry.
pub fn register() {
    register_loadbalance(crate::common::constants::DEFAULT_LOADBALANCE, Arc::new(RandomLoadBalance));
}
