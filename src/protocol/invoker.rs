use async_trait::async_trait;
use crate::common::node::Node;
use crate::protocol::invocation::Invocation;
use crate::remoting::exchange::Response;

#[async_trait]
pub trait Invoker: Node {
    async fn invoke(&self, invocation: &dyn Invocation) -> crate::Result<Response>;
}
