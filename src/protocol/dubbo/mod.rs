use std::sync::Arc;
use std::time::Duration;

use dashmap::{DashMap, mapref::entry::Entry};
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;

use async_trait::async_trait;
use crate::common::url::Url;
use crate::common::node::Node;
use crate::remoting::dubbo::{DubboClient, ProtocolEvent};
use crate::remoting::exchange::{Request, Response};
use crate::protocol::{Protocol, Result};
use crate::protocol::invoker::Invoker;
use crate::protocol::invocation::Invocation;
use crate::protocol::exporter::Exporter;
use crate::error::AppError;
use crate::remoting::Client;

pub struct DubboProtocol {
    share: Arc<ProtocolShare>,
    event_handle: JoinHandle<()>,
}

pub struct ProtocolShare {
    clients: DashMap<String, Arc<DubboClient>>,
    pub request_id_map: DashMap<i64, tokio::sync::oneshot::Sender<Response>>,
    pub protocol_sender: tokio::sync::mpsc::Sender<ProtocolEvent>,
}

impl ProtocolShare {
    pub async fn get_or_create_client(&self, url: &Url) -> Result<Arc<DubboClient>> {
        let address = url.address();
        if let Some(client) = self.clients.get(&address) {
            return Ok(Arc::clone(client.value()));
        }
        let client = DubboClient::connect(address.clone(), url.timeout(), self.protocol_sender.clone()).await?;
        let client = Arc::new(client);
        match self.clients.entry(address) {
            Entry::Occupied(e) => Ok(Arc::clone(e.get())),
            Entry::Vacant(e) => {
                e.insert(Arc::clone(&client));
                Ok(client)
            }
        }
    }
}

impl DubboProtocol {
    pub fn new() -> DubboProtocol {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let share = Arc::new(ProtocolShare {
            clients: DashMap::new(),
            request_id_map: DashMap::with_capacity(1024),
            protocol_sender: tx,
        });
        let event_handle = handle_event(share.clone(), rx);
        DubboProtocol { share, event_handle }
    }

    /// Returns a sender for pushing ProtocolEvent (e.g. from registry).
    pub fn sender(&self) -> tokio::sync::mpsc::Sender<ProtocolEvent> {
        self.share.protocol_sender.clone()
    }
}

#[async_trait]
impl Protocol for DubboProtocol {
    async fn export(&self, _invoker: Arc<dyn Invoker>) -> Result<Arc<dyn Exporter>> {
        todo!("DubboProtocol::export not implemented")
    }

    async fn refer(&self, url: Url) -> Result<Arc<dyn Invoker>> {
        // Eagerly connect to the provider
        let _ = self.share.get_or_create_client(&url).await?;
        Ok(Arc::new(DubboInvoker {
            url,
            share: self.share.clone(),
        }))
    }

    fn destroy(&self) {
        self.event_handle.abort();
    }
}

// ---------------------------------------------------------------------------
// DubboInvoker — one invoker per provider URL, does the actual RPC call
// ---------------------------------------------------------------------------

pub struct DubboInvoker {
    url: Url,
    share: Arc<ProtocolShare>,
}

impl Node for DubboInvoker {
    fn get_url(&self) -> &Url {
        &self.url
    }

    fn is_available(&self) -> bool {
        self.share.clients.contains_key(&self.url.address())
    }

    fn destroy(&self) {
        self.share.clients.remove(&self.url.address());
    }
}

#[async_trait]
impl Invoker for DubboInvoker {
    async fn invoke(&self, invocation: &dyn Invocation) -> Result<Response> {
        let service_unique_name = build_service_unique_name(&self.url);
        let attachments_json = build_attachments(invocation, &self.url);

        let request = Request::new(
            "2.0.2".to_string(),
            self.url.path.clone(),
            self.url.get_param_or_default("version", "1.0.0"),
            invocation.method_name().to_string(),
            invocation.parameter_types().to_string(),
            invocation.arguments().to_string(),
            attachments_json,
            service_unique_name,
        );

        let client = self.share.get_or_create_client(&self.url).await?;

        let (tx, rx) = tokio::sync::oneshot::channel();
        let req_id = request.request_id;
        self.share.request_id_map.insert(req_id, tx);

        if let Err(e) = client.send(request).await {
            self.share.request_id_map.remove(&req_id);
            return Err(e);
        }

        let resp = tokio::time::timeout(Duration::from_millis(self.url.timeout()), rx)
            .await
            .map_err(|_| {
                self.share.request_id_map.remove(&req_id);
                AppError::Custom(format!("request timeout, request_id={}", req_id))
            })?
            .map_err(|_| AppError::Custom("response channel closed".to_string()))?;

        if let Some(err) = &resp.err {
            return Err(AppError::Custom(String::from_utf8_lossy(err).to_string()));
        }
        Ok(resp)
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn build_service_unique_name(url: &Url) -> String {
    let version = url.get_param_or_default("version", "1.0.0");
    let group = url.get_param_or_default("group", "");
    if group.is_empty() {
        format!("{}:{}", url.path, version)
    } else {
        format!("{}:{}:{}", group, url.path, version)
    }
}

fn build_attachments(invocation: &dyn Invocation, url: &Url) -> String {
    let mut map = serde_json::Map::new();
    map.insert("path".into(), serde_json::Value::String(url.path.clone()));
    map.insert("version".into(), serde_json::Value::String(url.get_param_or_default("version", "1.0.0")));
    map.insert("group".into(), serde_json::Value::String(url.get_param_or_default("group", "")));
    map.insert("interface".into(), serde_json::Value::String(url.path.clone()));
    for (k, v) in invocation.attachments() {
        map.insert(k.clone(), serde_json::Value::String(v.clone()));
    }
    serde_json::Value::Object(map).to_string()
}

// ---------------------------------------------------------------------------
// Event handling (runs in a background task)
// ---------------------------------------------------------------------------

fn handle_event(share: Arc<ProtocolShare>, mut protocol_receiver: Receiver<ProtocolEvent>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let option = protocol_receiver.recv().await;
            match option {
                Some(event) => {
                    match event {
                        ProtocolEvent::Resp(response) => {
                            if let Some((_, tx)) = share.request_id_map.remove(&response.request_id) {
                                let _ = tx.send(response);
                            }
                        }
                        ProtocolEvent::SendResult(request, error) => {
                            if let Some(err) = error {
                                if let Some((_, tx)) = share.request_id_map.remove(&request.request_id) {
                                    let _ = tx.send(Response {
                                        status: 0,
                                        request_id: request.request_id,
                                        json: None,
                                        attachments: None,
                                        err: Some(bytes::Bytes::from(err.to_string())),
                                    });
                                }
                            }
                        }
                        ProtocolEvent::ConnectionRemoteClosed(remote_address, _local_address) => {
                            share.clients.remove(&remote_address);
                        }
                        // URL management moved to RegistryDirectory; ignore legacy events
                        ProtocolEvent::ServiceUrlCheck(_, _) => {}
                    }
                }
                None => break,
            };
        }
    })
}
