use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dashmap::{DashMap, mapref::entry::Entry};
use rand::RngExt;
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;

use async_trait::async_trait;
use crate::common::url::Url;
use crate::remoting::dubbo::{DubboClient, ProtocolEvent};
use crate::remoting::exchange::{Request, Response};
use crate::protocol::{Protocol, Result};
use crate::protocol::invoker::Invoker;
use crate::protocol::exporter::Exporter;
use crate::error::AppError;
use crate::remoting::Client;
use log::warn;

pub struct DubboProtocol {
    share: Arc<ProtocolShare>,
    event_handle: JoinHandle<()>,
}

pub struct ProtocolShare {
    clients: DashMap<String, Arc<DubboClient>>,
    pub service_url_map: DashMap<String, Vec<Arc<Url>>>,
    pub request_id_map: DashMap<i64, tokio::sync::oneshot::Sender<Response>>,
    pub protocol_sender: tokio::sync::mpsc::Sender<ProtocolEvent>,
}

impl DubboProtocol {
    pub fn new() -> DubboProtocol {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let share = Arc::new(ProtocolShare {
            clients: DashMap::new(),
            service_url_map: DashMap::new(),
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

    pub async fn send_request(&self, req: Request) -> Result<Response> {
        let service_key = &req.service_unique_name;
        let urls = self.share.service_url_map.get(service_key)
            .filter(|urls| !urls.is_empty())
            .ok_or_else(|| AppError::Custom(format!("service not found: {}", service_key)))?;

        let idx = rand::rng().random_range(0..urls.len());
        let url = urls[idx].clone();
        let client = self.get_or_create_client(&url).await?;

        let (tx, rx) = tokio::sync::oneshot::channel();
        let req_id = req.request_id;
        self.share.request_id_map.insert(req.request_id, tx);

        if let Err(e) = client.send(req).await {
            self.share.request_id_map.remove(&req_id);
            return Err(e);
        }

        let resp = tokio::time::timeout(Duration::from_millis(url.timeout()), rx)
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

    async fn get_or_create_client(&self, url: &Url) -> Result<Arc<DubboClient>> {
        let address = url.address();
        if let Some(client) = self.share.clients.get(&address) {
            return Ok(Arc::clone(client.value()));
        }
        let client = DubboClient::connect(address.clone(), url.timeout(), self.share.protocol_sender.clone()).await?;
        let client = Arc::new(client);
        match self.share.clients.entry(address) {
            Entry::Occupied(e) => Ok(Arc::clone(e.get())),
            Entry::Vacant(e) => {
                e.insert(Arc::clone(&client));
                Ok(client)
            }
        }
    }
}

#[async_trait]
impl Protocol for DubboProtocol {
    async fn export(&self, _invoker: Arc<dyn Invoker>) -> Result<Arc<dyn Exporter>> {
        todo!("DubboProtocol::export not implemented")
    }

    async fn refer(&self, _url: Url) -> Result<Arc<dyn Invoker>> {
        todo!("DubboProtocol::refer not implemented")
    }

    fn destroy(&self) {
        self.event_handle.abort();
    }
}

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
                                        err: Some(Bytes::from(err.to_string())),
                                    });
                                }
                            }
                        }
                        ProtocolEvent::ConnectionRemoteClosed(remote_address, _local_address) => {
                            share.clients.remove(&remote_address);
                        }
                        ProtocolEvent::ServiceUrlCheck(service, new_urls) => {
                            let new_addresses: HashSet<String> = new_urls.iter()
                                .map(|u| u.address())
                                .collect();
                            let old_addresses: HashSet<String> = share.clients.iter()
                                .map(|e| e.key().clone())
                                .collect();

                            for url in &new_urls {
                                let addr = url.address();
                                if !old_addresses.contains(&addr) {
                                    match DubboClient::connect(
                                        addr.clone(),
                                        url.timeout(),
                                        share.protocol_sender.clone(),
                                    ).await {
                                        Ok(client) => { share.clients.insert(addr, Arc::new(client)); }
                                        Err(e) => warn!("connect to {} fail: {}", addr, e),
                                    }
                                }
                            }
                            for addr in old_addresses.difference(&new_addresses) {
                                share.clients.remove(addr);
                            }
                            if new_urls.is_empty() {
                                share.service_url_map.remove(&service);
                            } else {
                                share.service_url_map.insert(service, new_urls);
                            }
                        }
                    }
                }
                None => break,
            };
        }
    })
}
