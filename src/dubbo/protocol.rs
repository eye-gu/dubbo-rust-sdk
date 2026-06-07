use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dashmap::{DashMap, mapref::entry::Entry};
use rand::RngExt;
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;

use crate::dubbo::client::Client;
use crate::dubbo::frame::{Request, Response};
use crate::dubbo::framework::FrameworkShare;
use crate::dubbo::protocol::ProtocolEvent::{ConnectionRemoteClosed, Resp, SendResult, ServiceUrlCheck};
use crate::dubbo::url::Url;
use crate::error::AppError;
use crate::Result;
use log::{debug, warn};

pub struct DubboProtocol {
    share: Arc<ProtocolShare>,
    event_handle: JoinHandle<()>,
}

pub struct ProtocolShare {
    framework_share: Arc<FrameworkShare>,
    clients: DashMap<String, Arc<Client>>,
    pub service_url_map: DashMap<String, Vec<Arc<Url>>>,
    pub request_id_map: DashMap<i64, tokio::sync::oneshot::Sender<Response>>,
}


impl DubboProtocol {
    pub fn new(protocol_receiver: Receiver<ProtocolEvent>, framework_share: Arc<FrameworkShare>) -> DubboProtocol {
        let share = Arc::new(ProtocolShare {
            framework_share,
            clients: DashMap::new(),
            service_url_map: DashMap::new(),
            request_id_map: DashMap::with_capacity(1024),
        });

        let event_handle = handle_event(share.clone(), protocol_receiver);

        DubboProtocol {
            share,
            event_handle,
        }
    }

    pub async fn send(&self, req: Request) -> Result<Response> {
        let service_key = &req.service_unique_name;

        let urls = self.share.service_url_map.get(service_key)
            .filter(|urls| !urls.is_empty())
            .ok_or_else(|| AppError::Custom(
                format!("service not found: {}", service_key),
            ))?;

        // Random select
        let idx = rand::rng().random_range(0..urls.len());
        let url = &urls[idx];

        let client = self.get_or_create_client(url).await?;

        let (tx, rx) = tokio::sync::oneshot::channel();
        let req_id = req.request_id;
        self.share.request_id_map.insert(req.request_id, tx);

        if let Err(e) = client.write(req).await {
            self.share.request_id_map.remove(&req_id);
            return Err(e);
        }
        debug!("protocol: request sent, waiting for response, request_id={}", req_id);

        let resp = tokio::time::timeout(
            Duration::from_millis(url.timeout),
            rx,
        )
        .await
        .map_err(|_| {
            self.share.request_id_map.remove(&req_id);
            AppError::Custom(format!("request timeout, request_id={}", req_id))
        })?
        .map_err(|_| AppError::Custom("response channel closed".to_string()))?;

        debug!("protocol: response received, request_id={}, status={}", req_id, resp.status);
        if let Some(err) = &resp.err {
            return Err(AppError::Custom(String::from_utf8_lossy(err).to_string()));
        }
        Ok(resp)
    }

    async fn get_or_create_client(&self, url: &Arc<Url>) -> Result<Arc<Client>> {
        // Fast path: check if connection already exists
        if let Some(client) = self.share.clients.get(&url.address) {
            return Ok(Arc::clone(client.value()));
        }

        // Slow path: create new connection
        let client = Client::connect(
            url.address.clone(),
            url.timeout,
            self.share.framework_share.clone(),
        ).await?;
        let client = Arc::new(client);

        // Atomic check-and-insert to prevent duplicate connections
        match self.share.clients.entry(url.address.clone()) {
            Entry::Occupied(e) => Ok(Arc::clone(e.get())),
            Entry::Vacant(e) => {
                e.insert(Arc::clone(&client));
                Ok(client)
            }
        }
    }
}


fn handle_event(share: Arc<ProtocolShare>, mut protocol_receiver: Receiver<ProtocolEvent>) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let option = protocol_receiver.recv().await;
            match option {
                Some(event) => {
                    match event {
                        Resp(response) => {
                            debug!("protocol event: Resp, request_id={}, status={}", response.request_id, response.status);
                            if let Some((_, tx)) = share.request_id_map.remove(&response.request_id) {
                                let _ = tx.send(response);
                            } else {
                                debug!("protocol event: no pending request for request_id={}", response.request_id);
                            }
                        }
                        SendResult(request, error) => {
                            if let Some(err) = error {
                                warn!("write failed for request_id={}: {}", request.request_id, err);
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
                        ConnectionRemoteClosed(remote_address, _local_address) => {
                            share.clients.remove(&remote_address);
                        }
                        ServiceUrlCheck(service, new_urls) => {
                            let new_addresses: HashSet<String> = new_urls.iter()
                                .map(|u| u.address.clone())
                                .collect();
                            let old_addresses: HashSet<String> = share.clients.iter()
                                .map(|e| e.key().clone())
                                .collect();

                            // Create clients for new addresses
                            for url in &new_urls {
                                if !old_addresses.contains(&url.address) {
                                    match Client::connect(
                                        url.address.clone(),
                                        url.timeout,
                                        share.framework_share.clone(),
                                    ).await {
                                        Ok(client) => {
                                            share.clients.insert(url.address.clone(), Arc::new(client));
                                        }
                                        Err(e) => warn!("connect to {} fail: {}", url.address, e),
                                    }
                                }
                            }

                            // Remove clients for disappeared addresses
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
                None => {
                    break;
                }
            };
        }
    })
}


#[derive(Debug)]
pub enum ProtocolEvent {
    Resp(Response),
    SendResult(Request, Option<std::io::Error>),
    ConnectionRemoteClosed(String, String),
    ServiceUrlCheck(String, Vec<Arc<Url>>),
}
