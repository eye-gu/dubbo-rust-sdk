use std::io::Error;
use std::sync::Arc;

use dashmap::{DashMap, DashSet};
use tokio::sync::mpsc::Receiver;
use tokio::sync::oneshot::error::RecvError;
use tokio::task::JoinHandle;

use crate::dubbo::client::Client;
use crate::dubbo::frame::{Request, Response};
use crate::dubbo::framework::FrameworkShare;
use crate::dubbo::protocol::ProtocolEvent::{ConnectionRemoteClosed, ConnectionRemoteClosing, Resp, SendResult, ServiceUrlCheck, UrlCheck};
use crate::dubbo::url::Url;

pub struct DubboProtocol {
    share: Arc<ProtocolShare>,
    event_handle: JoinHandle<()>,
}

pub struct ProtocolShare {
    framework_share:Arc<FrameworkShare>,
    closing_clients: DashSet<String>,
    // remote address -> client
    clients: DashMap<String, Client>,
    pub service_url_map: DashMap<String, Vec<Arc<Url>>>,
    pub request_id_map:DashMap<i64, tokio::sync::oneshot::Sender<Response>>,
}


impl DubboProtocol {

    pub fn new(protocol_receiver:Receiver<ProtocolEvent>, framework_share:Arc<FrameworkShare>) -> DubboProtocol {

        let share = Arc::new(ProtocolShare {
            framework_share,
            closing_clients: DashSet::with_capacity(4),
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

    // pub async fn send(&self, interface:&InterfaceConfig, req: Arc<String>) -> Result<String, String> {
    //     let urls_option = self.share.service_url_map.get(&interface.service.service_unique_name);
    //     match urls_option {
    //         None => Err(format!("\"not found url:{}\"", interface.service.service_unique_name)),
    //         Some(urls) => {
    //             if urls.len() == 1 {
    //                 self.share.locks.get()
    //             }
    //         }
    //     }
    // }


}



async fn receive_resp(receiver:tokio::sync::oneshot::Receiver<Response>) -> Result<Response, RecvError> {
    receiver.await
}

fn handle_event(share:Arc<ProtocolShare>, mut protocol_receiver:Receiver<ProtocolEvent>) -> JoinHandle<()> {
    return tokio::spawn(async move {
        loop {
            let option = protocol_receiver.recv().await;
            match option {
                Some(event) => {
                    match event {
                        Resp(response) => {
                            let sender = share.request_id_map.remove(&response.request_id);
                            sender.unwrap().1.send(response);
                        },
                        SendResult(_request, _error) => {

                        },
                        ConnectionRemoteClosed(_remote_address, _local_address) => {

                        },
                        ConnectionRemoteClosing(_remote_address, _local_address) => {

                        },
                        UrlCheck(_url) => {

                        },
                        ServiceUrlCheck(service, urls) => {
                            if urls.len() == 0 {
                                share.service_url_map.remove(&service);
                            } else {
                                share.service_url_map.insert(service, urls);
                            }
                        }
                    }
                },
                None => {
                    break;
                }
            };
        }
    });
}


#[derive(Debug)]
pub enum ProtocolEvent {
    Resp(Response),
    SendResult(Request, Option<Error>),
    ConnectionRemoteClosed(String, String),
    ConnectionRemoteClosing(String, String),
    ServiceUrlCheck(String, Vec<Arc<Url>>),
    UrlCheck(Url),
}

pub struct ConnectionConfig {
    pub remote_address:String,
    pub min_timeout:u64,
    pub max_connections:u8,
}