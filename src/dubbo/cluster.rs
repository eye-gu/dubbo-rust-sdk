// use std::collections::{HashMap, HashSet};
// use std::sync::Arc;
// use dashmap::{DashMap, DashSet};
// use tokio::sync::mpsc::Receiver;
// use tokio::task::JoinHandle;
// use crate::dubbo::cluster::ClusterEvent::{ServiceRemove, ServiceUrlCheck};
// use crate::dubbo::framework::FrameworkShare;
// use crate::dubbo::url::Url;
//
// pub struct Cluster {
//     share: Arc<ClusterShare>,
//     event_handle: JoinHandle<()>,
// }
//
// pub struct ClusterShare {
//     framework_share: Arc<FrameworkShare>,
//     pub service_url_map: DashMap<String, Vec<Arc<Url>>>,
// }
//
// impl Cluster {
//     pub fn new(cluster_receiver:Receiver<ClusterEvent>, framework_share: Arc<FrameworkShare>) -> Cluster {
//         let share = Arc::new(ClusterShare {
//             framework_share,
//             service_url_map: DashMap::new(),
//         });
//
//         let event_handle = handle_event(share.clone(), cluster_receiver);
//
//         Cluster {
//             share,
//             event_handle,
//         }
//     }
//
//     pub fn select(&self, service:&str) -> Option<Arc<Url>> {
//         return self.share.service_url_map.get(service).map(|urls|{
//             if urls.len() == 1 {
//                 return urls.get(0).unwrap().clone();
//             } else {
//                 // todo
//                 return urls.get(0).unwrap().clone();
//             }
//         });
//     }
// }
//
// impl Drop for Cluster {
//     fn drop(&mut self) {
//         self.event_handle.abort();
//     }
// }
//
//
// fn handle_event(share: Arc<ClusterShare>, mut receiver:Receiver<ClusterEvent>) -> JoinHandle<()> {
//     return tokio::spawn(async move {
//         loop {
//             let option = receiver.recv().await;
//             match option {
//                 None => {
//                     break
//                 },
//                 Some(event) => {
//                     match_event(share.clone(), event);
//                 },
//             };
//         }
//         println!("cluster handle event task closed");
//     });
// }
//
// fn match_event(share: Arc<ClusterShare>, event: ClusterEvent) {
//     match event {
//         ServiceRemove(service) => {
//             share.service_url_map.remove(&service);
//         },
//         ServiceUrlCheck(service, urls) => {
//             if urls.len() == 0 {
//                 share.service_url_map.remove(&service);
//             } else {
//                 share.service_url_map.insert(service, urls);
//             }
//         }
//     };
// }
//
// pub enum ClusterEvent {
//     ServiceRemove(String),
//     ServiceUrlCheck(String, Vec<Arc<Url>>),
// }