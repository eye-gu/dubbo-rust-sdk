use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};



#[derive(Debug)]
pub struct Response {
    pub status: u8,
    pub request_id: i64,
    pub json: Option<String>,
    pub attachments: Option<String>,
    pub err: Option<String>,
}


static REQUEST_ID: AtomicI64 = AtomicI64::new(0);


pub fn request_id() -> i64 {
    REQUEST_ID.fetch_add(1, Ordering::AcqRel)
}

#[derive(Debug)]
pub struct Request {
    pub request_id: i64,
    pub dubbo_protocol_version: Arc<String>,
    pub service_name: Arc<String>,
    pub service_version: Arc<String>,
    pub method_name: Arc<String>,
    pub method_parameter_types: Arc<String>,
    pub json: Arc<String>,
    pub attachments: Arc<String>,
}

impl Request {
    pub(crate) fn new(dubbo_protocol_version: Arc<String>,
                      service_name: Arc<String>,
                      service_version: Arc<String>,
                      method_name: Arc<String>,
                      method_parameter_types: Arc<String>,
                      json: Arc<String>,
                      attachments: Arc<String>) -> Request {
        Request {
            request_id: request_id(),
            dubbo_protocol_version,
            service_name,
            service_version,
            method_name,
            method_parameter_types,
            json,
            attachments,
        }
    }
}