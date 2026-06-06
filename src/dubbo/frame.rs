use std::sync::atomic::{AtomicI64, Ordering};
use bytes::Bytes;


#[derive(Debug)]
pub struct Response {
    pub status: u8,
    pub request_id: i64,
    pub json: Option<Bytes>,
    pub attachments: Option<Bytes>,
    pub err: Option<Bytes>,
}


static REQUEST_ID: AtomicI64 = AtomicI64::new(0);


pub fn request_id() -> i64 {
    REQUEST_ID.fetch_add(1, Ordering::AcqRel)
}

#[derive(Debug)]
pub struct Request {
    pub request_id: i64,
    pub dubbo_protocol_version: String,
    pub service_name: String,
    pub service_version: String,
    pub method_name: String,
    pub method_parameter_types: String,
    pub json: String,
    pub attachments: String,
    pub service_unique_name: String,
}

impl Request {
    pub(crate) fn new(dubbo_protocol_version: String,
                      service_name: String,
                      service_version: String,
                      method_name: String,
                      method_parameter_types: String,
                      json: String,
                      attachments: String,
                      service_unique_name: String) -> Request {
        Request {
            request_id: request_id(),
            dubbo_protocol_version,
            service_name,
            service_version,
            method_name,
            method_parameter_types,
            json,
            attachments,
            service_unique_name,
        }
    }
}