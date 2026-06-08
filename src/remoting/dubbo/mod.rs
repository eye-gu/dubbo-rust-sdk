use std::io;
use std::io::Cursor;
use std::ops::DerefMut;
use std::sync::Arc;
use std::time::Duration;
use bytes::{Buf, Bytes, BytesMut};
use std::time::SystemTime;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::RwLock;
use tokio::task::JoinHandle;

use async_trait::async_trait;
use crate::remoting::{Client, Result};
use crate::remoting::exchange::{Request, Response, request_id};
use crate::common::url::Url;
use crate::error::AppError;
use log::{debug, warn};

// Flag byte layout: bit7=request, bit6=twoway, bit5=event, bit0-4=serialization(fastjson=6)
const MAGIC: u16 = 0xdabb;
const MAGIC_HIGH: u8 = 0xda;
const MAGIC_LOW: u8 = 0xbb;
const REQ_TWO_WAY_FASTJSON: u16 = 50688;
const REQ_TWO_WAY_EVENT_FASTJSON: u16 = 58880;
const LINE_BREAK: u8 = 10;
const EVENT_BODY: &[u8] = b"\"N\"\n";

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub enum ClientEvent {
    Req(Request),
}

#[derive(Debug)]
pub enum ProtocolEvent {
    Resp(Response),
    SendResult(Request, Option<std::io::Error>),
    ConnectionRemoteClosed(String, String),
    ServiceUrlCheck(String, Vec<Url>),
}

pub struct DubboClient {
    share: Arc<Share>,
    _resp_handle: JoinHandle<()>,
    _event_handle: JoinHandle<()>,
}

struct Share {
    remote_address: String,
    read_timeout: u64,
    local_address: String,
    last_read_time: RwLock<i64>,
    event_sender: Sender<ClientEvent>,
    protocol_sender: tokio::sync::mpsc::Sender<ProtocolEvent>,
}

impl DubboClient {
    pub async fn connect(
        remote_address: String,
        read_timeout: u64,
        protocol_sender: tokio::sync::mpsc::Sender<ProtocolEvent>,
    ) -> Result<DubboClient> {
        let socket = TcpStream::connect(&remote_address).await?;
        let local_address = socket.local_addr()?.to_string();
        let (reader, writer) = socket.into_split();

        let (event_sender, event_receiver) = tokio::sync::mpsc::channel(32);

        let share = Arc::new(Share {
            remote_address,
            local_address,
            last_read_time: RwLock::new(now_millis()),
            read_timeout,
            event_sender,
            protocol_sender,
        });

        let event_handle = handle_event(share.clone(), writer, event_receiver);
        let resp_handle = handle_resp(share.clone(), reader);

        Ok(DubboClient {
            share,
            _resp_handle: resp_handle,
            _event_handle: event_handle,
        })
    }
}

#[async_trait]
impl Client for DubboClient {
    async fn send(&self, req: Request) -> Result<()> {
        self.share.event_sender.send(ClientEvent::Req(req)).await
            .map_err(|_| AppError::Custom("channel send failed".to_string()))
    }

    fn close(&self) {
        self._event_handle.abort();
        self._resp_handle.abort();
    }

    fn is_available(&self) -> bool {
        true
    }
}

impl Drop for DubboClient {
    fn drop(&mut self) {
        self.close();
    }
}

fn handle_event(
    share: Arc<Share>,
    writer: OwnedWriteHalf,
    mut event_receiver: Receiver<ClientEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut stream = BufWriter::new(writer);
        loop {
            let last_read_time = *share.last_read_time.read().await;
            let now = now_millis();
            let elapsed = now - last_read_time;
            let read_timeout = share.read_timeout as i64;

            if elapsed >= read_timeout {
                if let Err(e) = write_timeout_event(&mut stream).await {
                    warn!("send timeout event fail:{}, closing connection", e);
                    break;
                }
                *share.last_read_time.write().await.deref_mut() = now;
                continue;
            }

            let remaining = (read_timeout - elapsed) as u64;

            tokio::select! {
                event = event_receiver.recv() => {
                    match event {
                        Some(ClientEvent::Req(request)) => {
                            let write_result = write(&mut stream, &request).await;
                            let write_result_send = match write_result {
                                Ok(_) => share.protocol_sender.send(ProtocolEvent::SendResult(request, None)).await,
                                Err(e) => share.protocol_sender.send(ProtocolEvent::SendResult(request, Some(e))).await,
                            };
                            if let Err(e) = write_result_send {
                                warn!("send write result fail:{}", e);
                            }
                        }
                        None => break,
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(remaining)) => {
                    let now = now_millis();
                    if let Err(e) = write_timeout_event(&mut stream).await {
                        warn!("send timeout event fail:{}, closing connection", e);
                        break;
                    }
                    *share.last_read_time.write().await.deref_mut() = now;
                }
            }
        }
    })
}

async fn write_timeout_event(stream: &mut BufWriter<OwnedWriteHalf>) -> io::Result<()> {
    debug!("heartbeat: sending event to server");
    stream.write_u16(MAGIC).await?;
    stream.write_u16(REQ_TWO_WAY_EVENT_FASTJSON).await?;
    stream.write_i64(request_id()).await?;
    stream.write_i32(EVENT_BODY.len() as i32).await?;
    stream.write_all(EVENT_BODY).await?;
    stream.flush().await
}

fn append_json_string(buf: &mut Vec<u8>, s: &str) {
    buf.push(b'"');
    buf.extend_from_slice(s.as_bytes());
    buf.push(b'"');
    buf.push(LINE_BREAK);
}

async fn write(stream: &mut BufWriter<OwnedWriteHalf>, request: &Request) -> io::Result<()> {
    let mut body = Vec::with_capacity(512);
    append_json_string(&mut body, &request.dubbo_protocol_version);
    append_json_string(&mut body, &request.service_name);
    append_json_string(&mut body, &request.service_version);
    append_json_string(&mut body, &request.method_name);
    append_json_string(&mut body, &request.method_parameter_types);
    body.extend_from_slice(request.json.as_bytes());
    body.push(LINE_BREAK);
    body.extend_from_slice(request.attachments.as_bytes());
    body.push(LINE_BREAK);

    stream.write_u16(MAGIC).await?;
    stream.write_u16(REQ_TWO_WAY_FASTJSON).await?;
    stream.write_i64(request.request_id).await?;
    stream.write_i32(body.len() as i32).await?;
    stream.write_all(&body).await?;
    stream.flush().await
}

fn handle_resp(share: Arc<Share>, mut read: OwnedReadHalf) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buffer = BytesMut::with_capacity(64 * 1024);
        loop {
            let n = match read.read_buf(&mut buffer).await {
                Ok(n) => n,
                Err(e) => {
                    warn!("read error, local:{}, remote:{}, err:{}", share.local_address, share.remote_address, e);
                    break;
                }
            };
            debug!("handle_resp: read {} bytes from {}", n, share.remote_address);
            if n == 0 {
                if buffer.is_empty() {
                    debug!("conn close, local:{}, remote:{}", share.local_address, share.remote_address);
                } else {
                    warn!("connection reset by peer, local:{}, remote:{}", share.local_address, share.remote_address);
                    while let Some(resp) = parse_resp(&mut buffer) {
                        if let Err(e) = share.protocol_sender.send(resp).await {
                            warn!("resp send fail:{}", e);
                        }
                    }
                }
                break;
            }
            while let Some(resp) = parse_resp(&mut buffer) {
                *share.last_read_time.write().await.deref_mut() = now_millis();
                if let Err(e) = share.protocol_sender.send(resp).await {
                    warn!("resp send fail:{}", e);
                }
            }
        }
        if let Err(e) = share.protocol_sender.send(ProtocolEvent::ConnectionRemoteClosed(share.remote_address.clone(), share.local_address.clone())).await {
            warn!("resp send fail:{}", e);
        }
    })
}

const RESPONSE_WITH_EXCEPTION: u8 = 0;
const RESPONSE_VALUE: u8 = 1;
const RESPONSE_NULL_VALUE: u8 = 2;
const RESPONSE_WITH_EXCEPTION_WITH_ATTACHMENTS: u8 = 3;
const RESPONSE_VALUE_WITH_ATTACHMENTS: u8 = 4;
const RESPONSE_NULL_VALUE_WITH_ATTACHMENTS: u8 = 5;

fn parse_resp(buffer: &mut BytesMut) -> Option<ProtocolEvent> {
    loop {
        if buffer.len() < 16 {
            return None;
        }
        if buffer[0] != MAGIC_HIGH || buffer[1] != MAGIC_LOW {
            match find_magic(buffer) {
                None => {
                    let keep = if !buffer.is_empty() && *buffer.last().unwrap() == MAGIC_HIGH { 1 } else { 0 };
                    let discard = buffer.len() - keep;
                    buffer.advance(discard);
                    return None;
                }
                Some(pos) => {
                    buffer.advance(pos);
                }
            }
        }
        let (flag, status, req_id, len, total_len) = {
            let mut buf = Cursor::new(&buffer[2..]);
            let flag = buf.get_u8();
            let status = buf.get_u8();
            let req_id = buf.get_i64();
            let len = buf.get_i32() as usize;
            (flag, status, req_id, len, 16 + len)
        };
        if buffer.len() < total_len {
            return None;
        }
        if flag & 0x80 != 0 {
            buffer.advance(total_len);
            continue;
        }
        buffer.advance(16);
        let body = buffer.split_to(len).freeze();
        return parse_resp_body(body, status, req_id);
    }
}

fn parse_resp_body(body: Bytes, status: u8, req_id: i64) -> Option<ProtocolEvent> {
    if body.is_empty() {
        return None;
    }
    let return_value_type = body[0] - b'0';
    let rest = if body.len() > 1 && body[1] == LINE_BREAK { body.slice(2..) } else { body.slice(1..) };
    match return_value_type {
        RESPONSE_NULL_VALUE => Some(ProtocolEvent::Resp(Response { status, request_id: req_id, json: None, attachments: None, err: None })),
        RESPONSE_VALUE => {
            let value = trim_line_break(rest);
            Some(ProtocolEvent::Resp(Response { status, request_id: req_id, json: Some(value), attachments: None, err: None }))
        }
        RESPONSE_WITH_EXCEPTION => {
            let err = trim_line_break(rest);
            Some(ProtocolEvent::Resp(Response { status, request_id: req_id, json: None, attachments: None, err: Some(err) }))
        }
        RESPONSE_NULL_VALUE_WITH_ATTACHMENTS => {
            let attachments = split_two_parts(rest).1;
            Some(ProtocolEvent::Resp(Response { status, request_id: req_id, json: None, attachments: Some(attachments), err: None }))
        }
        RESPONSE_VALUE_WITH_ATTACHMENTS => {
            let (value, attachments) = split_two_parts(rest);
            Some(ProtocolEvent::Resp(Response { status, request_id: req_id, json: Some(value), attachments: Some(attachments), err: None }))
        }
        RESPONSE_WITH_EXCEPTION_WITH_ATTACHMENTS => {
            let (err, attachments) = split_two_parts(rest);
            Some(ProtocolEvent::Resp(Response { status, request_id: req_id, json: None, attachments: Some(attachments), err: Some(err) }))
        }
        _ => None,
    }
}

fn find_magic(buf: &BytesMut) -> Option<usize> {
    let data = &buf[..];
    if data.len() < 2 {
        return None;
    }
    for i in 0..data.len() - 1 {
        if data[i] == MAGIC_HIGH && data[i + 1] == MAGIC_LOW {
            return Some(i);
        }
    }
    None
}

fn trim_line_break(data: Bytes) -> Bytes {
    if data.last() == Some(&LINE_BREAK) {
        data.slice(..data.len() - 1)
    } else {
        data
    }
}

fn split_two_parts(data: Bytes) -> (Bytes, Bytes) {
    let data = if data.last() == Some(&LINE_BREAK) {
        data.slice(..data.len() - 1)
    } else {
        data
    };
    if let Some(pos) = data.iter().position(|&b| b == LINE_BREAK) {
        (data.slice(..pos), data.slice(pos + 1..))
    } else {
        (data, Bytes::new())
    }
}
