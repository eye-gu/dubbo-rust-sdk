use std::io;
use std::io::Cursor;
use std::ops::DerefMut;
use std::sync::Arc;
use std::time::Duration;
use bytes::{Buf, BytesMut};
use chrono::Utc;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::mpsc::error::SendError;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use crate::dubbo::protocol::ProtocolEvent;
use crate::dubbo::client::ClientEvent::{CheckTimeout, Req};
use crate::dubbo::frame::{Request, request_id, Response};
use crate::dubbo::framework::FrameworkShare;
use crate::Result;


const MAGIC: u16 = 0xdabb;
const MAGIC_HIGH: u8 = 0xda;
const MAGIC_LOW: u8 = 0xbb;
const REQ_TWO_WAY_FASTJSON: u16 = 50688;
const REQ_TWO_WAY_EVENT_FASTJSON:u16=58880;
const LINE_BREAK:u8 = 10;
const EVENT:[u8;9] = [0x00, 0x00, 0x00, 0x05, 0x6e, 0x75, 0x6c, 0x6c, 0x0a];


pub struct Client {
    share: Arc<Share>,
    resp_handle: JoinHandle<()>,
    event_handle: JoinHandle<()>,
}

struct Share {
    remote_address: String,
    read_timeout: u64,
    local_address: String,
    last_read_time: RwLock<i64>,
    event_sender: Sender<ClientEvent>,
    framework_share:Arc<FrameworkShare>,
}

impl Client {

    pub async fn connect(remote_address:String, read_timeout: u64, framework_share:Arc<FrameworkShare>) -> Result<Client> {
        let socket = TcpStream::connect(&remote_address).await?;
        let local_address = socket.local_addr()?.to_string();
        let (reader, writer) = socket.into_split();

        let (event_sender, event_receiver) = tokio::sync::mpsc::channel(32);

        let share =  Arc::new(Share {
            remote_address,
            local_address,
            last_read_time : RwLock::new(Utc::now().timestamp_millis()),
            read_timeout,
            event_sender,
            framework_share,
        });

        let event_handle = handle_event(share.clone(), writer, event_receiver);
        let resp_handle = handle_resp(share.clone(), reader);
        time_out(share.clone(), read_timeout);

        Ok(Client {
            share,
            resp_handle,
            event_handle,
        })
    }

    pub async fn write(&self, req:Request) -> Result<()> {
        let sr = self.share.event_sender.send(ClientEvent::Req(req)).await;
        match sr {
            Ok(_) => Ok(()),
            Err(e) => match e.0 {
                Req(request) => Err(SendError(request))?,
                _ => panic!("not reached")
            }
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.event_handle.abort();
        self.resp_handle.abort();
    }
}

fn time_out(share: Arc<Share>, delay:u64,) {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        if share.event_sender.is_closed() {
            println!("sender is closed, may be tcp stream is close");
            return;
        }
        share.event_sender.send(CheckTimeout).await.expect("check timeout send fail");
        return;
    });
}


fn handle_event(share:Arc<Share>, writer:OwnedWriteHalf, mut event_receiver:Receiver<ClientEvent>) -> JoinHandle<()> {
    return tokio::spawn(async move {
        let mut stream = BufWriter::new(writer);
        loop {
            let event: Option<ClientEvent> = event_receiver.recv().await;
            match event {
                Some(event) => {
                    match event {
                        Req(request) => {
                            let write_result = write(&mut stream, &request).await;
                            let write_result_send = match write_result {
                                Ok(_) => share.framework_share.protocol_sender.send(ProtocolEvent::SendResult(request, None)).await,
                                Err(e) => share.framework_share.protocol_sender.send(ProtocolEvent::SendResult(request, Some(e))).await,
                            };
                            if let Err(e) = write_result_send {
                                println!("send write result fail:{}", e);
                            }
                        }
                        CheckTimeout => {
                            let last_read_time = *share.last_read_time.read().await;
                            let mut next_delay = last_read_time - Utc::now().timestamp_millis() + share.read_timeout as i64;

                            println!("check read timeout:{},{},{}", last_read_time, Utc::now().timestamp_millis(), next_delay);

                            if next_delay <= 0 {
                                if let Err(e) = write_timeout_event(&mut stream).await {
                                    println!("send timeout event fail:{}", e);
                                }
                                next_delay = share.read_timeout as i64;
                            }
                            time_out(share.clone(), next_delay as u64);
                        }
                    }
                },
                None => {
                    break;
                },
            }
        }
    });
}

async fn write_timeout_event(stream:&mut BufWriter<OwnedWriteHalf>) -> io::Result<()> {
    stream.write_u16(MAGIC).await?;
    stream.write_u16(REQ_TWO_WAY_EVENT_FASTJSON).await?;
    stream.write_i64(request_id()).await?;
    stream.write_all(&EVENT).await?;
    return stream.flush().await;
}

async fn write(stream:&mut BufWriter<OwnedWriteHalf>, request:&Request) -> io::Result<()> {
    stream.write_u16(MAGIC).await?;
    stream.write_u16(REQ_TWO_WAY_FASTJSON).await?;
    stream.write_i64(request.request_id).await?;

    let len:usize = 7 +
        request.dubbo_protocol_version.as_bytes().len() +
        request.service_name.as_bytes().len() +
        request.service_version.as_bytes().len() +
        request.method_name.as_bytes().len() +
        request.method_parameter_types.as_bytes().len() +
        request.json.as_bytes().len() +
        request.attachments.as_bytes().len();
    stream.write_i32(len as i32).await?;
    stream.write_all(request.dubbo_protocol_version.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    stream.write(request.service_name.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    stream.write(request.service_version.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    stream.write(request.method_name.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    stream.write(request.method_parameter_types.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    stream.write(request.json.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    stream.write(request.attachments.as_bytes()).await?;
    stream.write_u8(LINE_BREAK).await?;
    return stream.flush().await;
}

fn handle_resp(share:Arc<Share>, mut read:OwnedReadHalf) -> JoinHandle<()> {
    return tokio::spawn(async move {
        let mut buffer = BytesMut::with_capacity(64 * 1024);

        loop {
            if 0 == read.read_buf(&mut buffer).await.unwrap() {
                if buffer.is_empty() {
                    println!("conn close, local:{}, remote:{}", share.local_address, share.remote_address);
                } else {
                    println!("connection reset by peer, local:{}, remote:{}", share.local_address, share.remote_address);
                    while let Some(resp) = parse_resp(&mut buffer, share.clone()) {
                        if let Err(e) = share.framework_share.protocol_sender.send(resp).await {
                            println!("resp send fail:{}", e);
                        }
                    }
                }
                break;
            }

            while let Some(resp) = parse_resp(&mut buffer, share.clone()) {
                *share.last_read_time.write().await.deref_mut() = Utc::now().timestamp_millis();
                if let Err(e) = share.framework_share.protocol_sender.send(resp).await {
                    println!("resp send fail:{}", e);
                }
            }
        }
        if let Err(e) = share.framework_share.protocol_sender.send(ProtocolEvent::ConnectionRemoteClosed(share.remote_address.clone(), share.local_address.clone())).await {
            println!("resp send fail:{}", e);
        }
    });
}


fn parse_resp(buffer:&mut BytesMut, share:Arc<Share>) -> Option<ProtocolEvent> {
    let mut buf = Cursor::new(&buffer[..]);
    if buf.get_ref().len() < 16 {
        return None;
    }
    if buf.get_u8() != MAGIC_HIGH && buf.get_u8() != MAGIC_LOW {
        for i in 1..buf.get_ref().len()-1 {
            if buf.get_ref()[i] == MAGIC_HIGH && buf.get_ref()[i+1] == MAGIC_LOW {
                buffer.advance(i);
                return parse_resp(buffer, share);
            }
        }
        buffer.advance(buf.get_ref().len()-1);
        return parse_resp(buffer, share);
    }
    let header3 = buf.get_u8();
    let status = buf.get_u8();
    let request_id = buf.get_i64();
    let len = buf.get_i32() as usize;
    let total_len = len + 16;
    if buf.get_ref().len() < total_len {
        return None;
    }

    if header3 == 0xa2 {
        if len == 2 && buf.get_u16() == 0x0152 {
            println!("remote close");
            buffer.advance(total_len);
            return Some(ProtocolEvent::ConnectionRemoteClosing(share.remote_address.clone(), share.local_address.clone()));
        } else {
            buffer.advance(2);
            return parse_resp(buffer, share);
        }
    }

    if header3 != 0x06 {
        buffer.advance(2);
        return parse_resp(buffer, share);
    }

    let return_value_type = buf.get_u8();
    if return_value_type == 0x35 {
        let r =  Some(ProtocolEvent::Resp(Response{
            status,
            request_id,
            json: None,
            attachments: Some(std::string::String::from_utf8(buf.get_ref()[18..total_len-1].to_vec()).unwrap()),
            err: None,
        }));
        buffer.advance(total_len);
        return r;
    } else if return_value_type == 0x34 {
        for i in 18..total_len {
            if buf.get_ref()[i] == LINE_BREAK {
                let resp = Response{
                    status,
                    request_id,
                    json: Some(std::string::String::from_utf8(buf.get_ref()[18..i].to_vec()).unwrap()),
                    attachments: Some(std::string::String::from_utf8(buf.get_ref()[i+1..total_len-1].to_vec()).unwrap()),
                    err: None,
                };
                buffer.advance(total_len);
                return Some(ProtocolEvent::Resp(resp));
            }
        }
        buffer.advance(2);
        return parse_resp(buffer, share);
    }  else if return_value_type == 0x33 {
        for i in 18..total_len {
            if buf.get_ref()[i] == LINE_BREAK {
                let resp = Response{
                    status,
                    request_id,
                    json: None,
                    attachments: Some(std::string::String::from_utf8(buf.get_ref()[i+1..total_len-1].to_vec()).unwrap()),
                    err: Some(std::string::String::from_utf8(buf.get_ref()[18..i].to_vec()).unwrap()),
                };
                buffer.advance(total_len);
                return Some(ProtocolEvent::Resp(resp));
            }
        }
        buffer.advance(2);
        return parse_resp(buffer, share);
    } else {
        buffer.advance(2);
        return parse_resp(buffer, share);
    }
}

#[derive(Debug)]
pub enum ClientEvent {
    Req(Request),
    CheckTimeout,
}