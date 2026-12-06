//! Pembungkus WebSocket sinkron (tungstenite) yang bisa dipakai dari banyak thread.
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use serde_json::Value;
use tungstenite::client::IntoClientRequest;
use tungstenite::http::HeaderValue;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Error as WsError, Message, WebSocket};

use crate::common::USER_AGENT;

pub enum Msg {
    Json(Value),
    Binary(Vec<u8>),
    Close(u16, String),
}

pub struct Ws {
    inner: Mutex<WebSocket<MaybeTlsStream<TcpStream>>>,
    closed: AtomicBool,
}

fn set_read_timeout(ws: &mut WebSocket<MaybeTlsStream<TcpStream>>, d: Option<Duration>) {
    match ws.get_mut() {
        MaybeTlsStream::Plain(s) => {
            let _ = s.set_read_timeout(d);
        }
        MaybeTlsStream::Rustls(s) => {
            let _ = s.sock.set_read_timeout(d);
        }
        _ => {}
    }
}

impl Ws {
    pub fn connect(host: &str, port: u16, path: &str) -> Result<Ws, String> {
        let url = format!("wss://{}:{}{}", host, port, path);
        let mut req = url
            .as_str()
            .into_client_request()
            .map_err(|e| e.to_string())?;
        req.headers_mut()
            .insert("User-Agent", HeaderValue::from_static(USER_AGENT));
        let (mut ws, _resp) = tungstenite::connect(req).map_err(|e| e.to_string())?;
        set_read_timeout(&mut ws, Some(Duration::from_secs(1)));
        Ok(Ws {
            inner: Mutex::new(ws),
            closed: AtomicBool::new(false),
        })
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Baca satu pesan. None = tidak ada pesan dalam `timeout` (atau ping/pong).
    pub fn recv(&self, timeout: Duration) -> Option<Msg> {
        if self.is_closed() {
            return None;
        }
        let mut ws = self.inner.lock().unwrap();
        set_read_timeout(&mut ws, Some(timeout));
        match ws.read() {
            Ok(Message::Text(t)) => serde_json::from_str::<Value>(t.as_str()).ok().map(Msg::Json),
            Ok(Message::Binary(b)) => Some(Msg::Binary(b.to_vec())),
            Ok(Message::Close(frame)) => {
                self.closed.store(true, Ordering::SeqCst);
                let (code, reason) = match frame {
                    Some(f) => (u16::from(f.code), f.reason.to_string()),
                    None => (0, String::new()),
                };
                Some(Msg::Close(code, reason))
            }
            Ok(_) => None,
            Err(WsError::Io(ref e))
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut =>
            {
                None
            }
            Err(_) => {
                self.closed.store(true, Ordering::SeqCst);
                Some(Msg::Close(0, "connection error".into()))
            }
        }
    }

    pub fn send_text(&self, s: String) -> bool {
        if self.is_closed() {
            return false;
        }
        let mut ws = self.inner.lock().unwrap();
        match ws.send(Message::text(s)) {
            Ok(_) => true,
            Err(_) => {
                self.closed.store(true, Ordering::SeqCst);
                false
            }
        }
    }

    pub fn send_json(&self, v: &Value) -> bool {
        self.send_text(v.to_string())
    }

    pub fn send_binary(&self, data: Vec<u8>) -> bool {
        if self.is_closed() {
            return false;
        }
        let mut ws = self.inner.lock().unwrap();
        match ws.send(Message::binary(data)) {
            Ok(_) => true,
            Err(_) => {
                self.closed.store(true, Ordering::SeqCst);
                false
            }
        }
    }

    pub fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        if let Ok(mut ws) = self.inner.lock() {
            let _ = ws.close(None);
            let _ = ws.flush();
        }
    }
}
