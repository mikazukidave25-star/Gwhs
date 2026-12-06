//! Status "Playing" untuk beberapa token (port dari rpc.js).
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::common::*;
use crate::ws::{Msg, Ws};

pub fn start(tokens: Vec<String>) {
    println!("[RPC] Total token untuk status: {}", tokens.len());
    for (i, token) in tokens.into_iter().enumerate() {
        thread::spawn(move || {
            thread::sleep(Duration::from_secs(i as u64 * 5));
            worker(i + 1, token);
        });
    }
}

fn activity() -> Value {
    json!({
        "name": "Grand Theft Auto VI",
        "type": 0,
        "application_id": "1445160676522856458",
        "platform": "xbox",
        "timestamps": { "start": 1769299200000u64 }
    })
}

fn worker(idx: usize, token: String) {
    loop {
        let ws = match Ws::connect(GATEWAY_HOST, 443, GATEWAY_PATH) {
            Ok(w) => Arc::new(w),
            Err(_) => {
                println!("[RPC] Token {} mengalami error koneksi.", idx);
                thread::sleep(Duration::from_secs(15));
                continue;
            }
        };
        let mut seq: Option<i64> = None;
        let mut hb_interval = 41.25f64;
        let mut last_hb = Instant::now();
        while !ws.is_closed() {
            if last_hb.elapsed().as_secs_f64() > hb_interval {
                ws.send_json(&json!({"op": 1, "d": seq}));
                last_hb = Instant::now();
            }
            let v = match ws.recv(Duration::from_millis(500)) {
                Some(Msg::Json(v)) => v,
                Some(Msg::Close(code, _)) => {
                    if code == 4004 {
                        println!("[RPC] Token ke-{} invalid / gagal login", idx);
                        return;
                    }
                    break;
                }
                _ => continue,
            };
            if let Some(s) = v["s"].as_i64() {
                seq = Some(s);
            }
            match v["op"].as_i64().unwrap_or(-1) {
                10 => {
                    hb_interval = v["d"]["heartbeat_interval"].as_f64().unwrap_or(41250.0) / 1000.0;
                    last_hb = Instant::now();
                    ws.send_json(&json!({"op": 1, "d": seq}));
                    ws.send_json(&json!({"op": 2, "d": {
                        "token": token,
                        "capabilities": 16381,
                        "properties": local_props(),
                        "presence": {
                            "status": "online", "since": 0,
                            "activities": [activity()], "afk": false
                        }
                    }}));
                }
                1 => {
                    ws.send_json(&json!({"op": 1, "d": seq}));
                    last_hb = Instant::now();
                }
                0 => {
                    if v["t"].as_str() == Some("READY") {
                        let name = v["d"]["user"]["username"].as_str().unwrap_or("?");
                        println!("[RPC] Status aktif untuk: {}", name);
                    }
                }
                7 | 9 => break,
                _ => {}
            }
        }
        ws.close();
        thread::sleep(Duration::from_secs(10));
    }
}
