//! Koneksi voice / stream (WebSocket + UDP + RTP) dan pompa media ffmpeg.
use std::collections::HashSet;
use std::io::Read;
use std::net::UdpSocket;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use rand::Rng;
use serde_json::{json, Value};

use crate::common::*;
use crate::dave::Dave;
use crate::ws::{Msg, Ws};

const OPUS_SILENCE: [u8; 3] = [0xf8, 0xff, 0xfe];

#[derive(Clone, Default)]
pub struct Params {
    pub ssrc: u32,
    pub video_ssrc: u32,
    pub rtx_ssrc: u32,
    pub voice_addr: String,
    pub secret_key: Vec<u8>,
    pub mode: String,
}

pub struct VoiceConn {
    pub host: String,
    pub port: u16,
    pub path: String,
    pub server_id: String,
    pub user_id: String,
    pub session_id: String,
    pub token: String,
    pub label: String,
    pub is_stream: bool,
    pub stream_key: String,
    pub channel_id: String,
    pub viewer: AtomicBool,

    ws: Mutex<Option<Arc<Ws>>>,
    udp: Mutex<Option<Arc<UdpSocket>>>,
    params: Mutex<Params>,
    pub running: AtomicBool,
    nonce: AtomicU32,
    connected_users: Mutex<HashSet<u64>>,
    dave: Mutex<Dave>,
    pump_running: AtomicBool,
    children: Mutex<Vec<Child>>,
    hb_interval: Mutex<f64>,
    pending: Mutex<Vec<Msg>>,
}

fn digits(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_digit())
}

fn find_seq(buf: &[u8], pat: &[u8], from: usize) -> Option<usize> {
    if buf.len() < pat.len() || from > buf.len() - pat.len() {
        return None;
    }
    (from..=buf.len() - pat.len()).find(|&i| &buf[i..i + pat.len()] == pat)
}

/// Pecah byte stream Annex-B menjadi NALU (tanpa start code), meniru parser versi Python.
fn split_annexb(data: &[u8]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf: Vec<u8> = data.to_vec();
    loop {
        let p4 = find_seq(&buf, &[0, 0, 0, 1], 4);
        let p3 = find_seq(&buf, &[0, 0, 1], 3);
        let next = match (p4, p3) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => {
                let sc = if buf.starts_with(&[0, 0, 0, 1]) {
                    4
                } else if buf.starts_with(&[0, 0, 1]) {
                    3
                } else {
                    0
                };
                if buf.len() > sc {
                    out.push(buf[sc..].to_vec());
                }
                break;
            }
        };
        let nal: Vec<u8> = buf.drain(..next).collect();
        let sc = if nal.starts_with(&[0, 0, 0, 1]) { 4 } else { 3 };
        if nal.len() > sc {
            out.push(nal[sc..].to_vec());
        }
    }
    out
}

impl VoiceConn {
    pub fn new(
        endpoint: &str,
        server_id: &str,
        user_id: &str,
        session_id: &str,
        token: &str,
        label: &str,
        is_stream: bool,
        stream_key: &str,
        channel_id: &str,
    ) -> Arc<VoiceConn> {
        let cleaned = endpoint
            .replace("wss://", "")
            .replace("https://", "")
            .trim_end_matches('/')
            .to_string();
        // Endpoint bisa berbentuk "host:port" atau "host:443/<id>" (ada path)
        let (hostport, path) = match cleaned.split_once('/') {
            Some((h, p)) => (h.to_string(), p.to_string()),
            None => (cleaned.clone(), String::new()),
        };
        let (host, port) = match hostport.split_once(':') {
            Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(443)),
            None => (hostport.clone(), 443),
        };
        Arc::new(VoiceConn {
            host,
            port,
            path,
            server_id: server_id.to_string(),
            user_id: user_id.to_string(),
            session_id: session_id.to_string(),
            token: token.to_string(),
            label: label.to_string(),
            is_stream,
            stream_key: stream_key.to_string(),
            channel_id: channel_id.to_string(),
            viewer: AtomicBool::new(false),
            ws: Mutex::new(None),
            udp: Mutex::new(None),
            params: Mutex::new(Params::default()),
            running: AtomicBool::new(false),
            nonce: AtomicU32::new(0),
            connected_users: Mutex::new(HashSet::new()),
            dave: Mutex::new(Dave::new()),
            pump_running: AtomicBool::new(false),
            children: Mutex::new(Vec::new()),
            hb_interval: Mutex::new(13.75),
            pending: Mutex::new(Vec::new()),
        })
    }

    pub fn ws(&self) -> Option<Arc<Ws>> {
        self.ws.lock().unwrap().clone()
    }
    pub fn ws_closed(&self) -> bool {
        match self.ws() {
            Some(w) => w.is_closed(),
            None => true,
        }
    }
    fn udp(&self) -> Option<Arc<UdpSocket>> {
        self.udp.lock().unwrap().clone()
    }
    pub fn params(&self) -> Params {
        self.params.lock().unwrap().clone()
    }
    pub fn send_json(&self, v: Value) -> bool {
        match self.ws() {
            Some(w) => w.send_json(&v),
            None => false,
        }
    }

    // ------------------------------------------------------------ DAVE
    fn dave_init(&self) {
        let uid: u64 = self.user_id.parse().unwrap_or(0);
        let gid: u64 = if self.is_stream && digits(&self.server_id) {
            self.server_id.parse::<u64>().unwrap_or(1).saturating_sub(1)
        } else if digits(&self.channel_id) {
            self.channel_id.parse().unwrap_or(0)
        } else if digits(&self.server_id) {
            self.server_id.parse().unwrap_or(0)
        } else {
            0
        };
        let (pkg, _) = {
            let mut d = self.dave.lock().unwrap();
            let v = d.version;
            (d.init(v, uid, gid), ())
        };
        if let Some(pkg) = pkg {
            if let Some(ws) = self.ws() {
                let mut m = vec![26u8];
                m.extend_from_slice(&pkg);
                ws.send_binary(m);
            }
        }
    }

    pub fn dave_ready(&self) -> bool {
        self.dave.lock().unwrap().ready()
    }

    fn dave_encrypt(&self, video: bool, data: &[u8]) -> Option<Vec<u8>> {
        self.dave.lock().unwrap().encrypt(video, data)
    }

    // ------------------------------------------------------------ handshake
    pub fn connect(self: &Arc<Self>) -> bool {
        let ws_path = if self.path.is_empty() {
            "/?v=7".to_string()
        } else {
            format!("/{}?v=7", self.path)
        };
        let ws = match Ws::connect(&self.host, self.port, &ws_path) {
            Ok(w) => Arc::new(w),
            Err(e) => {
                err(&self.label, &format!("ws connect failed: {}", e));
                return false;
            }
        };
        *self.ws.lock().unwrap() = Some(ws.clone());

        let hello = match self.recv_op(&ws, 8, 10.0) {
            Some(m) => m,
            None => {
                err(&self.label, "no Hello from voice server");
                return false;
            }
        };
        *self.hb_interval.lock().unwrap() =
            hello["d"]["heartbeat_interval"].as_f64().unwrap_or(13750.0) / 1000.0;

        let mut identify = json!({
            "server_id": self.server_id,
            "user_id": self.user_id,
            "session_id": self.session_id,
            "token": self.token,
            "max_dave_protocol_version": 1
        });
        if self.is_stream {
            if !self.stream_key.is_empty() {
                identify["stream_key"] = json!(self.stream_key);
            }
            identify["video"] = json!(true);
            if !self.viewer.load(Ordering::SeqCst) {
                identify["streams"] = json!([{ "type": "screen", "rid": "100", "quality": 100 }]);
            }
        }
        ws.send_json(&json!({ "op": 0, "d": identify }));

        let ready = match self.recv_op(&ws, 2, 10.0) {
            Some(m) => m,
            None => {
                err(&self.label, "no Ready from voice server");
                return false;
            }
        };
        let d = &ready["d"];
        let ssrc = d["ssrc"].as_u64().unwrap_or(0) as u32;
        let (video_ssrc, rtx_ssrc) = match d["streams"].as_array().and_then(|a| a.first()) {
            Some(st) => {
                let v = st["ssrc"].as_u64().unwrap_or(ssrc as u64 + 1) as u32;
                let r = st["rtx_ssrc"].as_u64().unwrap_or(v as u64 + 1) as u32;
                (v, r)
            }
            None => (ssrc + 1, ssrc + 2),
        };
        let ip = d["ip"].as_str().unwrap_or("").to_string();
        let port = d["port"].as_u64().unwrap_or(0);
        let modes: Vec<String> = d["modes"]
            .as_array()
            .map(|a| a.iter().filter_map(|m| m.as_str().map(|s| s.to_string())).collect())
            .unwrap_or_default();
        let preferred = [
            "aead_aes256_gcm_rtpsize",
            "aead_xchacha20_poly1305_rtpsize",
            "xsalsa20_poly1305_lite",
            "xsalsa20_poly1305",
        ];
        let mut mode = String::new();
        for p in preferred {
            if modes.iter().any(|m| m == p) {
                mode = p.to_string();
                break;
            }
        }
        if mode.is_empty() {
            if let Some(m) = modes.first() {
                mode = m.clone();
            }
        }
        let voice_addr = format!("{}:{}", ip, port);
        {
            let mut p = self.params.lock().unwrap();
            p.ssrc = ssrc;
            p.video_ssrc = video_ssrc;
            p.rtx_ssrc = rtx_ssrc;
            p.voice_addr = voice_addr.clone();
            p.mode = mode.clone();
        }

        let (ext_ip, ext_port) = match self.udp_discovery(ssrc, &voice_addr) {
            Some(x) => x,
            None => {
                warn(&self.label, "UDP discovery failed, using fallback IP");
                ("127.0.0.1".to_string(), rand::thread_rng().gen_range(10000..60000))
            }
        };

        let mut codecs = vec![json!({"name":"opus","type":"audio","priority":1000,"payload_type":120})];
        if self.is_stream {
            codecs.push(json!({"name":"H264","type":"video","priority":1000,"payload_type":101,
                "rtx_payload_type":102,"encode":true,"decode":true}));
            codecs.push(json!({"name":"VP8","type":"video","priority":2000,"payload_type":103,
                "rtx_payload_type":104,"encode":true,"decode":true}));
        }
        ws.send_json(&json!({
            "op": 1,
            "d": {
                "protocol": "udp",
                "data": { "address": ext_ip, "port": ext_port, "mode": mode },
                "codecs": codecs
            }
        }));

        if let Some(m) = self.recv_op(&ws, 4, 10.0) {
            let d = &m["d"];
            let key: Vec<u8> = d["secret_key"]
                .as_array()
                .map(|a| a.iter().filter_map(|x| x.as_u64().map(|n| n as u8)).collect())
                .unwrap_or_default();
            let mode2 = d["mode"].as_str().unwrap_or(&mode).to_string();
            let a_codec = d["audio_codec"].as_str().unwrap_or("opus").to_string();
            let v_codec = d["video_codec"].as_str().unwrap_or("none").to_string();
            let dv = d["dave_protocol_version"].as_u64().unwrap_or(0) as u16;
            {
                let mut p = self.params.lock().unwrap();
                p.secret_key = key;
                p.mode = mode2.clone();
            }
            self.dave.lock().unwrap().version = dv;
            info(&format!("[{}] dave: protocol version dari server = {}", self.label, dv));
            ok(
                &self.label,
                &format!("media route ready (audio={}, video={}, mode={})", a_codec, v_codec, mode2),
            );
            self.dave_init();
        }

        self.running.store(true, Ordering::SeqCst);
        true
    }

    fn recv_op(&self, ws: &Arc<Ws>, target: i64, timeout: f64) -> Option<Value> {
        let deadline = Instant::now() + Duration::from_secs_f64(timeout);
        while Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let wait = remaining.min(Duration::from_secs(2)).max(Duration::from_millis(100));
            match ws.recv(wait) {
                None => {
                    if ws.is_closed() {
                        return None;
                    }
                }
                Some(Msg::Close(code, reason)) => {
                    err(&self.label, &format!("voice server closed: {} ({})", code, reason));
                    return None;
                }
                Some(Msg::Binary(b)) => {
                    // Pesan DAVE (mis. external sender) yang datang saat handshake: simpan, jangan dibuang.
                    self.pending.lock().unwrap().push(Msg::Binary(b));
                }
                Some(Msg::Json(v)) => {
                    let op = v["op"].as_i64().unwrap_or(-1);
                    if op == target {
                        return Some(v);
                    }
                    if op == 3 {
                        self.send_heartbeat();
                    } else if matches!(op, 11 | 13 | 21 | 22 | 24) {
                        self.pending.lock().unwrap().push(Msg::Json(v));
                    }
                }
            }
        }
        None
    }

    fn send_heartbeat(&self) {
        let nonce = now_ms();
        self.send_json(json!({ "op": 3, "d": nonce }));
    }

    fn udp_discovery(&self, ssrc: u32, addr: &str) -> Option<(String, u16)> {
        let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
        sock.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
        let mut packet = [0u8; 74];
        packet[0..2].copy_from_slice(&1u16.to_be_bytes());
        packet[2..4].copy_from_slice(&70u16.to_be_bytes());
        packet[4..8].copy_from_slice(&ssrc.to_be_bytes());
        sock.send_to(&packet, addr).ok()?;
        let mut buf = [0u8; 256];
        let (n, _) = sock.recv_from(&mut buf).ok()?;
        if n < 74 {
            return None;
        }
        let end = buf[8..n].iter().position(|&b| b == 0)? + 8;
        let ip = String::from_utf8(buf[8..end].to_vec()).ok()?;
        let port = u16::from_be_bytes([buf[72], buf[73]]);
        if ip.is_empty() {
            return None;
        }
        *self.udp.lock().unwrap() = Some(Arc::new(sock));
        Some((ip, port))
    }

    // ------------------------------------------------------------ loop pesan
    pub fn start_heartbeat(self: &Arc<Self>) {
        let me = self.clone();
        thread::spawn(move || {
            me.connected_users
                .lock()
                .unwrap()
                .insert(me.user_id.parse().unwrap_or(0));
            // Putar ulang pesan yang tertahan saat handshake
            let pending: Vec<Msg> = std::mem::take(&mut *me.pending.lock().unwrap());
            for m in pending {
                me.handle_msg(m);
            }
            let mut last_hb = Instant::now();
            while me.running.load(Ordering::SeqCst) {
                let ws = match me.ws() {
                    Some(w) if !w.is_closed() => w,
                    _ => break,
                };
                let hb = *me.hb_interval.lock().unwrap();
                if last_hb.elapsed().as_secs_f64() >= hb {
                    me.send_heartbeat();
                    last_hb = Instant::now();
                }
                if let Some(msg) = ws.recv(Duration::from_millis(250)) {
                    if !me.handle_msg(msg) {
                        break;
                    }
                }
            }
        });
    }

    /// false = hentikan loop (koneksi ditutup server)
    fn handle_msg(&self, msg: Msg) -> bool {
        match msg {
            Msg::Close(code, reason) => {
                warn(&self.label, &format!("voice server closed: {} ({})", code, reason));
                false
            }
            Msg::Json(v) => {
                let op = v["op"].as_i64().unwrap_or(-1);
                let d = &v["d"];
                match op {
                    3 => self.send_heartbeat(),
                    11 => {
                        if let Some(a) = d["user_ids"].as_array() {
                            let mut u = self.connected_users.lock().unwrap();
                            for x in a {
                                if let Some(id) = x.as_str().and_then(|s| s.parse::<u64>().ok()) {
                                    u.insert(id);
                                }
                            }
                        }
                        self.connected_users
                            .lock()
                            .unwrap()
                            .insert(self.user_id.parse().unwrap_or(0));
                    }
                    13 => {
                        if let Some(id) = d["user_id"].as_str().and_then(|s| s.parse::<u64>().ok()) {
                            self.connected_users.lock().unwrap().remove(&id);
                        }
                    }
                    21 => {
                        let t_id = d["transition_id"].as_u64();
                        let ver = d["protocol_version"].as_u64().unwrap_or(1) as u16;
                        self.dave.lock().unwrap().version = ver;
                        if !self.dave.lock().unwrap().has_session() {
                            self.dave_init();
                        }
                        if let Some(t) = t_id {
                            if t == 0 {
                                self.dave_init();
                            } else {
                                self.send_json(json!({"op": 23, "d": {"transition_id": t}}));
                            }
                        }
                    }
                    24 => {
                        let ver = d["protocol_version"].as_u64().unwrap_or(1) as u16;
                        self.dave.lock().unwrap().version = ver;
                        // Hanya epoch 1 yang berarti grup MLS baru -> reinit sesi
                        let epoch = d["epoch"].as_u64().unwrap_or(1);
                        if epoch == 1 || !self.dave.lock().unwrap().has_session() {
                            self.dave_init();
                        }
                    }
                    _ => {}
                }
                true
            }
            Msg::Binary(raw) => {
                if raw.is_empty() {
                    return true;
                }
                if !self.dave.lock().unwrap().has_session() {
                    self.dave_init();
                }
                let is_op = |b: u8| (25..=30).contains(&b);
                let (b_op, offset) = if is_op(raw[0]) {
                    (raw[0], 1usize)
                } else if raw.len() >= 3 && is_op(raw[2]) {
                    (raw[2], 3usize)
                } else {
                    return true;
                };
                let body = &raw[offset.min(raw.len())..];
                match b_op {
                    25 => {
                        self.dave.lock().unwrap().set_external_sender(body);
                        info(&format!("[{}] dave: external sender diterima ({} byte)", self.label, body.len()));
                    }
                    27 => {
                        let users = self.connected_users.lock().unwrap().clone();
                        let commit = self.dave.lock().unwrap().process_proposals(body, &users);
                        info(&format!(
                            "[{}] dave: proposals diproses, commit {}",
                            self.label,
                            if commit.is_some() { "dikirim" } else { "TIDAK ADA (gagal?)" }
                        ));
                        if let (Some(c), Some(ws)) = (commit, self.ws()) {
                            let mut m = vec![28u8];
                            m.extend_from_slice(&c);
                            ws.send_binary(m);
                        }
                    }
                    29 | 30 => {
                        let t_id = if body.len() >= 2 {
                            u16::from_be_bytes([body[0], body[1]])
                        } else {
                            0
                        };
                        let payload = if body.len() >= 2 { &body[2..] } else { &body[..0] };
                        let users = self.connected_users.lock().unwrap().clone();
                        let okk = {
                            let mut d = self.dave.lock().unwrap();
                            if b_op == 29 {
                                d.process_commit(payload)
                            } else {
                                d.process_welcome(payload, &users)
                            }
                        };
                        let rdy = self.dave.lock().unwrap().ready();
                        info(&format!(
                            "[{}] dave: {} transisi {} -> {} (grup siap: {})",
                            self.label,
                            if b_op == 29 { "commit" } else { "welcome" },
                            t_id,
                            if okk { "OK" } else { "GAGAL" },
                            rdy
                        ));
                        if !okk {
                            if t_id != 0 {
                                self.send_json(json!({"op": 31, "d": {"transition_id": t_id}}));
                            }
                            self.dave_init();
                        }
                        if t_id != 0 {
                            self.send_json(json!({"op": 23, "d": {"transition_id": t_id}}));
                        }
                    }
                    _ => {}
                }
                true
            }
        }
    }

    pub fn send_speaking(&self, speaking: bool) {
        let ssrc = self.params().ssrc;
        let mask = if self.is_stream {
            if speaking { 2 } else { 0 }
        } else if speaking {
            5
        } else {
            0
        };
        self.send_json(json!({"op": 5, "d": {"speaking": mask, "delay": 0, "ssrc": ssrc}}));
    }

    // ------------------------------------------------------------ enkripsi RTP
    fn cipher(&self) -> Option<Aes256Gcm> {
        let p = self.params();
        if p.secret_key.len() < 32 {
            return None;
        }
        Aes256Gcm::new_from_slice(&p.secret_key[..32]).ok()
    }

    fn seal(&self, cipher: &Aes256Gcm, header: &[u8], plaintext: &[u8]) -> Vec<u8> {
        let cnt = self.nonce.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        let mut n = [0u8; 12];
        n[..4].copy_from_slice(&cnt.to_be_bytes());
        let enc = cipher
            .encrypt(Nonce::from_slice(&n), Payload { msg: plaintext, aad: header })
            .unwrap_or_default();
        let mut pkt = Vec::with_capacity(header.len() + enc.len() + 4);
        pkt.extend_from_slice(header);
        pkt.extend_from_slice(&enc);
        pkt.extend_from_slice(&cnt.to_be_bytes());
        pkt
    }

    fn send_udp(&self, pkt: &[u8]) -> bool {
        let addr = self.params().voice_addr;
        match self.udp() {
            Some(s) => s.send_to(pkt, addr.as_str()).is_ok(),
            None => false,
        }
    }

    fn send_rtcp_sr(&self, cipher: &Aes256Gcm, ssrc: u32, rtp_ts: u32, pkts: u32, bytes: u32) {
        let ntp_now = now_secs() + 2208988800.0;
        let msw = ntp_now as u64 as u32;
        let lsw = ((ntp_now - (msw as f64)) * 4294967296.0) as u64 as u32;
        let mut header = vec![0x80u8, 200, 0, 6];
        header.extend_from_slice(&ssrc.to_be_bytes());
        let mut payload = Vec::with_capacity(20);
        for v in [msw, lsw, rtp_ts, pkts, bytes] {
            payload.extend_from_slice(&v.to_be_bytes());
        }
        let pkt = self.seal(cipher, &header, &payload);
        self.send_udp(&pkt);
    }

    // ------------------------------------------------------------ pompa media
    pub fn start_media_stream(self: &Arc<Self>, video_path: &str) -> bool {
        self.stop_media_stream();
        if !std::path::Path::new(video_path).exists() {
            warn("stream", &format!("video file not found at {}, falling back to silence", video_path));
            return false;
        }
        let size = std::fs::metadata(video_path).map(|m| m.len()).unwrap_or(0);
        if size < 100_000 {
            err(
                "stream",
                &format!("video terlalu kecil ({} byte): file rusak / upload tidak lengkap, stream akan kosong", size),
            );
            return false;
        }
        let p = self.params();
        if p.secret_key.len() < 32 || self.udp().is_none() {
            warn("stream", "encryption key or udp socket missing, falling back to silence");
            return false;
        }
        self.pump_running.store(true, Ordering::SeqCst);

        let v_args: Vec<&str> = vec![
            "-hide_banner", "-loglevel", "error",
            "-stream_loop", "-1", "-i", video_path,
            "-r", "30", "-vf", "scale=848:480",
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
            "-threads", "1",
            "-b:v", "1200k", "-maxrate", "1200k", "-bufsize", "2400k",
            "-g", "30", "-keyint_min", "30", "-sc_threshold", "0",
            "-bf", "0", "-b_strategy", "0", "-flags", "+low_delay",
            "-force_key_frames", "expr:gte(t,n_forced*1)",
            "-profile:v", "baseline", "-level", "3.1",
            "-x264opts", "b-pyramid=0:bframes=0:ref=1:no-scenecut=1:keyint=30:min-keyint=30",
            "-pix_fmt", "yuv420p",
            "-bsf:v", "h264_mp4toannexb,dump_extra=freq=keyframe,h264_metadata=aud=insert",
            "-an", "-f", "h264", "pipe:1",
        ];
        let a_args: Vec<&str> = vec![
            "-hide_banner", "-loglevel", "error",
            "-stream_loop", "-1", "-i", video_path,
            "-vn", "-c:a", "libopus", "-ar", "48000", "-ac", "2", "-b:a", "64k",
            "-frame_duration", "20", "-f", "opus", "pipe:1",
        ];
        let spawn = |args: &[&str]| {
            Command::new("ffmpeg")
                .args(args)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
        };
        let mut vc = match spawn(&v_args) {
            Ok(c) => c,
            Err(e) => {
                err("stream", &format!("failed to start ffmpeg pump: {}", e));
                self.stop_media_stream();
                return false;
            }
        };
        let mut ac = match spawn(&a_args) {
            Ok(c) => c,
            Err(e) => {
                let _ = vc.kill();
                err("stream", &format!("failed to start ffmpeg pump: {}", e));
                self.stop_media_stream();
                return false;
            }
        };
        let v_out = vc.stdout.take();
        let a_out = ac.stdout.take();
        {
            let mut ch = self.children.lock().unwrap();
            ch.push(vc);
            ch.push(ac);
        }
        if let Some(o) = v_out {
            let me = self.clone();
            thread::spawn(move || me.pump_video(o));
        }
        if let Some(o) = a_out {
            let me = self.clone();
            thread::spawn(move || me.pump_audio(o));
        }
        let name = std::path::Path::new(video_path)
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();
        ok("stream", &format!("transmitting real video and audio from {} (loop enabled)", name));
        true
    }

    pub fn media_running(&self) -> bool {
        self.pump_running.load(Ordering::SeqCst)
    }

    pub fn stop_media_stream(&self) {
        self.pump_running.store(false, Ordering::SeqCst);
        let mut ch = self.children.lock().unwrap();
        for c in ch.iter_mut() {
            let _ = c.kill();
            let _ = c.wait();
        }
        ch.clear();
    }

    fn pump_video(self: Arc<Self>, mut out: ChildStdout) {
        let cipher = match self.cipher() {
            Some(c) => c,
            None => return,
        };
        let p = self.params();
        let video_ssrc = if p.video_ssrc != 0 { p.video_ssrc } else { p.ssrc + 1 };
        let mut rng = rand::thread_rng();
        let mut st = VideoState {
            seq: rng.gen_range(0..0x8000u32) as u16,
            ts: rng.gen_range(0..0x8000_0000u32),
            next_time: Instant::now(),
            pkts: 0,
            bytes: 0,
            last_sr: Instant::now(),
            ssrc: video_ssrc,
            last_log: Instant::now(),
            last_pkts: 0,
            frames: 0,
            enc_frames: 0,
        };
        let mut buf: Vec<u8> = Vec::new();
        let mut cur_frame: Vec<Vec<u8>> = Vec::new();
        let mut chunk = [0u8; 4096];
        while self.pump_running.load(Ordering::SeqCst) {
            let n = match out.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            buf.extend_from_slice(&chunk[..n]);
            loop {
                let p4 = find_seq(&buf, &[0, 0, 0, 1], 4);
                let p3 = find_seq(&buf, &[0, 0, 1], 3);
                let next = match (p4, p3) {
                    (Some(a), Some(b)) => a.min(b),
                    (Some(a), None) => a,
                    (None, Some(b)) => b,
                    (None, None) => break,
                };
                let nalu: Vec<u8> = buf.drain(..next).collect();
                let sc = if nalu.starts_with(&[0, 0, 0, 1]) { 4 } else { 3 };
                if nalu.len() <= sc {
                    continue;
                }
                let data = nalu[sc..].to_vec();
                if data[0] & 0x1F == 9 {
                    if !cur_frame.is_empty() {
                        self.send_frame(&cipher, &mut st, std::mem::take(&mut cur_frame));
                    }
                } else {
                    cur_frame.push(data);
                }
            }
        }
        if !cur_frame.is_empty() {
            self.send_frame(&cipher, &mut st, cur_frame);
        }
        if self.pump_running.load(Ordering::SeqCst) {
            warn(&self.label, "ffmpeg (video) berhenti sendiri: file video rusak atau tidak bisa dibaca?");
        }
    }

    fn send_frame(&self, cipher: &Aes256Gcm, st: &mut VideoState, mut nalus: Vec<Vec<u8>>) {
        if nalus.is_empty() || !self.pump_running.load(Ordering::SeqCst) {
            return;
        }
        // Enkripsi DAVE (kalau grup sudah siap)
        let mut annex_b: Vec<u8> = Vec::new();
        for n in &nalus {
            annex_b.extend_from_slice(&[0, 0, 0, 1]);
            annex_b.extend_from_slice(n);
        }
        let mut encrypted = false;
        if let Some(enc) = self.dave_encrypt(true, &annex_b) {
            let parsed = split_annexb(&enc);
            if !parsed.is_empty() {
                nalus = parsed;
                encrypted = true;
            }
        }
        st.frames += 1;
        if encrypted {
            st.enc_frames += 1;
        }

        let total = nalus.len();
        for (n_idx, data) in nalus.iter().enumerate() {
            let is_last_nalu = n_idx == total - 1;
            let hdr = data[0];
            let ntype = hdr & 0x1F;
            if data.len() <= 1100 {
                let marker = if is_last_nalu { 0x80 } else { 0x00 };
                let mut pl = vec![0x51u8, 0, 0, 0];
                pl.extend_from_slice(data);
                self.emit_video(cipher, st, marker, &pl);
            } else {
                let fnri = hdr & 0xE0;
                let fu_ind = fnri | 28;
                let body = &data[1..];
                let csize = 1100usize;
                let chunks = (body.len() + csize - 1) / csize;
                for idx in 0..chunks {
                    let c = &body[idx * csize..((idx + 1) * csize).min(body.len())];
                    let fu_hdr = if idx == 0 {
                        0x80 | ntype
                    } else if idx == chunks - 1 {
                        0x40 | ntype
                    } else {
                        ntype
                    };
                    let is_last_packet = is_last_nalu && idx == chunks - 1;
                    let marker = if is_last_packet { 0x80 } else { 0x00 };
                    let mut pl = vec![0x51u8, 0, 0, 0, fu_ind, fu_hdr];
                    pl.extend_from_slice(c);
                    self.emit_video(cipher, st, marker, &pl);
                }
            }
        }
        st.ts = st.ts.wrapping_add(3000);
        let now = Instant::now();
        if now.duration_since(st.last_sr) >= Duration::from_secs(1) {
            self.send_rtcp_sr(cipher, st.ssrc, st.ts, st.pkts, st.bytes);
            st.last_sr = now;
        }
        if now.duration_since(st.last_log) >= Duration::from_secs(10) {
            info(&format!(
                "[{}] video: {} paket, {} frame ({} terenkripsi DAVE) per 10 dtk (normal ~300 frame)",
                self.label,
                st.pkts.wrapping_sub(st.last_pkts),
                st.frames,
                st.enc_frames
            ));
            st.last_log = now;
            st.last_pkts = st.pkts;
            st.frames = 0;
            st.enc_frames = 0;
        }
        if st.next_time > now {
            thread::sleep(st.next_time - now);
        } else if now.duration_since(st.next_time) > Duration::from_millis(100) {
            st.next_time = now;
        }
        st.next_time += Duration::from_secs_f64(1.0 / 30.0);
    }

    fn emit_video(&self, cipher: &Aes256Gcm, st: &mut VideoState, marker: u8, payload: &[u8]) {
        let mut header = vec![0x90u8, marker | 101];
        header.extend_from_slice(&st.seq.to_be_bytes());
        header.extend_from_slice(&st.ts.to_be_bytes());
        header.extend_from_slice(&st.ssrc.to_be_bytes());
        header.extend_from_slice(&[0xbe, 0xde, 0x00, 0x01]);
        let pkt = self.seal(cipher, &header, payload);
        if self.send_udp(&pkt) {
            st.pkts = st.pkts.wrapping_add(1);
            st.bytes = st.bytes.wrapping_add(pkt.len() as u32);
        }
        st.seq = st.seq.wrapping_add(1);
    }

    fn pump_audio(self: Arc<Self>, mut out: ChildStdout) {
        let cipher = match self.cipher() {
            Some(c) => c,
            None => return,
        };
        let ssrc = self.params().ssrc;
        let mut rng = rand::thread_rng();
        let mut seq: u16 = rng.gen_range(0..0x8000u32) as u16;
        let mut ts: u32 = rng.gen_range(0..0x8000_0000u32);
        let mut buf: Vec<u8> = Vec::new();
        let mut next_time = Instant::now();
        let mut pkts: u32 = 0;
        let mut bytes: u32 = 0;
        let mut last_sr = Instant::now();
        let mut chunk = [0u8; 4096];
        while self.pump_running.load(Ordering::SeqCst) {
            let n = match out.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            buf.extend_from_slice(&chunk[..n]);
            while buf.len() >= 27 {
                if &buf[..4] != b"OggS" {
                    match find_seq(&buf, b"OggS", 0) {
                        Some(i) => {
                            buf.drain(..i);
                            if buf.len() < 27 {
                                break;
                            }
                        }
                        None => {
                            buf.clear();
                            break;
                        }
                    }
                }
                let n_segs = buf[26] as usize;
                if buf.len() < 27 + n_segs {
                    break;
                }
                let seg_table: Vec<u8> = buf[27..27 + n_segs].to_vec();
                let body_len: usize = seg_table.iter().map(|&s| s as usize).sum();
                if buf.len() < 27 + n_segs + body_len {
                    break;
                }
                let body: Vec<u8> = buf[27 + n_segs..27 + n_segs + body_len].to_vec();
                buf.drain(..27 + n_segs + body_len);

                let mut offset = 0usize;
                let mut cur: Vec<u8> = Vec::new();
                for s in seg_table {
                    let s = s as usize;
                    cur.extend_from_slice(&body[offset..offset + s]);
                    offset += s;
                    if s < 255 {
                        let mut p = std::mem::take(&mut cur);
                        if p.starts_with(b"OpusHead") || p.starts_with(b"OpusTags") {
                            continue;
                        }
                        if let Some(enc) = self.dave_encrypt(false, &p) {
                            p = enc;
                        }
                        let mut rtp = vec![0x80u8, 120];
                        rtp.extend_from_slice(&seq.to_be_bytes());
                        rtp.extend_from_slice(&ts.to_be_bytes());
                        rtp.extend_from_slice(&ssrc.to_be_bytes());
                        let pkt = self.seal(&cipher, &rtp, &p);
                        if self.send_udp(&pkt) {
                            pkts = pkts.wrapping_add(1);
                            bytes = bytes.wrapping_add(pkt.len() as u32);
                        }
                        seq = seq.wrapping_add(1);
                        ts = ts.wrapping_add(960);
                        let now = Instant::now();
                        if now.duration_since(last_sr) >= Duration::from_secs(1) {
                            self.send_rtcp_sr(&cipher, ssrc, ts, pkts, bytes);
                            last_sr = now;
                        }
                        if next_time > now {
                            thread::sleep(next_time - now);
                        } else if now.duration_since(next_time) > Duration::from_millis(100) {
                            next_time = now;
                        }
                        next_time += Duration::from_millis(20);
                    }
                }
            }
        }
        if self.pump_running.load(Ordering::SeqCst) {
            warn(&self.label, "ffmpeg (audio) berhenti sendiri: file video rusak atau tidak bisa dibaca?");
        }
    }

    pub fn start_silence_pump(self: &Arc<Self>) {
        if self.udp().is_none() || self.params().secret_key.is_empty() {
            return;
        }
        let me = self.clone();
        thread::spawn(move || {
            let mut seq: u16 = 0;
            let mut ts: u32 = 0;
            while me.running.load(Ordering::SeqCst) {
                if me.media_running() {
                    thread::sleep(Duration::from_secs(1));
                    continue;
                }
                let p = me.params();
                if p.mode.contains("aes256_gcm") {
                    if let Some(cipher) = me.cipher() {
                        let mut h = vec![0x80u8, 0x78];
                        h.extend_from_slice(&seq.to_be_bytes());
                        h.extend_from_slice(&ts.to_be_bytes());
                        h.extend_from_slice(&p.ssrc.to_be_bytes());
                        let pkt = me.seal(&cipher, &h, &OPUS_SILENCE);
                        me.send_udp(&pkt);
                    }
                } else {
                    let mut k = (seq as u32).to_be_bytes().to_vec();
                    k.push(0xc9);
                    me.send_udp(&k);
                }
                seq = seq.wrapping_add(1);
                ts = ts.wrapping_add(960);
                thread::sleep(Duration::from_secs(1));
            }
        });
    }

    pub fn close(&self) {
        self.running.store(false, Ordering::SeqCst);
        self.stop_media_stream();
        *self.udp.lock().unwrap() = None;
        if let Some(ws) = self.ws() {
            ws.close();
        }
    }
}

struct VideoState {
    seq: u16,
    ts: u32,
    next_time: Instant,
    pkts: u32,
    bytes: u32,
    last_sr: Instant,
    ssrc: u32,
    last_log: Instant,
    last_pkts: u32,
    frames: u32,
    enc_frames: u32,
}
