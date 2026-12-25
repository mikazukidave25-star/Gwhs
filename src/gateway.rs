//! Gateway utama (login, voice, Go Live), viewer alt, dan loop status.
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::common::*;
use crate::voice::VoiceConn;
use crate::ws::{Msg, Ws};

fn sleep_ms(ms: u64) {
    thread::sleep(Duration::from_millis(ms));
}

fn s_of(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

// =========================================================================
// Viewer (akun alt)
// =========================================================================
pub struct Viewer {
    token: String,
    pub running: AtomicBool,
    guild_id: Mutex<String>,
    channel_id: Mutex<String>,
    stream_key: Mutex<String>,
    pub user_id: Mutex<String>,
    username: Mutex<String>,
    ws: Mutex<Option<Arc<Ws>>>,
    is_watching: AtomicBool,
    sequence: Mutex<Option<i64>>,
    session_id: Mutex<String>,
    gw_session: Mutex<String>,
    rtc_server_id: Mutex<String>,
    rtc_endpoint: Mutex<String>,
    voice: Mutex<Option<Arc<VoiceConn>>>,
    rtc: Mutex<Option<Arc<VoiceConn>>>,
}

impl Viewer {
    pub fn new(token: &str) -> Arc<Viewer> {
        Arc::new(Viewer {
            token: token.trim().to_string(),
            running: AtomicBool::new(false),
            guild_id: Mutex::new(String::new()),
            channel_id: Mutex::new(String::new()),
            stream_key: Mutex::new(String::new()),
            user_id: Mutex::new(String::new()),
            username: Mutex::new(String::new()),
            ws: Mutex::new(None),
            is_watching: AtomicBool::new(false),
            sequence: Mutex::new(None),
            session_id: Mutex::new(String::new()),
            gw_session: Mutex::new(String::new()),
            rtc_server_id: Mutex::new(String::new()),
            rtc_endpoint: Mutex::new(String::new()),
            voice: Mutex::new(None),
            rtc: Mutex::new(None),
        })
    }

    fn close_conns(&self) {
        if let Some(c) = self.rtc.lock().unwrap().take() {
            c.close();
        }
        if let Some(c) = self.voice.lock().unwrap().take() {
            c.close();
        }
        self.rtc_endpoint.lock().unwrap().clear();
        self.is_watching.store(false, Ordering::SeqCst);
    }

    pub fn start(self: &Arc<Self>, guild_id: &str, channel_id: &str) {
        *self.guild_id.lock().unwrap() = guild_id.to_string();
        *self.channel_id.lock().unwrap() = channel_id.to_string();
        self.running.store(true, Ordering::SeqCst);
        let me = self.clone();
        thread::spawn(move || me.run());
    }

    pub fn watch(&self, stream_key: &str) {
        *self.stream_key.lock().unwrap() = stream_key.to_string();
        let ws = match self.ws.lock().unwrap().clone() {
            Some(w) if !w.is_closed() => w,
            _ => return,
        };
        if ws.send_json(&json!({"op": 20, "d": {"stream_key": stream_key}})) {
            if !self.is_watching.swap(true, Ordering::SeqCst) {
                let name = self.username.lock().unwrap().clone();
                ok(
                    "viewer",
                    &format!(
                        "alt account ({}) watching stream via Opcode 20 STREAM_WATCH",
                        if name.is_empty() { "alt".to_string() } else { name }
                    ),
                );
            }
        }
    }

    fn voice_state(&self, ws: &Ws, channel: Option<String>) {
        let gid = self.guild_id.lock().unwrap().clone();
        ws.send_json(&json!({"op": 4, "d": {
            "guild_id": gid, "channel_id": channel,
            "self_mute": true, "self_deaf": false, "self_video": false }}));
    }

    fn run(self: Arc<Self>) {
        while self.running.load(Ordering::SeqCst) {
            self.close_conns();
            if let Ok(ws) = Ws::connect(GATEWAY_HOST, 443, GATEWAY_PATH) {
                let ws = Arc::new(ws);
                *self.ws.lock().unwrap() = Some(ws.clone());
                let mut hb_interval = 41.25f64;
                let mut last_hb = Instant::now();
                while self.running.load(Ordering::SeqCst) && !ws.is_closed() {
                    if last_hb.elapsed().as_secs_f64() > hb_interval {
                        let seq = *self.sequence.lock().unwrap();
                        ws.send_json(&json!({"op": 1, "d": seq}));
                        last_hb = Instant::now();
                    }
                    let msg = match ws.recv(Duration::from_millis(500)) {
                        Some(m) => m,
                        None => continue,
                    };
                    let v = match msg {
                        Msg::Json(v) => v,
                        Msg::Close(_, _) => break,
                        Msg::Binary(_) => continue,
                    };
                    let op = v["op"].as_i64().unwrap_or(-1);
                    if let Some(s) = v["s"].as_i64() {
                        *self.sequence.lock().unwrap() = Some(s);
                    }
                    let t = v["t"].as_str().unwrap_or("").to_string();
                    let d = v["d"].clone();
                    match op {
                        10 => {
                            hb_interval = d["heartbeat_interval"].as_f64().unwrap_or(41250.0) / 1000.0;
                            last_hb = Instant::now();
                            let seq = *self.sequence.lock().unwrap();
                            ws.send_json(&json!({"op": 1, "d": seq}));
                            ws.send_json(&json!({"op": 2, "d": {
                                "token": self.token,
                                "capabilities": 16381,
                                "properties": local_props(),
                                "presence": {"status": "online", "since": 0, "activities": [], "afk": false}
                            }}));
                        }
                        1 => {
                            let seq = *self.sequence.lock().unwrap();
                            ws.send_json(&json!({"op": 1, "d": seq}));
                            last_hb = Instant::now();
                        }
                        0 => match t.as_str() {
                            "READY" => {
                                let u = &d["user"];
                                *self.user_id.lock().unwrap() = s_of(&u["id"]);
                                *self.gw_session.lock().unwrap() = s_of(&d["session_id"]);
                                let name = u["username"].as_str().unwrap_or("alt").to_string();
                                *self.username.lock().unwrap() = name.clone();
                                ok("viewer", &format!("alt account connected ({})", name));
                                let ch = self.channel_id.lock().unwrap().clone();
                                self.voice_state(&ws, Some(ch.clone()));
                                ok("viewer", &format!("alt account joined voice channel #{}", ch));
                            }
                            "VOICE_STATE_UPDATE" => {
                                let me_id = self.user_id.lock().unwrap().clone();
                                if s_of(&d["user_id"]) == me_id && !s_of(&d["channel_id"]).is_empty() {
                                    *self.session_id.lock().unwrap() = s_of(&d["session_id"]);
                                }
                            }
                            "VOICE_SERVER_UPDATE" => {
                                let token = s_of(&d["token"]);
                                let endpoint = s_of(&d["endpoint"]);
                                if !token.is_empty() && !endpoint.is_empty() {
                                    if let Some(old) = self.voice.lock().unwrap().take() {
                                        old.close();
                                    }
                                    let gid = self.guild_id.lock().unwrap().clone();
                                    let cid = self.channel_id.lock().unwrap().clone();
                                    let uid = self.user_id.lock().unwrap().clone();
                                    let mut sid = self.session_id.lock().unwrap().clone();
                                    if sid.is_empty() {
                                        sid = self.gw_session.lock().unwrap().clone();
                                    }
                                    let conn = VoiceConn::new(&endpoint, &gid, &uid, &sid, &token, "viewer_voice", false, "", &cid);
                                    if conn.connect() {
                                        conn.start_heartbeat();
                                        conn.send_speaking(false);
                                        conn.start_silence_pump();
                                        ok("viewer", "alt voice connection established (peserta voice sungguhan)");
                                        *self.voice.lock().unwrap() = Some(conn);
                                        let key = self.stream_key.lock().unwrap().clone();
                                        if !key.is_empty() {
                                            sleep_ms(800);
                                            self.watch(&key);
                                        }
                                    } else {
                                        warn("viewer", "alt voice handshake failed");
                                    }
                                }
                            }
                            "STREAM_CREATE" => {
                                let rtc = s_of(&d["rtc_server_id"]);
                                if !rtc.is_empty() {
                                    *self.rtc_server_id.lock().unwrap() = rtc;
                                }
                                let key = s_of(&d["stream_key"]);
                                let cur = self.stream_key.lock().unwrap().clone();
                                if !key.is_empty() && (cur.is_empty() || key == cur) {
                                    sleep_ms(500);
                                    self.watch(&key);
                                }
                            }
                            "STREAM_SERVER_UPDATE" => {
                                let token = s_of(&d["token"]);
                                let endpoint = s_of(&d["endpoint"]);
                                if token.is_empty() || endpoint.is_empty() {
                                    continue;
                                }
                                let same = *self.rtc_endpoint.lock().unwrap() == endpoint
                                    && self
                                        .rtc
                                        .lock()
                                        .unwrap()
                                        .as_ref()
                                        .map(|c| c.running.load(Ordering::SeqCst))
                                        .unwrap_or(false);
                                if same {
                                    continue;
                                }
                                if let Some(old) = self.rtc.lock().unwrap().take() {
                                    old.close();
                                }
                                let gid = self.guild_id.lock().unwrap().clone();
                                let cid = self.channel_id.lock().unwrap().clone();
                                let uid = self.user_id.lock().unwrap().clone();
                                let mut sid = self.session_id.lock().unwrap().clone();
                                if sid.is_empty() {
                                    sid = self.gw_session.lock().unwrap().clone();
                                }
                                let key = if s_of(&d["stream_key"]).is_empty() {
                                    self.stream_key.lock().unwrap().clone()
                                } else {
                                    s_of(&d["stream_key"])
                                };
                                let target = [
                                    self.rtc_server_id.lock().unwrap().clone(),
                                    s_of(&d["rtc_server_id"]),
                                    s_of(&d["guild_id"]),
                                    gid,
                                    cid.clone(),
                                ]
                                .into_iter()
                                .find(|x| !x.is_empty())
                                .unwrap_or_default();
                                let conn = VoiceConn::new(&endpoint, &target, &uid, &sid, &token, "viewer_rtc", true, &key, &cid);
                                conn.viewer.store(true, Ordering::SeqCst);
                                if conn.connect() {
                                    conn.start_heartbeat();
                                    ok("viewer", "alt stream connection established (menonton stream sungguhan)");
                                    *self.rtc_endpoint.lock().unwrap() = endpoint;
                                    *self.rtc.lock().unwrap() = Some(conn);
                                } else {
                                    warn("viewer", "alt stream connection handshake failed");
                                }
                            }
                            _ => {}
                        },
                        _ => {}
                    }
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            sleep_ms(3000);
        }
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
        self.close_conns();
        if let Some(ws) = self.ws.lock().unwrap().clone() {
            if !ws.is_closed() {
                self.voice_state(&ws, None);
                ws.close();
            }
        }
    }
}

// =========================================================================
// Gateway utama
// =========================================================================
#[derive(Default)]
struct G {
    sequence: Option<i64>,
    heartbeat_interval: f64,
    start_time: f64,
    gateway_session_id: String,
    user_id: String,
    stream_key: String,
    voice_session_id: String,
    rtc_server_id: String,
    stream_ever_active: bool,
    recreate_attempts: u32,
    user_left_vc: bool,
    was_already_in_vc: bool,
    guild_id: String,
    channel_id: String,
    channel_name: String,
    detected_guild_id: String,
    detected_channel_id: String,
    channel_members: HashSet<String>,
    stream_viewer_ids: HashSet<String>,
    counted_seconds: f64,
    cached_guilds: Vec<Value>,
}

pub struct Gateway {
    state: Shared,
    session: Session,
    pub running: AtomicBool,
    pub voice_connected: AtomicBool,
    pub stream_connected: AtomicBool,
    ready_received: AtomicBool,
    seen_ready: AtomicBool,
    ws: Mutex<Option<Arc<Ws>>>,
    g: Mutex<G>,
    voice_conn: Mutex<Option<Arc<VoiceConn>>>,
    stream_conn: Mutex<Option<Arc<VoiceConn>>>,
    viewer: Mutex<Option<Arc<Viewer>>>,
}

impl Gateway {
    pub fn new(state: Shared, session: Session) -> Arc<Gateway> {
        Arc::new(Gateway {
            state,
            session,
            running: AtomicBool::new(false),
            voice_connected: AtomicBool::new(false),
            stream_connected: AtomicBool::new(false),
            ready_received: AtomicBool::new(false),
            seen_ready: AtomicBool::new(false),
            ws: Mutex::new(None),
            g: Mutex::new(G { heartbeat_interval: 41.25, ..Default::default() }),
            voice_conn: Mutex::new(None),
            stream_conn: Mutex::new(None),
            viewer: Mutex::new(None),
        })
    }

    fn ws(&self) -> Option<Arc<Ws>> {
        self.ws.lock().unwrap().clone()
    }
    fn gw_send(&self, v: Value) -> bool {
        match self.ws() {
            Some(w) => w.send_json(&v),
            None => false,
        }
    }
    fn token(&self) -> String {
        self.state.lock().unwrap().token.clone()
    }

    pub fn viewer_count(&self) -> usize {
        let (mut members, uid) = {
            let g = self.g.lock().unwrap();
            let m: HashSet<String> = g.channel_members.union(&g.stream_viewer_ids).cloned().collect();
            (m, g.user_id.clone())
        };
        members.remove(&uid);
        if let Some(v) = self.viewer.lock().unwrap().clone() {
            if v.running.load(Ordering::SeqCst) {
                let vid = v.user_id.lock().unwrap().clone();
                if vid.is_empty() {
                    return members.len().max(1);
                }
                members.insert(vid);
            }
        }
        members.len()
    }

    fn identify_payload(&self) -> Value {
        json!({"op": 2, "d": {
            "token": self.token(),
            "capabilities": 16381,
            "properties": self.session.props,
            "presence": {"status": "online", "since": 0, "activities": [], "afk": false}
        }})
    }

    fn join_voice_payload(&self) -> Value {
        let g = self.g.lock().unwrap();
        let vo = VOICE_ONLY.load(Ordering::SeqCst);
        json!({"op": 4, "d": {
            "guild_id": g.guild_id, "channel_id": g.channel_id,
            "self_mute": vo, "self_deaf": false, "self_video": false }})
    }

    fn lookup_channel(&self, channel_id: &str) -> (String, String, Option<i64>) {
        let (status, data) = discord_api_get(
            &format!("https://discord.com/api/v9/channels/{}", channel_id),
            &self.token(),
            &self.session.super_props,
        );
        if status == 200 {
            return (
                data["name"].as_str().unwrap_or("channel").to_string(),
                s_of(&data["guild_id"]),
                data["type"].as_i64(),
            );
        }
        ("channel".to_string(), String::new(), None)
    }

    // ---------------------------------------------------------------- start
    /// Berjalan sampai sesi berhenti. `cfg_channel` dipakai kalau akun belum ada di voice channel.
    pub fn run(self: &Arc<Self>, cfg_channel: &str) {
        info("connecting to discord gateway (wss://gateway.discord.gg)...");
        let ws = match Ws::connect(GATEWAY_HOST, 443, GATEWAY_PATH) {
            Ok(w) => Arc::new(w),
            Err(e) => {
                err("gateway", &format!("connection failed: {}", e));
                return;
            }
        };
        *self.ws.lock().unwrap() = Some(ws);
        ok("gateway", "connected");
        self.running.store(true, Ordering::SeqCst);
        {
            let mut g = self.g.lock().unwrap();
            g.start_time = now_secs();
            g.counted_seconds = 0.0;
            g.user_id = user_id_from_token(&self.token());
            g.stream_ever_active = false;
            g.recreate_attempts = 0;
            g.user_left_vc = false;
            g.was_already_in_vc = false;
        }
        self.ready_received.store(false, Ordering::SeqCst);

        let me = self.clone();
        thread::spawn(move || me.event_loop());

        for _ in 0..50 {
            if self.ready_received.load(Ordering::SeqCst) || !self.running.load(Ordering::SeqCst) {
                break;
            }
            sleep_ms(100);
        }
        if !self.running.load(Ordering::SeqCst) {
            return;
        }

        let (det_ch, det_gd) = {
            let g = self.g.lock().unwrap();
            (g.detected_channel_id.clone(), g.detected_guild_id.clone())
        };
        let (target_ch, target_gd, name) = if !det_ch.is_empty() {
            self.g.lock().unwrap().was_already_in_vc = true;
            let (n, api_gid, _) = self.lookup_channel(&det_ch);
            let gd = if det_gd.is_empty() && !api_gid.is_empty() { api_gid } else { det_gd };
            ok("voice", &format!("voice channel connection detected: #{} ({})", n, det_ch));
            (det_ch, gd, n)
        } else {
            let cid = extract_channel_id(cfg_channel);
            if cid.is_empty() {
                err("input", "voice channel id is required (set CHANNEL_ID)");
                self.cleanup();
                return;
            }
            let (n, gid, ctype) = self.lookup_channel(&cid);
            if gid.is_empty() {
                err("channel", &format!("channel {} not found / not in a server", cid));
                self.cleanup();
                return;
            }
            if let Some(t) = ctype {
                if t != 2 && t != 13 {
                    err("channel", &format!("channel '{}' is not a voice channel (type {})", n, t));
                    self.cleanup();
                    return;
                }
            }
            {
                let mut s = self.state.lock().unwrap();
                s.last_guild_id = gid.clone();
                s.last_channel_id = cid.clone();
                s.save();
            }
            (cid, gid, n)
        };
        {
            let mut g = self.g.lock().unwrap();
            g.guild_id = target_gd.clone();
            g.channel_id = target_ch.clone();
            g.channel_name = name.clone();
            let uid = g.user_id.clone();
            let cached = g.cached_guilds.clone();
            for gu in cached {
                if s_of(&gu["id"]) == target_gd {
                    if let Some(vs_list) = gu["voice_states"].as_array() {
                        for vs in vs_list {
                            if s_of(&vs["channel_id"]) == target_ch {
                                let u = s_of(&vs["user_id"]);
                                if u != uid {
                                    g.channel_members.insert(u);
                                }
                            }
                        }
                    }
                }
            }
        }

        let viewer_token = self.state.lock().unwrap().viewer_token.clone();
        if VOICE_ONLY.load(Ordering::SeqCst) {
            info("mode voice saja: viewer alt tidak dipakai");
        } else if !viewer_token.trim().is_empty() {
            info("viewer: launching automated alt viewer account...");
            let v = Viewer::new(&viewer_token);
            v.start(&target_gd, &target_ch);
            *self.viewer.lock().unwrap() = Some(v);
        } else {
            info("viewer: no alt viewer token set (VIEWER_TOKEN)");
        }

        if !self.gw_send(self.join_voice_payload()) {
            err("voice", "failed to join voice channel");
            self.cleanup();
            return;
        }
        ok("voice", &format!("joining voice channel #{} ({})", name, target_ch));

        let me = self.clone();
        thread::spawn(move || me.ticker());
        let me = self.clone();
        thread::spawn(move || me.status_loop());

        while self.running.load(Ordering::SeqCst) {
            sleep_ms(500);
        }
        self.cleanup();
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }

    fn ticker(self: Arc<Self>) {
        let mut last = Instant::now();
        while self.running.load(Ordering::SeqCst) {
            sleep_ms(1000);
            let dt = last.elapsed().as_secs_f64();
            last = Instant::now();
            if self.stream_connected.load(Ordering::SeqCst) && self.viewer_count() > 0 {
                self.g.lock().unwrap().counted_seconds += dt;
            }
        }
    }

    fn status_loop(self: Arc<Self>) {
        let mut tick: u32 = 0;
        while self.running.load(Ordering::SeqCst) {
            for _ in 0..100 {
                if !self.running.load(Ordering::SeqCst) {
                    return;
                }
                sleep_ms(100);
            }
            tick += 1;
            if tick % 6 == 1 {
                let v = self.voice_conn.lock().unwrap().as_ref().map(|c| c.dave_ready());
                let st = self.stream_conn.lock().unwrap().as_ref().map(|c| c.dave_ready());
                info(&format!("dave siap? voice={:?} stream={:?} (Some(false) = enkripsi belum aktif)", v, st));
            }
            if VOICE_ONLY.load(Ordering::SeqCst) {
                let up = now_secs() - self.g.lock().unwrap().start_time;
                if self.voice_connected.load(Ordering::SeqCst) {
                    live("voice", &format!("🎧 voice only (tanpa share screen) · online {}", format_timer(up)));
                } else {
                    live("voice", "⏳ reconnecting...");
                }
                continue;
            }
            let counted = self.g.lock().unwrap().counted_seconds;
            let timer = format_timer(counted);
            let hours = counted / 3600.0;
            let viewers = self.viewer_count();
            if self.stream_connected.load(Ordering::SeqCst) {
                if viewers > 0 {
                    let lbl = if viewers == 1 { "1 viewer".to_string() } else { format!("{} viewers", viewers) };
                    live("stream", &format!("🔴 LIVE ({}) · {} ({:.2}h) counted", lbl, timer, hours));
                } else {
                    live("stream", &format!("⚠️ LIVE (0 VIEWERS: PAUSED) · {} ({:.2}h) counted", timer, hours));
                }
            } else if self.voice_connected.load(Ordering::SeqCst) {
                live("stream", &format!("⏳ starting stream · {} ({:.2}h) counted", timer, hours));
            } else {
                live("stream", &format!("⏳ reconnecting · {} ({:.2}h) counted", timer, hours));
            }
            let key = self.g.lock().unwrap().stream_key.clone();
            if self.stream_connected.load(Ordering::SeqCst) && !key.is_empty() {
                self.gw_send(json!({"op": 22, "d": {"stream_key": key, "paused": false}}));
                if let Some(v) = self.viewer.lock().unwrap().clone() {
                    v.watch(&key);
                }
            }
        }
    }

    // ---------------------------------------------------------------- reconnect
    fn reconnect(self: &Arc<Self>, can_resume: bool) -> bool {
        if !self.running.load(Ordering::SeqCst) {
            return false;
        }
        self.stream_connected.store(false, Ordering::SeqCst);
        self.voice_connected.store(false, Ordering::SeqCst);
        if let Some(c) = self.stream_conn.lock().unwrap().take() {
            c.close();
        }
        if let Some(c) = self.voice_conn.lock().unwrap().take() {
            c.close();
        }
        if let Some(w) = self.ws.lock().unwrap().take() {
            w.close();
        }

        let mut attempts = 0;
        let mut backoff: u64 = 3;
        while self.running.load(Ordering::SeqCst) {
            attempts += 1;
            warn("gateway", &format!("reconnecting to gateway in {}s (attempt {})...", backoff, attempts));
            for _ in 0..(backoff * 10) {
                if !self.running.load(Ordering::SeqCst) {
                    return false;
                }
                sleep_ms(100);
            }
            let ws = match Ws::connect(GATEWAY_HOST, 443, GATEWAY_PATH) {
                Ok(w) => Arc::new(w),
                Err(e) => {
                    warn("gateway", &format!("reconnect attempt {} failed: {}", attempts, e));
                    backoff = (backoff + 2).min(15);
                    continue;
                }
            };
            *self.ws.lock().unwrap() = Some(ws.clone());

            let mut hello: Option<Value> = None;
            for _ in 0..15 {
                match ws.recv(Duration::from_secs(1)) {
                    Some(Msg::Close(code, _)) => {
                        if code == 4004 {
                            err("auth", "fatal gateway authentication failure (code 4004: invalid token)");
                            self.running.store(false, Ordering::SeqCst);
                            return false;
                        }
                    }
                    Some(Msg::Json(m)) => {
                        if m["op"].as_i64() == Some(10) {
                            hello = Some(m);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            let hello = match hello {
                Some(h) => h,
                None => {
                    warn("gateway", "did not receive hello from gateway, retrying...");
                    ws.close();
                    *self.ws.lock().unwrap() = None;
                    backoff = (backoff + 2).min(15);
                    continue;
                }
            };
            let (sid, seq) = {
                let mut g = self.g.lock().unwrap();
                g.heartbeat_interval = hello["d"]["heartbeat_interval"].as_f64().unwrap_or(41250.0) / 1000.0;
                (g.gateway_session_id.clone(), g.sequence)
            };
            ws.send_json(&json!({"op": 1, "d": seq}));

            let mut resumed = false;
            if can_resume && !sid.is_empty() && seq.is_some() {
                info("attempting to resume gateway session (op 6)...");
                ws.send_json(&json!({"op": 6, "d": {"token": self.token(), "session_id": sid, "seq": seq}}));
                let deadline = Instant::now() + Duration::from_secs(6);
                while Instant::now() < deadline {
                    match ws.recv(Duration::from_millis(500)) {
                        Some(Msg::Json(m)) => {
                            let op = m["op"].as_i64().unwrap_or(-1);
                            let t = m["t"].as_str().unwrap_or("");
                            if let Some(s) = m["s"].as_i64() {
                                self.g.lock().unwrap().sequence = Some(s);
                            }
                            if op == 0 && t == "RESUMED" {
                                ok("gateway", "session resumed successfully");
                                resumed = true;
                                break;
                            } else if op == 9 {
                                warn("gateway", "resume failed (invalid session), falling back to identify");
                                sleep_ms(1000);
                                break;
                            } else if op == 0 && t == "READY" {
                                self.handle_dispatch("READY", &m["d"]);
                                resumed = true;
                                break;
                            }
                            // pesan lain (event yang diputar ulang, heartbeat ack) diabaikan
                        }
                        Some(Msg::Close(_, _)) => break,
                        _ => {}
                    }
                }
            }
            if !resumed {
                info("sending identify (op 2)...");
                ws.send_json(&self.identify_payload());
                match ws.recv(Duration::from_secs(2)) {
                    Some(Msg::Close(code, _)) if code == 4004 => {
                        err("auth", "fatal gateway authentication failure (code 4004: invalid token)");
                        self.running.store(false, Ordering::SeqCst);
                        return false;
                    }
                    Some(Msg::Json(m)) => {
                        if m["op"].as_i64() == Some(0) && m["t"].as_str() == Some("READY") {
                            self.handle_dispatch("READY", &m["d"]);
                            resumed = true;
                        }
                    }
                    _ => {}
                }
            }
            if resumed && !self.g.lock().unwrap().channel_id.is_empty() {
                self.gw_send(self.join_voice_payload());
                let (n, c) = {
                    let g = self.g.lock().unwrap();
                    (g.channel_name.clone(), g.channel_id.clone())
                };
                ok("voice", &format!("re-joining voice channel #{} ({})", n, c));
            }
            ok("gateway", "gateway reconnected successfully");
            return true;
        }
        false
    }

    // ---------------------------------------------------------------- event loop
    fn event_loop(self: Arc<Self>) {
        let mut last_hb = Instant::now();
        while self.running.load(Ordering::SeqCst) {
            let ws = match self.ws() {
                Some(w) if !w.is_closed() => w,
                _ => {
                    if !self.reconnect(true) {
                        break;
                    }
                    last_hb = Instant::now();
                    continue;
                }
            };
            let hb_int = self.g.lock().unwrap().heartbeat_interval;
            if last_hb.elapsed().as_secs_f64() > hb_int {
                let seq = self.g.lock().unwrap().sequence;
                if ws.send_json(&json!({"op": 1, "d": seq})) {
                    last_hb = Instant::now();
                } else {
                    warn("gateway", "heartbeat failed");
                    if !self.reconnect(true) {
                        break;
                    }
                    last_hb = Instant::now();
                    continue;
                }
            }
            let msg = match ws.recv(Duration::from_millis(250)) {
                Some(m) => m,
                None => continue,
            };
            let v = match msg {
                Msg::Binary(_) => continue,
                Msg::Close(code, reason) => {
                    warn("gateway", &format!("gateway closed connection (code {}: {})", code, reason));
                    if code == 4004 {
                        err("auth", "fatal: gateway authentication failed (code 4004: invalid token)");
                        self.running.store(false, Ordering::SeqCst);
                        break;
                    } else if (4010..=4014).contains(&code) {
                        err("gateway", &format!("fatal gateway error (code {}: {}) — stopping.", code, reason));
                        self.running.store(false, Ordering::SeqCst);
                        break;
                    }
                    if !self.reconnect(true) {
                        break;
                    }
                    last_hb = Instant::now();
                    continue;
                }
                Msg::Json(v) => v,
            };
            let op = v["op"].as_i64().unwrap_or(-1);
            if let Some(s) = v["s"].as_i64() {
                self.g.lock().unwrap().sequence = Some(s);
            }
            let t = v["t"].as_str().unwrap_or("").to_string();
            let d = v["d"].clone();
            match op {
                10 => {
                    self.g.lock().unwrap().heartbeat_interval =
                        d["heartbeat_interval"].as_f64().unwrap_or(41250.0) / 1000.0;
                    last_hb = Instant::now();
                    let seq = self.g.lock().unwrap().sequence;
                    ws.send_json(&json!({"op": 1, "d": seq}));
                    ws.send_json(&self.identify_payload());
                }
                1 => {
                    let seq = self.g.lock().unwrap().sequence;
                    ws.send_json(&json!({"op": 1, "d": seq}));
                    last_hb = Instant::now();
                }
                0 => {
                    if t == "RESUMED" {
                        ok("gateway", "gateway session resumed successfully");
                        if !self.g.lock().unwrap().channel_id.is_empty() {
                            self.gw_send(self.join_voice_payload());
                        }
                    } else {
                        self.handle_dispatch(&t, &d);
                    }
                }
                7 => {
                    warn("gateway", "discord requested gateway reconnect (op 7)");
                    if !self.reconnect(true) {
                        break;
                    }
                    last_hb = Instant::now();
                }
                9 => {
                    let resumable = d.as_bool().unwrap_or(false);
                    warn("gateway", &format!("session invalidated (op 9, resumable={})", resumable));
                    if !self.reconnect(resumable) {
                        break;
                    }
                    last_hb = Instant::now();
                }
                _ => {}
            }
        }
    }

    // ---------------------------------------------------------------- dispatch
    fn handle_dispatch(self: &Arc<Self>, event: &str, d: &Value) {
        match event {
            "READY" => {
                let mut g = self.g.lock().unwrap();
                g.gateway_session_id = s_of(&d["session_id"]);
                let username = d["user"]["username"].as_str().unwrap_or("?").to_string();
                let uid = s_of(&d["user"]["id"]);
                if !uid.is_empty() {
                    g.user_id = uid;
                }
                let rejoin = self.seen_ready.swap(true, Ordering::SeqCst) && !g.channel_id.is_empty();
                drop(g);
                ok("auth", &format!("gateway authenticated ({})", username));
                if rejoin {
                    // Login ulang lewat identify: masuk lagi ke voice channel supaya stream dibuat ulang
                    self.gw_send(self.join_voice_payload());
                    info("gateway login ulang, masuk lagi ke voice channel");
                }
            }
            "READY_SUPPLEMENTAL" => {
                let guilds: Vec<Value> = d["guilds"].as_array().cloned().unwrap_or_default();
                {
                    let mut g = self.g.lock().unwrap();
                    g.cached_guilds = guilds.clone();
                    let uid = g.user_id.clone();
                    for gu in &guilds {
                        let gid = s_of(&gu["id"]);
                        if let Some(list) = gu["voice_states"].as_array() {
                            for vs in list {
                                let vs_uid = s_of(&vs["user_id"]);
                                let vs_cid = s_of(&vs["channel_id"]);
                                if vs_uid == uid && !vs_cid.is_empty() {
                                    g.detected_guild_id = gid.clone();
                                    g.detected_channel_id = vs_cid;
                                    let sid = s_of(&vs["session_id"]);
                                    if !sid.is_empty() {
                                        g.voice_session_id = sid;
                                    }
                                } else if !g.channel_id.is_empty() && vs_cid == g.channel_id && vs_uid != uid {
                                    g.channel_members.insert(vs_uid);
                                }
                            }
                        }
                    }
                }
                self.ready_received.store(true, Ordering::SeqCst);
            }
            "VOICE_STATE_UPDATE" => self.on_voice_state(d),
            "VOICE_SERVER_UPDATE" => self.on_voice_server(d),
            "STREAM_CREATE" => self.on_stream_create(d),
            "STREAM_UPDATE" => {
                let txt: String = d.to_string().chars().take(220).collect();
                info(&format!("gateway: STREAM_UPDATE {}", txt));
                if let Some(ids) = d["viewer_ids"].as_array() {
                    let mut g = self.g.lock().unwrap();
                    let uid = g.user_id.clone();
                    g.stream_viewer_ids = ids.iter().map(s_of).filter(|u| *u != uid).collect();
                }
            }
            "STREAM_SERVER_UPDATE" => self.on_stream_server(d),
            "STREAM_DELETE" => {
                let txt: String = d.to_string().chars().take(220).collect();
                warn("gateway", &format!("STREAM_DELETE {}", txt));
                self.on_stream_delete();
            }
            "VOICE_CONNECTION_STATUS" => {
                let st = s_of(&d["state"]);
                if !st.is_empty() {
                    info(&format!("voice connection status: {}", st));
                }
            }
            _ => {}
        }
    }

    fn on_voice_state(self: &Arc<Self>, d: &Value) {
        let vs_user = s_of(&d["user_id"]);
        let vs_channel = s_of(&d["channel_id"]); // kosong = keluar dari voice
        let vs_guild = s_of(&d["guild_id"]);
        let mut g = self.g.lock().unwrap();
        if g.detected_channel_id.is_empty() && !self.ready_received.load(Ordering::SeqCst) {
            if vs_user == g.user_id && !vs_channel.is_empty() {
                g.detected_channel_id = vs_channel.clone();
                g.detected_guild_id = vs_guild;
            }
        }
        if vs_user == g.user_id {
            let new_session = s_of(&d["session_id"]);
            if !new_session.is_empty() {
                g.voice_session_id = new_session;
            }
            let active = self.voice_connected.load(Ordering::SeqCst)
                || self.stream_connected.load(Ordering::SeqCst)
                || g.stream_ever_active;
            if active {
                let voice_closed = match self.voice_conn.lock().unwrap().as_ref() {
                    Some(c) => c.ws_closed(),
                    None => true,
                };
                if vs_channel.is_empty() && voice_closed {
                    warn("voice", "user manually disconnected from voice channel in Discord app");
                    g.user_left_vc = true;
                    self.voice_connected.store(false, Ordering::SeqCst);
                    self.stream_connected.store(false, Ordering::SeqCst);
                    self.running.store(false, Ordering::SeqCst);
                    return;
                } else if !vs_channel.is_empty() && !g.channel_id.is_empty() && vs_channel != g.channel_id && voice_closed {
                    warn("voice", &format!("user moved to another voice channel ({}) in Discord app", vs_channel));
                    g.user_left_vc = true;
                    self.voice_connected.store(false, Ordering::SeqCst);
                    self.stream_connected.store(false, Ordering::SeqCst);
                    self.running.store(false, Ordering::SeqCst);
                    return;
                }
            }
            let sid = g.voice_session_id.clone();
            drop(g);
            ok("voice", &format!("voice state updated (session: {}...)", &sid[..sid.len().min(8)]));
        } else if !g.channel_id.is_empty() {
            if !vs_channel.is_empty() && vs_channel == g.channel_id {
                g.channel_members.insert(vs_user);
            } else {
                g.channel_members.remove(&vs_user);
            }
        }
    }

    fn on_voice_server(self: &Arc<Self>, d: &Value) {
        let token = s_of(&d["token"]);
        let endpoint = s_of(&d["endpoint"]);
        let (guild_id, channel_id, user_id, session_id) = {
            let g = self.g.lock().unwrap();
            let vg = if d["guild_id"].is_null() { g.guild_id.clone() } else { s_of(&d["guild_id"]) };
            let sid = if g.voice_session_id.is_empty() { g.gateway_session_id.clone() } else { g.voice_session_id.clone() };
            (vg, g.channel_id.clone(), g.user_id.clone(), sid)
        };
        if endpoint.is_empty() || token.is_empty() {
            err("voice", "empty voice server endpoint/token");
            return;
        }
        if self.voice_connected.load(Ordering::SeqCst) {
            warn("voice", "voice server update received, re-establishing voice connection...");
            if let Some(c) = self.voice_conn.lock().unwrap().take() {
                c.close();
            }
            self.voice_connected.store(false, Ordering::SeqCst);
        }
        ok("voice", &format!("voice server: {}", endpoint));
        let conn = VoiceConn::new(&endpoint, &guild_id, &user_id, &session_id, &token, "voice", false, "", &channel_id);
        *self.voice_conn.lock().unwrap() = Some(conn.clone());
        info("performing voice WebSocket handshake...");
        if conn.connect() {
            conn.start_heartbeat();
            conn.send_speaking(false);
            conn.start_silence_pump();
            self.voice_connected.store(true, Ordering::SeqCst);
            ok("voice", &format!("voice connection established (ssrc={})", conn.params().ssrc));
            if VOICE_ONLY.load(Ordering::SeqCst) {
                ok("voice", "mode voice saja: tidak membuat Go Live / share screen");
            } else {
                sleep_ms(500);
                info("requesting Go Live stream (op 18 Stream Create)...");
                self.request_go_live();
            }
        } else {
            err("voice", "voice WebSocket handshake FAILED, retrying in 3s...");
            let me = self.clone();
            thread::spawn(move || {
                sleep_ms(3000);
                if me.running.load(Ordering::SeqCst) {
                    me.gw_send(me.join_voice_payload());
                }
            });
        }
    }

    fn request_go_live(&self) {
        let (gid, cid) = {
            let g = self.g.lock().unwrap();
            (g.guild_id.clone(), g.channel_id.clone())
        };
        self.gw_send(json!({"op": 18, "d": {
            "type": "guild", "guild_id": gid, "channel_id": cid, "preferred_region": null }}));
    }

    fn on_stream_create(self: &Arc<Self>, d: &Value) {
        let key = s_of(&d["stream_key"]);
        {
            let mut g = self.g.lock().unwrap();
            g.stream_key = key.clone();
            g.rtc_server_id = s_of(&d["rtc_server_id"]);
            g.stream_ever_active = true;
            g.recreate_attempts = 0;
            if let Some(ids) = d["viewer_ids"].as_array() {
                let uid = g.user_id.clone();
                g.stream_viewer_ids = ids.iter().map(s_of).filter(|u| *u != uid).collect();
            }
        }
        ok("stream", &format!("Go Live created! stream_key: {}", key));
        self.stream_connected.store(true, Ordering::SeqCst);
        if !key.is_empty() {
            self.gw_send(json!({"op": 22, "d": {"stream_key": key, "paused": false}}));
            ok("stream", "stream marked unpaused (Opcode 22 STREAM_SET_PAUSED: paused=false)");
            if let Some(v) = self.viewer.lock().unwrap().clone() {
                v.watch(&key);
            }
        }
        live("stream", "● BROADCASTING LIVE, discord shows your account as LIVE");
        warn("stream", "CRITICAL: an alt account (or friend) MUST be in the voice channel for stream time to accumulate");
        warn("stream", "ensure 'Use data to personalize my Discord experience' is ON (User Settings → Data & Privacy)");
        if self.voice_conn.lock().unwrap().as_ref().map(|c| !c.params().secret_key.is_empty()).unwrap_or(false) {
            ok("audio", "encrypted voice and video stream pump active");
        }
        let viewers = self.viewer_count();
        if viewers == 0 {
            warn("viewer", "NO VIEWERS DETECTED (0 in VC) - stream hour accumulation is PAUSED!");
        } else {
            ok("viewer", &format!("{} viewer(s) detected in voice channel - stream hour accumulation is ACTIVE", viewers));
        }
    }

    fn on_stream_server(self: &Arc<Self>, d: &Value) {
        let token = s_of(&d["token"]);
        let endpoint = s_of(&d["endpoint"]);
        if endpoint.is_empty() || token.is_empty() {
            return;
        }
        let (key, rtc, guild, channel, user_id, session_id) = {
            let g = self.g.lock().unwrap();
            let k = if s_of(&d["stream_key"]).is_empty() { g.stream_key.clone() } else { s_of(&d["stream_key"]) };
            let sid = if g.voice_session_id.is_empty() { g.gateway_session_id.clone() } else { g.voice_session_id.clone() };
            (k, g.rtc_server_id.clone(), g.guild_id.clone(), g.channel_id.clone(), g.user_id.clone(), sid)
        };
        ok("stream", &format!("stream media route: {}", endpoint));
        if let Some(c) = self.stream_conn.lock().unwrap().take() {
            c.close();
        }
        let target_server = [rtc, s_of(&d["rtc_server_id"]), s_of(&d["guild_id"]), guild, channel.clone()]
            .into_iter()
            .find(|s| !s.is_empty())
            .unwrap_or_default();
        let conn = VoiceConn::new(&endpoint, &target_server, &user_id, &session_id, &token, "stream_rtc", true, &key, &channel);
        *self.stream_conn.lock().unwrap() = Some(conn.clone());
        thread::spawn(move || {
            if !conn.connect() {
                warn("stream_rtc", "stream media connection handshake failed");
                return;
            }
            conn.start_heartbeat();
            let p = conn.params();
            conn.send_json(json!({"op": 12, "d": {
                "audio_ssrc": p.ssrc, "video_ssrc": p.video_ssrc, "rtx_ssrc": p.rtx_ssrc,
                "streams": [{
                    "type": "video", "rid": "100", "ssrc": p.video_ssrc, "rtx_ssrc": p.rtx_ssrc,
                    "active": true, "quality": 100, "max_bitrate": 2500000, "max_framerate": 30,
                    "max_resolution": {"type": "fixed", "width": 848, "height": 480}
                }]
            }}));
            conn.send_speaking(true);
            ok("stream_rtc", &format!("stream media connection active (ssrc={})", p.ssrc));
            let video = ["assets/video.mp4", "./assets/video.mp4", "/app/assets/video.mp4"]
                .iter()
                .find(|p| std::path::Path::new(p).exists())
                .map(|s| s.to_string());
            match video {
                Some(path) => {
                    if !conn.start_media_stream(&path) {
                        warn("stream_rtc", "falling back to silent audio pump");
                        conn.start_silence_pump();
                    }
                }
                None => conn.start_silence_pump(),
            }
        });
    }

    fn on_stream_delete(self: &Arc<Self>) {
        self.stream_connected.store(false, Ordering::SeqCst);
        if let Some(c) = self.stream_conn.lock().unwrap().take() {
            c.close();
        }
        let (attempt, left) = {
            let mut g = self.g.lock().unwrap();
            if g.recreate_attempts < 3 {
                g.recreate_attempts += 1;
            } else {
                g.recreate_attempts = 99;
            }
            (g.recreate_attempts, g.user_left_vc)
        };
        if !self.running.load(Ordering::SeqCst) || !self.voice_connected.load(Ordering::SeqCst) || left {
            return;
        }
        if attempt <= 3 {
            warn("stream", &format!("stream stopped by server, re-requesting Go Live in 2s (attempt {}/3)...", attempt));
            let me = self.clone();
            thread::spawn(move || {
                sleep_ms(2000);
                if me.running.load(Ordering::SeqCst)
                    && me.voice_connected.load(Ordering::SeqCst)
                    && !me.g.lock().unwrap().user_left_vc
                {
                    me.request_go_live();
                }
            });
        } else {
            err("stream", "stream stopped repeatedly by server — stopping session to prevent rate limits.");
            self.running.store(false, Ordering::SeqCst);
        }
    }

    // ---------------------------------------------------------------- cleanup
    fn cleanup(&self) {
        self.running.store(false, Ordering::SeqCst);
        let (key, guild, left, was_in, counted, start, ever) = {
            let g = self.g.lock().unwrap();
            (
                g.stream_key.clone(),
                g.guild_id.clone(),
                g.user_left_vc,
                g.was_already_in_vc,
                g.counted_seconds,
                g.start_time,
                g.stream_ever_active,
            )
        };
        if let Some(ws) = self.ws() {
            if !ws.is_closed() {
                if !key.is_empty() {
                    ws.send_json(&json!({"op": 19, "d": {"stream_key": key}}));
                }
                if !left && !was_in && !guild.is_empty() {
                    ws.send_json(&json!({"op": 4, "d": {
                        "guild_id": guild, "channel_id": null,
                        "self_mute": false, "self_deaf": false, "self_video": false }}));
                }
            }
        }
        if let Some(v) = self.viewer.lock().unwrap().take() {
            v.stop();
        }
        if let Some(c) = self.stream_conn.lock().unwrap().take() {
            c.close();
        }
        if let Some(c) = self.voice_conn.lock().unwrap().take() {
            c.close();
        }
        sleep_ms(300);
        if let Some(ws) = self.ws() {
            ws.close();
        }
        if ever {
            if counted >= 10.0 {
                let mut s = self.state.lock().unwrap();
                s.total_stream_hours_claimed += counted / 3600.0;
                s.total_stream_sessions += 1;
                s.save();
            }
            ok(
                "stream",
                &format!(
                    "ended · {} ({:.2}h) counted streaming hours ({} total wall time)",
                    format_timer(counted),
                    counted / 3600.0,
                    format_timer(now_secs() - start)
                ),
            );
        } else {
            info("stream session ended.");
        }
    }
}
