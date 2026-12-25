//! Konstanta, state (session.json), helper HTTP, dan logging.
use std::fs;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// true = hanya masuk voice channel, tanpa Go Live / share screen
pub static VOICE_ONLY: AtomicBool = AtomicBool::new(false);

pub const STATE_FILE: &str = "session.json";
pub const ME_URL: &str = "https://discord.com/api/v9/users/@me?with_analytics_token=true";
pub const SCIENCE_URL: &str = "https://discord.com/api/v9/science";
pub const PROPERTIES_URL: &str = "https://cordapi.dolfi.es/api/v2/properties/windows";
pub const GATEWAY_HOST: &str = "gateway.discord.gg";
pub const GATEWAY_PATH: &str = "/?v=9&encoding=json";

pub const CLIENT_VERSION: &str = "1.0.9253";
pub const CLIENT_BUILD_NUMBER: u64 = 594031;
pub const NATIVE_BUILD_NUMBER: u64 = 88414;
pub const OS_VERSION: &str = "10.0.26200";
pub const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
(KHTML, like Gecko) discord/1.0.9253 Chrome/148.0.7778.280 Electron/42.7.1 Safari/537.36";
pub const AUTH_MAX_AGE: u64 = 12 * 3600;

// ---------------------------------------------------------------- waktu & log
pub fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn now_ms() -> u64 {
    (now_secs() * 1000.0) as u64
}

pub fn ts() -> String {
    let s = now_secs() as u64 % 86400;
    format!("{:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60)
}

pub fn ok(target: &str, detail: &str) {
    println!("{}  ✓ {} · {}", ts(), target, detail);
}
pub fn warn(target: &str, detail: &str) {
    println!("{}  ! {} · {}", ts(), target, detail);
}
pub fn err(target: &str, detail: &str) {
    println!("{}  ✗ {} · {}", ts(), target, detail);
}
pub fn info(detail: &str) {
    println!("{}  · {}", ts(), detail);
}
pub fn live(target: &str, detail: &str) {
    println!("{}  ● {} · {}", ts(), target, detail);
}

pub fn format_timer(seconds: f64) -> String {
    let t = seconds.max(0.0) as u64;
    format!("{:02}h:{:02}m:{:02}s", t / 3600, (t % 3600) / 60, t % 60)
}

// ---------------------------------------------------------------- state
#[derive(Serialize, Deserialize, Clone, Default)]
#[serde(default)]
pub struct State {
    pub token: String,
    pub cookie: String,
    pub fingerprint: String,
    pub analytics_token: String,
    pub fetched_at: u64,
    pub total_stream_hours_claimed: f64,
    pub total_stream_sessions: u64,
    pub last_guild_id: String,
    pub last_channel_id: String,
    pub viewer_token: String,
    pub used_games: Vec<String>,
    pub total_games_claimed: u64,
    pub total_hours_claimed: f64,
}

static FILE_LOCK: Mutex<()> = Mutex::new(());

impl State {
    pub fn load() -> State {
        let _g = FILE_LOCK.lock().unwrap();
        fs::read_to_string(STATE_FILE)
            .ok()
            .and_then(|s| serde_json::from_str::<State>(&s).ok())
            .unwrap_or_default()
    }

    /// Menulis ke session.json sambil mempertahankan key lain yang ada di file.
    pub fn save(&self) {
        let _g = FILE_LOCK.lock().unwrap();
        let mut existing: serde_json::Map<String, Value> = fs::read_to_string(STATE_FILE)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        if let Ok(Value::Object(new)) = serde_json::to_value(self) {
            for (k, v) in new {
                existing.insert(k, v);
            }
        }
        let _ = fs::write(
            STATE_FILE,
            serde_json::to_string_pretty(&Value::Object(existing)).unwrap_or_default(),
        );
    }

    pub fn is_stale(&self) -> bool {
        self.analytics_token.is_empty()
            || (now_secs() as u64).saturating_sub(self.fetched_at) > AUTH_MAX_AGE
    }
}

pub type Shared = Arc<Mutex<State>>;

// ---------------------------------------------------------------- helper
pub fn user_id_from_token(token: &str) -> String {
    let first = token.split('.').next().unwrap_or("");
    let mut padded = first.to_string();
    while padded.len() % 4 != 0 {
        padded.push('=');
    }
    B64.decode(padded)
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .unwrap_or_default()
}

pub fn extract_channel_id(raw: &str) -> String {
    // Ambil angka 17-21 digit terakhir (ID channel atau link channel)
    let raw = raw.trim();
    let mut best = String::new();
    let mut cur = String::new();
    for c in raw.chars().chain(std::iter::once(' ')) {
        if c.is_ascii_digit() {
            cur.push(c);
        } else {
            if (17..=21).contains(&cur.len()) {
                best = cur.clone();
            }
            cur.clear();
        }
    }
    if best.is_empty() {
        raw.to_string()
    } else {
        best
    }
}

pub fn http_get_json(url: &str, headers: &[(&str, &str)], timeout_s: u64) -> (u16, Value) {
    let mut req = ureq::get(url).timeout(Duration::from_secs(timeout_s));
    for (k, v) in headers {
        req = req.set(k, v);
    }
    match req.call() {
        Ok(resp) => {
            let status = resp.status();
            (status, resp.into_json::<Value>().unwrap_or(Value::Null))
        }
        Err(ureq::Error::Status(code, resp)) => {
            (code, resp.into_json::<Value>().unwrap_or_else(|_| json!({})))
        }
        Err(e) => (0, json!({ "message": e.to_string() })),
    }
}

pub fn discord_api_get(url: &str, token: &str, super_props: &str) -> (u16, Value) {
    let mut h: Vec<(&str, &str)> = vec![("authorization", token), ("user-agent", USER_AGENT)];
    if !super_props.is_empty() {
        h.push(("x-super-properties", super_props));
    }
    http_get_json(url, &h, 10)
}

pub fn local_props() -> Value {
    json!({
        "os": "Windows",
        "browser": "Discord Client",
        "release_channel": "stable",
        "client_version": CLIENT_VERSION,
        "os_version": OS_VERSION,
        "os_arch": "x64",
        "app_arch": "x64",
        "system_locale": "en-US",
        "has_client_mods": false,
        "browser_user_agent": USER_AGENT,
        "browser_version": "42.7.1",
        "os_sdk_version": "26200",
        "client_build_number": CLIENT_BUILD_NUMBER,
        "native_build_number": NATIVE_BUILD_NUMBER,
        "client_event_source": null,
        "client_app_state": "focused"
    })
}

#[derive(Clone)]
pub struct Session {
    pub heartbeat_session: String,
    pub launch_signature: String,
    pub super_props: String,
    pub props: Value,
}

impl Session {
    pub fn new() -> Session {
        let hb = uuid::Uuid::new_v4().to_string();
        let sig = uuid::Uuid::new_v4().to_string();
        let mut props: Value = ureq::post(PROPERTIES_URL)
            .timeout(Duration::from_secs(10))
            .set("content-type", "application/json")
            .set("user-agent", USER_AGENT)
            .send_string("{}")
            .ok()
            .and_then(|r| r.into_json::<Value>().ok())
            .and_then(|v| v.get("properties").cloned())
            .unwrap_or_else(local_props);
        if let Some(o) = props.as_object_mut() {
            o.insert("client_launch_id".into(), json!(uuid::Uuid::new_v4().to_string()));
            o.insert("launch_signature".into(), json!(sig));
            o.insert("client_heartbeat_session_id".into(), json!(hb));
        }
        let raw = serde_json::to_vec(&props).unwrap_or_default();
        Session {
            heartbeat_session: hb,
            launch_signature: sig,
            super_props: B64.encode(raw),
            props,
        }
    }
}

/// Ambil analytics_token kalau belum ada / sudah lebih dari 12 jam.
pub fn ensure_token(state: &Shared, super_props: &str) -> Result<(), String> {
    let (token, stale) = {
        let s = state.lock().unwrap();
        (s.token.clone(), s.is_stale())
    };
    if !stale {
        return Ok(());
    }
    let (status, data) = http_get_json(
        ME_URL,
        &[
            ("authorization", token.as_str()),
            ("user-agent", USER_AGENT),
            ("x-super-properties", super_props),
        ],
        15,
    );
    if status != 200 {
        return Err(format!("token rejected (HTTP {})", status));
    }
    let at = data
        .get("analytics_token")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if at.is_empty() {
        return Err("no analytics_token returned by discord".into());
    }
    let mut s = state.lock().unwrap();
    s.analytics_token = at;
    s.fetched_at = now_secs() as u64;
    s.save();
    Ok(())
}
