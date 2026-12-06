//! Klaim playtime game (port dari games.py, tanpa menu).
use std::collections::HashSet;
use std::fs;
use std::thread;
use std::time::Duration;

use serde_json::{json, Value};

use crate::common::*;

const CATALOG_URL: &str = "https://cdn.discordapp.com/detectables/games.json";
const CACHE_FILE: &str = "games_cache.json";
const BATCH: usize = 50;
const COOLDOWN_MS: u64 = 300;

#[derive(Clone)]
struct Title {
    id: String,
    name: String,
    bin: String,
}

fn s_of(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

fn parse_catalog(raw: &str) -> Vec<Title> {
    let v: Value = serde_json::from_str(raw).unwrap_or(Value::Null);
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    if let Some(arr) = v.as_array() {
        for item in arr {
            let id = s_of(&item["id"]);
            if id.is_empty() || !id.chars().all(|c| c.is_ascii_digit()) || seen.contains(&id) {
                continue;
            }
            let bin = item["executables"].as_array().and_then(|exes| {
                exes.iter()
                    .find(|e| e["os"].as_str() == Some("win32") && e["name"].as_str().map(|n| !n.is_empty()).unwrap_or(false))
                    .and_then(|e| e["name"].as_str().map(|s| s.to_string()))
            });
            let bin = match bin {
                Some(b) => b,
                None => continue,
            };
            seen.insert(id.clone());
            out.push(Title {
                id,
                name: item["name"].as_str().unwrap_or("Unknown Game").to_string(),
                bin,
            });
        }
    }
    out
}

fn load_catalog() -> Vec<Title> {
    if let Ok(cached) = fs::read_to_string(CACHE_FILE) {
        let t = parse_catalog(cached.trim());
        if !t.is_empty() {
            return t;
        }
    }
    let body = ureq::get(CATALOG_URL)
        .timeout(Duration::from_secs(30))
        .set("User-Agent", "Mozilla/5.0")
        .call()
        .ok()
        .and_then(|r| r.into_string().ok());
    match body {
        Some(b) => {
            let _ = fs::write(CACHE_FILE, &b);
            parse_catalog(&b)
        }
        None => Vec::new(),
    }
}

struct Fabricator {
    state: Shared,
    session: Session,
    seq: u64,
}

impl Fabricator {
    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn launch(&mut self, t: &Title) -> Value {
        let now = now_ms();
        let seq = self.next_seq();
        let fp = self.state.lock().unwrap().fingerprint.clone();
        let mut props = json!({
            "client_track_timestamp": now,
            "client_heartbeat_session_id": self.session.heartbeat_session,
            "event_sequence_number": seq,
            "game": t.name,
            "game_id": t.id,
            "verified": true,
            "elevated": false,
            "is_launcher": false,
            "game_platform": "desktop",
            "detection_method": "verified_game",
            "is_overlay_enabled": false,
            "is_overlay_game_enabled": true,
            "is_overlay_game_source": "OOP_DEFAULT_DATABASE",
            "fullscreen_type": "UNKNOWN",
            "hardware_display_count": 1,
            "overlay_method": "Disabled",
            "activity_status_enabled": true,
            "activity_status_shared_guilds": [],
            "current_user_status": "online",
            "game_detection_enabled": true,
            "executable_path": t.bin,
            "voice_channel_id": null,
            "voice_channel_type": null,
            "voice_channel_bitrate": null,
            "voice_channel_guild_id": null,
            "hidden_by_distributor": false,
            "game_metadata": null,
            "client_performance_cpu": null,
            "client_performance_memory": null,
            "cpu_core_count": null,
            "accessibility_features": 0,
            "rendered_locale": "en-US",
            "launch_signature": self.session.launch_signature,
            "client_rtc_state": null,
            "client_app_state": "focused",
            "client_send_timestamp": now
        });
        if !fp.is_empty() {
            props["executable_fingerprint"] = json!(fp);
        }
        json!({"type": "launch_game", "properties": props})
    }

    fn heartbeat(&mut self, t: &Title, duration_ms: u64, sid: &str, initial: bool, fin: bool, at: u64) -> Value {
        let seq = self.next_seq();
        json!({
            "type": "running_game_heartbeat",
            "properties": {
                "client_track_timestamp": at,
                "client_heartbeat_session_id": self.session.heartbeat_session,
                "event_sequence_number": seq,
                "game_id": t.id,
                "game_name": t.name,
                "game_metadata": null,
                "game_executable": t.bin,
                "game_detection_enabled": true,
                "initial_heartbeat": initial,
                "final_heartbeat": fin,
                "game_session_id": sid,
                "duration_tracked_ms": duration_ms,
                "rtc_connection_id": null,
                "media_session_id": null,
                "launch_signature": self.session.launch_signature,
                "client_app_state": "focused",
                "client_send_timestamp": at
            }
        })
    }

    fn complete_session(&mut self, t: &Title, duration_ms: u64) -> Vec<Value> {
        let sid = uuid::Uuid::new_v4().to_string();
        let current = now_ms();
        let origin = current.saturating_sub(duration_ms);
        vec![
            self.heartbeat(t, 0, &sid, true, false, origin),
            self.launch(t),
            self.heartbeat(t, duration_ms, &sid, false, true, current),
        ]
    }

    fn post(&self, events: &[Value]) -> u16 {
        let (analytics, token, cookie) = {
            let s = self.state.lock().unwrap();
            (s.analytics_token.clone(), s.token.clone(), s.cookie.clone())
        };
        let body = json!({"token": analytics, "events": events}).to_string();
        let res = ureq::post(SCIENCE_URL)
            .timeout(Duration::from_secs(15))
            .set("accept", "*/*")
            .set("accept-language", "en-US")
            .set("authorization", &token)
            .set("content-type", "application/json")
            .set("cookie", &cookie)
            .set("origin", "https://discord.com")
            .set("referer", "https://discord.com/channels/@me")
            .set("user-agent", USER_AGENT)
            .set("x-debug-options", "bugReporterEnabled")
            .set("x-discord-locale", "en-US")
            .set("x-discord-timezone", "UTC")
            .set("x-super-properties", &self.session.super_props)
            .send_string(&body);
        match res {
            Ok(r) => r.status(),
            Err(ureq::Error::Status(code, _)) => code,
            Err(_) => 0,
        }
    }
}

fn select_titles(state: &Shared, catalog: &[Title], desired: usize) -> Vec<Title> {
    let mut s = state.lock().unwrap();
    let pool: HashSet<&String> = catalog.iter().map(|t| &t.id).collect();
    let unprocessed: Vec<String> = catalog
        .iter()
        .filter(|t| !s.used_games.contains(&t.id))
        .map(|t| t.id.clone())
        .collect();
    let processed: Vec<String> = s.used_games.iter().filter(|g| pool.contains(g)).cloned().collect();

    let mut chosen: Vec<String>;
    if unprocessed.len() >= desired {
        chosen = unprocessed[..desired].to_vec();
    } else {
        chosen = unprocessed;
        if !processed.is_empty() {
            let needed = (desired - chosen.len()).min(processed.len());
            let mut rotated: Vec<String> = processed[needed..].to_vec();
            rotated.extend_from_slice(&processed[..needed]);
            chosen.extend(rotated.into_iter().take(needed));
        }
    }
    let mut new_used: Vec<String> = s.used_games.iter().filter(|g| !chosen.contains(g)).cloned().collect();
    new_used.extend(chosen.iter().cloned());
    s.used_games = new_used;
    chosen
        .iter()
        .filter_map(|id| catalog.iter().find(|t| &t.id == id).cloned())
        .collect()
}

/// Jalankan klaim sekali. `count` None = semua game, `hours` = jam per game.
pub fn run(state: Shared, count: Option<usize>, hours: f64) {
    let session = Session::new();
    if let Err(e) = ensure_token(&state, &session.super_props) {
        err("games", &format!("gagal mengambil analytics token: {}", e));
        return;
    }
    let catalog = load_catalog();
    if catalog.is_empty() {
        err("games", "katalog games gagal diambil");
        return;
    }
    info(&format!("{} detectable games available.", catalog.len()));
    let target = count.unwrap_or(catalog.len()).min(catalog.len());
    let selected = select_titles(&state, &catalog, target);
    if selected.is_empty() {
        err("catalog", "No titles selected.");
        return;
    }
    let duration_ms = (hours * 3600.0 * 1000.0) as u64;
    info(&format!(
        "Submitting {}h across {} titles ({:.0}h total)",
        hours,
        selected.len(),
        selected.len() as f64 * hours
    ));

    let mut fab = Fabricator { state: state.clone(), session, seq: 0 };
    let total = selected.len();
    let mut accepted = 0usize;
    for (i, chunk) in selected.chunks(BATCH).enumerate() {
        let mut events: Vec<Value> = Vec::new();
        for t in chunk {
            events.extend(fab.complete_session(t, duration_ms));
        }
        let status = fab.post(&events);
        if status == 204 {
            accepted += chunk.len();
            ok(&format!("batch {}", i + 1), &format!("{}/{} titles accepted", accepted, total));
        } else if status == 401 || status == 403 {
            err(&format!("batch {}", i + 1), &format!("[{}] Authentication failed. Refresh token/cookie.", status));
            break;
        } else {
            warn(&format!("batch {}", i + 1), &format!("HTTP {}", status));
        }
        thread::sleep(Duration::from_millis(COOLDOWN_MS));
    }
    ok(
        "completed",
        &format!("{}/{} titles processed ({:.0}h total)", accepted, total, accepted as f64 * hours),
    );
    {
        let mut s = state.lock().unwrap();
        s.total_games_claimed += accepted as u64;
        s.total_hours_claimed += accepted as f64 * hours;
        s.save();
    }
    info("note: discord badge progression updates every 24-48h on analytics sync.");
    info("[games] selesai. Hapus env RUN_GAMES agar tidak diulang saat restart.");
}
