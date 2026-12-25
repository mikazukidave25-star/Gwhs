//! Runner headless untuk Render: stream (Go Live), klaim games, dan status RPC dalam satu proses.
//!
//! Env:
//!   DISCORD_TOKEN, CF_COOKIE, CHANNEL_ID      (wajib)
//!   VIEWER_TOKEN                               (opsional, token alt viewer)
//!   RUN_GAMES=true  GAMES_COUNT  GAMES_HOURS   (opsional, klaim games sekali, paralel dengan stream)
//!   RPC_TOKENS=tok1,tok2                       (opsional, status "Playing")
//!   VOICE_ONLY=true                            (opsional, hanya masuk voice, tanpa Go Live)
//!   RPC_ONLY=true                              (hanya jalankan RPC, abaikan stream/games)
//!   PORT                                       (otomatis dari Render, health check)
mod common;
mod dave;
mod games;
mod gateway;
mod rpc;
mod voice;
mod ws;

use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use gateway::Gateway;

static CURRENT: Mutex<Option<Arc<Gateway>>> = Mutex::new(None);
const STUCK_LIMIT: Duration = Duration::from_secs(240);

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_default().trim().to_string()
}

fn serve_health() {
    let port = {
        let p = env("PORT");
        if p.is_empty() { "10000".to_string() } else { p }
    };
    let listener = match TcpListener::bind(format!("0.0.0.0:{}", port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[health] gagal bind port {}: {}", port, e);
            return;
        }
    };
    for stream in listener.incoming() {
        if let Ok(mut s) = stream {
            thread::spawn(move || {
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = [0u8; 1024];
                let _ = s.read(&mut buf);
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
            });
        }
    }
}

/// Kalau voice dan stream sama-sama putus > 4 menit, hentikan sesi (loop utama akan memulai ulang).
fn watchdog() {
    let mut stuck_since: Option<Instant> = None;
    loop {
        thread::sleep(Duration::from_secs(10));
        let gw = CURRENT.lock().unwrap().clone();
        let stuck = match &gw {
            Some(g) => {
                g.running.load(std::sync::atomic::Ordering::SeqCst)
                    && !g.voice_connected.load(std::sync::atomic::Ordering::SeqCst)
                    && !g.stream_connected.load(std::sync::atomic::Ordering::SeqCst)
            }
            None => false,
        };
        if stuck {
            let since = *stuck_since.get_or_insert_with(Instant::now);
            if since.elapsed() > STUCK_LIMIT {
                println!("[runner] stream macet > 4 menit, mulai ulang sesi...");
                if let Some(g) = gw {
                    g.stop();
                }
                stuck_since = None;
            }
        } else {
            stuck_since = None;
        }
    }
}

fn check_video() {
    let path = "assets/video.mp4";
    if !std::path::Path::new(path).exists() {
        println!("[video] assets/video.mp4 TIDAK ADA, stream akan jalan tanpa video");
        return;
    }
    let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    println!("[video] ukuran file: {:.1} MB", size as f64 / 1048576.0);
    match Command::new("ffprobe")
        .args([
            "-v", "error",
            "-show_entries", "stream=codec_type,codec_name,width,height,r_frame_rate",
            "-show_entries", "format=duration",
            "-of", "compact=p=0", path,
        ])
        .output()
    {
        Ok(o) => {
            let out = String::from_utf8_lossy(&o.stdout).replace('\n', " | ");
            println!("[video] ffprobe: {}", out.trim());
            if !out.contains("codec_type=video") {
                println!("[video] PERINGATAN: tidak ada track video yang terbaca");
            }
            if !out.contains("codec_type=audio") {
                println!("[video] catatan: tidak ada track audio");
            }
        }
        Err(e) => println!("[video] ffprobe gagal dijalankan: {}", e),
    }
    let t0 = Instant::now();
    match Command::new("ffmpeg")
        .args([
            "-hide_banner", "-loglevel", "error", "-t", "5", "-i", path,
            "-r", "30", "-vf", "scale=848:480", "-c:v", "libx264", "-preset", "ultrafast",
            "-threads", "1", "-b:v", "1200k", "-pix_fmt", "yuv420p", "-an", "-f", "null", "-",
        ])
        .output()
    {
        Ok(o) => {
            let dt = t0.elapsed().as_secs_f64();
            let verdict = if !o.status.success() {
                format!("GAGAL: {}", String::from_utf8_lossy(&o.stderr).trim())
            } else if dt <= 4.5 {
                "OK (lebih cepat dari real-time)".to_string()
            } else {
                "TERLALU LAMBAT (CPU tidak kuat, video akan patah/gagal)".to_string()
            };
            println!("[video] tes encode 5 detik video butuh {:.1} detik: {}", dt, verdict);
        }
        Err(e) => println!("[video] ffmpeg gagal dijalankan: {}", e),
    }
}

fn run_once(state: &Shared, channel: &str) {
    let session = Session::new();
    if let Err(e) = ensure_token(state, &session.super_props) {
        println!("[runner] error: {}", e);
        return;
    }
    let gw = Gateway::new(state.clone(), session);
    *CURRENT.lock().unwrap() = Some(gw.clone());
    gw.run(channel);
    *CURRENT.lock().unwrap() = None;
}

fn main() {
    // Mode RPC saja: tanpa stream, games, ffmpeg, maupun DISCORD_TOKEN/CF_COOKIE/CHANNEL_ID
    if matches!(env("RPC_ONLY").to_lowercase().as_str(), "1" | "true" | "yes") {
        let list: Vec<String> = env("RPC_TOKENS")
            .split(|c| c == ',' || c == '\n')
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
        if list.is_empty() {
            eprintln!("RPC_ONLY aktif tapi RPC_TOKENS kosong");
            std::process::exit(1);
        }
        thread::spawn(serve_health);
        rpc::start(list);
        loop {
            thread::sleep(Duration::from_secs(3600));
        }
    }

    let token = env("DISCORD_TOKEN");
    let cookie = env("CF_COOKIE");
    let channel = env("CHANNEL_ID");
    let mut missing = Vec::new();
    for (n, v) in [("DISCORD_TOKEN", &token), ("CF_COOKIE", &cookie), ("CHANNEL_ID", &channel)] {
        if v.is_empty() {
            missing.push(n);
        }
    }
    if !missing.is_empty() {
        eprintln!("Env var belum diisi: {}", missing.join(", "));
        std::process::exit(1);
    }

    let voice_only = matches!(env("VOICE_ONLY").to_lowercase().as_str(), "1" | "true" | "yes");
    if voice_only {
        VOICE_ONLY.store(true, std::sync::atomic::Ordering::SeqCst);
        println!("[runner] VOICE_ONLY aktif: hanya masuk voice channel, tanpa share screen");
    }
    thread::spawn(serve_health);
    thread::spawn(watchdog);
    if !voice_only {
        check_video();
    }

    let state: Shared = Arc::new(Mutex::new(State::load()));
    {
        let mut s = state.lock().unwrap();
        s.token = token;
        s.cookie = cookie;
        s.viewer_token = env("VIEWER_TOKEN");
        s.last_channel_id = channel.clone();
        s.fetched_at = 0;
        s.analytics_token.clear();
        s.save();
    }

    let rpc_tokens: Vec<String> = env("RPC_TOKENS")
        .split(|c| c == ',' || c == '\n')
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect();
    if !rpc_tokens.is_empty() {
        rpc::start(rpc_tokens);
    }

    if matches!(env("RUN_GAMES").to_lowercase().as_str(), "1" | "true" | "yes") {
        let count = env("GAMES_COUNT").parse::<usize>().ok();
        let hours = env("GAMES_HOURS").parse::<f64>().unwrap_or(1.0);
        let st = state.clone();
        thread::spawn(move || games::run(st, count, hours));
    }

    loop {
        run_once(&state, &channel);
        println!("[runner] sesi berhenti, mulai ulang dalam 60 detik...");
        thread::sleep(Duration::from_secs(60));
    }
}
