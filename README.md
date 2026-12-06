# badge-stream (versi Rust)

Port dari `stream.py`, `games.py`, `render_run.py`, dan `rpc.js` menjadi satu program Rust.

**STATUS: BELUM PERNAH DIKOMPILASI.** Ditulis tanpa compiler dan tanpa akses ke Discord,
jadi ekspektasikan beberapa error build dan bug perilaku. Versi Python tetap jadi cadangan.

## Build & deploy
1. Taruh isi folder ini di repo baru (sudah termasuk `assets/video.mp4`).
2. Render: New → Web Service → Runtime Docker (atau pakai `render.yaml`).
3. Isi env: `DISCORD_TOKEN`, `CF_COOKIE`, `CHANNEL_ID`, `VIEWER_TOKEN` (opsional),
   `RUN_GAMES`/`GAMES_COUNT`/`GAMES_HOURS` (opsional), `RPC_TOKENS` (opsional).
4. Kalau build gagal, kirim log error `cargo` ke Claude untuk diperbaiki.

Lokal: `cargo build --release` lalu jalankan dengan env di atas.

## Bagian yang paling berisiko
- `src/dave.rs`: ditulis dari ingatan terhadap crate `davey` (API belum diverifikasi).
  Kalau error di situ, bangun tanpa DAVE: `cargo build --release --no-default-features`
  (ubah `RUN cargo build --release` di Dockerfile). Tanpa DAVE, voice mungkin ditolak Discord.
- `src/ws.rs`: bergantung pada varian `MaybeTlsStream::Rustls` di tungstenite 0.24.
- Kompilasi `davey`/openmls bisa berat untuk build gratis Render.

## Beda dengan versi Python
- Pesan binary DAVE (mis. external sender) yang datang saat handshake voice sekarang
  disimpan lalu diproses, bukan dibuang. Ini dugaan penyebab `Missing external sender`.
- Sesi DAVE hanya dibuat ulang pada epoch 1; external sender disimpan dan dipasang lagi.
- Resume gateway menunggu balasan sampai RESUMED/INVALID_SESSION (tidak lagi memicu `4005`).
- Setelah login ulang gateway, otomatis masuk lagi ke voice channel; ada watchdog 4 menit.
- Tidak ada: menu interaktif, pembuatan fingerprint executable (khusus Windows).
