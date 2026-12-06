//! Fasad enkripsi DAVE (MLS). Semua pemakaian crate `davey` dikumpulkan di sini supaya
//! kalau API-nya berbeda, cukup bagian `backend` di bawah yang disesuaikan.
//!
//! Perbaikan dibanding versi Python: external sender disimpan dan dipasang lagi setiap
//! sesi dibuat ulang, sehingga welcome berikutnya tidak gagal "Missing external sender".
use std::collections::HashSet;

pub struct Dave {
    pub version: u16,
    ext: Option<Vec<u8>>,
    has_session: bool,
    inner: backend::Inner,
}

impl Dave {
    pub fn new() -> Dave {
        Dave {
            version: 0,
            ext: None,
            has_session: false,
            inner: backend::Inner::default(),
        }
    }

    pub fn has_session(&self) -> bool {
        self.has_session
    }

    /// (Re)inisialisasi sesi. Mengembalikan key package yang harus dikirim sebagai op 26.
    pub fn init(&mut self, version: u16, user_id: u64, group_id: u64) -> Option<Vec<u8>> {
        let ver = if version == 0 { 1 } else { version };
        let pkg = self.inner.init(ver, user_id, group_id);
        self.has_session = true;
        if let Some(ext) = self.ext.clone() {
            self.inner.set_external_sender(&ext);
        }
        pkg
    }

    pub fn set_external_sender(&mut self, data: &[u8]) {
        self.ext = Some(data.to_vec());
        if self.has_session {
            self.inner.set_external_sender(data);
        }
    }

    /// Mengembalikan byte (commit [+ welcome]) untuk dikirim sebagai op 28, kalau ada.
    pub fn process_proposals(&mut self, payload: &[u8], users: &HashSet<u64>) -> Option<Vec<u8>> {
        if !self.has_session {
            return None;
        }
        self.inner.process_proposals(payload, users)
    }

    pub fn process_commit(&mut self, data: &[u8]) -> bool {
        self.has_session && self.inner.process_commit(data)
    }

    pub fn process_welcome(&mut self, data: &[u8], users: &HashSet<u64>) -> bool {
        self.has_session && self.inner.process_welcome(data, users)
    }

    /// Grup MLS sudah terbentuk dan enkripsi aktif?
    pub fn ready(&self) -> bool {
        self.has_session && self.inner.ready()
    }

    /// Enkripsi frame media. None = kirim apa adanya (passthrough / grup belum siap).
    pub fn encrypt(&mut self, video: bool, data: &[u8]) -> Option<Vec<u8>> {
        if self.version == 0 || !self.has_session {
            return None;
        }
        self.inner.encrypt(video, data)
    }
}

// ---------------------------------------------------------------------------
#[cfg(feature = "dave")]
mod backend {
    use std::collections::HashSet;

    // CATATAN: API di bawah ini ditulis dari ingatan terhadap crate `davey` dan BELUM
    // dikompilasi. Kalau cargo mengeluh di sini, sesuaikan nama method/argumennya.
    #[derive(Default)]
    pub struct Inner {
        session: Option<davey::DaveSession>,
    }

    impl Inner {
        pub fn init(&mut self, version: u16, user_id: u64, group_id: u64) -> Option<Vec<u8>> {
            let ver = std::num::NonZeroU16::new(version)?;
            let mut s = davey::DaveSession::new(ver, user_id, group_id, None).ok()?;
            let pkg = s.create_key_package().ok();
            self.session = Some(s);
            pkg
        }

        pub fn set_external_sender(&mut self, data: &[u8]) {
            if let Some(s) = self.session.as_mut() {
                let _ = s.set_external_sender(data);
            }
        }

        pub fn process_proposals(&mut self, payload: &[u8], users: &HashSet<u64>) -> Option<Vec<u8>> {
            let s = self.session.as_mut()?;
            if payload.is_empty() {
                return None;
            }
            let op = if payload[0] == 0 {
                davey::ProposalsOperationType::APPEND
            } else {
                davey::ProposalsOperationType::REVOKE
            };
            let ids: Vec<u64> = users.iter().copied().collect();
            let cw = s.process_proposals(op, &payload[1..], Some(&ids)).ok()??;
            let mut out = cw.commit.clone();
            if let Some(w) = cw.welcome.as_ref() {
                out.extend_from_slice(w);
            }
            Some(out)
        }

        pub fn process_commit(&mut self, data: &[u8]) -> bool {
            match self.session.as_mut() {
                Some(s) => s.process_commit(data).is_ok(),
                None => false,
            }
        }

        pub fn process_welcome(&mut self, data: &[u8], _users: &HashSet<u64>) -> bool {
            match self.session.as_mut() {
                Some(s) => s.process_welcome(data).is_ok(),
                None => false,
            }
        }

        pub fn ready(&self) -> bool {
            self.session.as_ref().map(|s| s.is_ready()).unwrap_or(false)
        }

        pub fn encrypt(&mut self, video: bool, data: &[u8]) -> Option<Vec<u8>> {
            let s = self.session.as_mut()?;
            if !s.is_ready() {
                return None;
            }
            let (mt, codec) = if video {
                (davey::MediaType::VIDEO, davey::Codec::H264)
            } else {
                (davey::MediaType::AUDIO, davey::Codec::OPUS)
            };
            s.encrypt(mt, codec, data).ok().map(|c| c.to_vec())
        }
    }
}

#[cfg(not(feature = "dave"))]
mod backend {
    use std::collections::HashSet;

    #[derive(Default)]
    pub struct Inner;

    impl Inner {
        pub fn init(&mut self, _v: u16, _u: u64, _g: u64) -> Option<Vec<u8>> {
            None
        }
        pub fn set_external_sender(&mut self, _d: &[u8]) {}
        pub fn process_proposals(&mut self, _p: &[u8], _u: &HashSet<u64>) -> Option<Vec<u8>> {
            None
        }
        pub fn process_commit(&mut self, _d: &[u8]) -> bool {
            false
        }
        pub fn process_welcome(&mut self, _d: &[u8], _u: &HashSet<u64>) -> bool {
            false
        }
        pub fn ready(&self) -> bool {
            false
        }
        pub fn encrypt(&mut self, _v: bool, _d: &[u8]) -> Option<Vec<u8>> {
            None
        }
    }
}
