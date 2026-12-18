use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{Local, TimeZone};
use serde::{Deserialize, Serialize};

pub type SharedState = Arc<Mutex<AppState>>;

pub fn data_dir() -> PathBuf {
    let base = dirs::data_local_dir().unwrap_or_else(|| PathBuf::from("."));
    let dir = base.join("whatsapp-tray");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

pub fn db_path() -> PathBuf {
    data_dir().join("whatsapp.db")
}

pub fn cache_path() -> PathBuf {
    data_dir().join("cache.json")
}

#[derive(Debug, Clone, Default)]
pub struct PairingState {
    pub qr_code: Option<String>,
    pub qr_received_at: Option<Instant>,
    pub qr_timeout: Duration,
    pub pair_code: Option<String>,
    pub pair_code_phone: Option<String>,
    pub pair_code_error: Option<String>,
    pub pair_code_loading: bool,
    pub status_note: Option<String>,
}

#[derive(Debug, Clone)]
pub enum ConnectionState {
    Starting,
    Pairing(PairingState),
    Connected {
        push_name: String,
        phone: Option<String>,
    },
    Reconnecting {
        reason: String,
    },
    LoggedOut {
        reason: String,
    },
    Error(String),
}

impl Default for ConnectionState {
    fn default() -> Self {
        Self::Starting
    }
}

impl ConnectionState {
    pub fn is_connected(&self) -> bool {
        matches!(self, Self::Connected { .. })
    }

    pub fn is_pairing(&self) -> bool {
        matches!(self, Self::Pairing(_))
    }

    pub fn short_label(&self) -> String {
        match self {
            Self::Starting => "Connecting...".into(),
            Self::Pairing(_) => "Waiting to pair".into(),
            Self::Connected { push_name, phone } => {
                if !push_name.is_empty() {
                    format!("Connected ({push_name})")
                } else if let Some(p) = phone {
                    format!("Connected (+{p})")
                } else {
                    "Connected".into()
                }
            }
            Self::Reconnecting { reason } => {
                if reason.is_empty() {
                    "Reconnecting...".into()
                } else {
                    reason.clone()
                }
            }
            Self::LoggedOut { .. } => "Logged out".into(),
            Self::Error(_) => "Connection error".into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, Default)]
pub enum MessageStatus {
    Sending,
    #[default]
    Sent,
    Delivered,
    Read,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaDownloadMeta {
    pub direct_path: String,
    pub media_key: Vec<u8>,
    pub file_sha256: Vec<u8>,
    pub file_enc_sha256: Vec<u8>,
    pub file_length: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub enum MessageMedia {
    #[default]
    None,
    Audio {
        ptt: bool,
        duration_secs: u32,
        #[serde(default)]
        waveform: Vec<u8>,
        local_path: Option<String>,
        mimetype: String,
        #[serde(default)]
        download: Option<MediaDownloadMeta>,
        #[serde(skip)]
        downloading: bool,
    },
    Sticker {
        local_path: Option<String>,
        is_animated: bool,
        width: u32,
        height: u32,
        #[serde(default)]
        download: Option<MediaDownloadMeta>,
        #[serde(skip)]
        downloading: bool,
    },
    Image {
        local_path: Option<String>,
        #[serde(default)]
        download: Option<MediaDownloadMeta>,
        #[serde(skip)]
        downloading: bool,
    },
}

impl MessageMedia {
    pub fn has_local_file(&self) -> bool {
        match self {
            Self::Audio { local_path, .. }
            | Self::Sticker { local_path, .. }
            | Self::Image { local_path, .. } => local_path
                .as_deref()
                .map(|p| std::path::Path::new(p).exists())
                .unwrap_or(false),
            Self::None => false,
        }
    }
}

pub fn looks_like_legacy_media_placeholder(text: &str) -> bool {
    let t = text.trim();
    t.starts_with("[Photo]")
        || t.starts_with("[Sticker]")
        || t.starts_with("[Voice message")
        || t.starts_with("[Audio")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub chat_jid: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub from_me: bool,
    pub text: String,
    pub timestamp: i64,
    #[serde(default)]
    pub status: MessageStatus,
    #[serde(default)]
    pub media: MessageMedia,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Chat {
    pub jid: String,
    pub name: String,
    pub is_group: bool,
    pub unread_count: u32,
    pub last_message_preview: String,
    pub last_timestamp: i64,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub archived: bool,
    #[serde(skip)]
    pub typing_until: Option<Instant>,
    #[serde(skip)]
    pub typing_label: Option<String>,
    pub messages: Vec<ChatMessage>,
}

impl Chat {
    pub fn new(jid: String, name: String) -> Self {
        let is_group = jid.ends_with("@g.us");
        Self {
            jid,
            name,
            is_group,
            unread_count: 0,
            last_message_preview: String::new(),
            last_timestamp: 0,
            pinned: false,
            archived: false,
            typing_until: None,
            typing_label: None,
            messages: Vec::new(),
        }
    }

    pub fn is_typing_now(&self) -> Option<&str> {
        if let Some(until) = self.typing_until {
            if Instant::now() < until {
                return Some(self.typing_label.as_deref().unwrap_or("typing..."));
            }
        }
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallUiPhase {
    OutgoingRinging,
    IncomingRinging,
    Connecting,
    InCall,
}

#[derive(Debug, Clone)]
pub struct ActiveCallInfo {
    pub call_id: String,
    pub peer_jid: String,
    pub peer_name: String,
    pub phase: CallUiPhase,
    pub started_at: Instant,
    pub connected_at: Option<Instant>,
    pub muted: bool,
    pub status_note: Option<String>,
    pub audio_ctrl: Option<crate::voip_audio::CallAudioControl>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatFilter {
    All,
    Unread,
    Groups,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppState {
    #[serde(skip)]
    pub connection: ConnectionState,
    pub chats: HashMap<String, Chat>,
    pub contacts: HashMap<String, String>,
    #[serde(default)]
    pub lid_to_pn: HashMap<String, String>,
    #[serde(default)]
    pub avatars: HashMap<String, String>,
    #[serde(default)]
    pub own_avatar_path: Option<String>,
    #[serde(default)]
    pub recent_stickers: Vec<String>,
    #[serde(default)]
    pub favorite_stickers: Vec<String>,
    #[serde(default)]
    pub own_phone: Option<String>,
    #[serde(default)]
    pub own_lid: Option<String>,
    #[serde(default = "default_true")]
    pub notifications_enabled: bool,
    #[serde(skip)]
    pub window_visible: bool,
    #[serde(skip)]
    pub active_chat: Option<String>,
    #[serde(skip)]
    pub active_call: Option<ActiveCallInfo>,
    #[serde(skip)]
    pub sync_status: Option<String>,
    #[serde(skip)]
    pub avatar_version: u64,
    #[serde(skip)]
    pub revision: u64,
    #[serde(skip)]
    pub last_error_banner: Option<String>,
}

fn default_true() -> bool {
    true
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            connection: ConnectionState::Starting,
            chats: HashMap::new(),
            contacts: HashMap::new(),
            lid_to_pn: HashMap::new(),
            avatars: HashMap::new(),
            own_avatar_path: None,
            recent_stickers: Vec::new(),
            favorite_stickers: Vec::new(),
            own_phone: None,
            own_lid: None,
            notifications_enabled: true,
            window_visible: true,
            active_chat: None,
            active_call: None,
            sync_status: None,
            avatar_version: 0,
            revision: 0,
            last_error_banner: None,
        }
    }
}

impl AppState {
    pub fn load_cache() -> Self {
        let path = cache_path();
        if let Ok(bytes) = std::fs::read(&path) {
            if let Ok(mut state) = serde_json::from_slice::<Self>(&bytes) {
                state.connection = ConnectionState::Starting;
                state.window_visible = true;
                state.revision = 1;
                // Prune any sticker/avatar paths that no longer exist on disk
                state
                    .avatars
                    .retain(|_, p| std::path::Path::new(p).exists());
                state
                    .recent_stickers
                    .retain(|p| std::path::Path::new(p).exists());
                state
                    .favorite_stickers
                    .retain(|p| std::path::Path::new(p).exists());
                if let Some(p) = &state.own_avatar_path {
                    if !std::path::Path::new(p).exists() {
                        state.own_avatar_path = None;
                    }
                }
                // Merge any cached .webp stickers on disk so every received sticker appears
                for disk_stk in crate::media_store::scan_cached_stickers(80) {
                    if !state.recent_stickers.contains(&disk_stk) {
                        state.recent_stickers.push(disk_stk);
                    }
                }
                return state;
            }
        }
        let mut s = Self::default();
        s.recent_stickers = crate::media_store::scan_cached_stickers(80);
        s
    }

    pub fn save_cache(&self) {
        let path = cache_path();
        let tmp = path.with_extension("json.tmp");
        if let Ok(json) = serde_json::to_vec(self) {
            if std::fs::write(&tmp, json).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
        }
    }

    pub fn bump(&mut self) {
        self.revision = self.revision.wrapping_add(1);
    }

    pub fn clear_all_data(&mut self) {
        self.chats.clear();
        self.contacts.clear();
        self.lid_to_pn.clear();
        self.avatars.clear();
        self.own_avatar_path = None;
        self.active_chat = None;
        self.last_error_banner = None;
        self.bump();
        let _ = std::fs::remove_file(cache_path());
    }

    pub fn total_unread(&self) -> u32 {
        self.chats
            .values()
            .filter(|c| !c.archived)
            .map(|c| c.unread_count)
            .sum()
    }

    pub fn canonical_jid(jid: &str) -> String {
        if let Some((user, server)) = jid.split_once('@') {
            let clean_user = user.split(':').next().unwrap_or(user);
            format!("{clean_user}@{server}")
        } else {
            jid.to_string()
        }
    }

    pub fn is_ignored_chat(jid: &str) -> bool {
        jid.is_empty() || jid == "status@broadcast" || jid.ends_with("@broadcast")
    }

    pub fn set_avatar(&mut self, jid: &str, path: String) {
        let canon = Self::canonical_jid(jid);
        self.avatars.insert(canon.clone(), path.clone());
        if let Some((user, _)) = canon.split_once('@') {
            self.avatars.insert(user.to_string(), path);
        }
        self.avatar_version = self.avatar_version.wrapping_add(1);
        self.bump();
    }

    pub fn resolve_avatar(&self, jid: &str) -> Option<&str> {
        let canon = Self::canonical_jid(jid);
        if let Some(p) = self.avatars.get(&canon) {
            return Some(p.as_str());
        }
        if let Some((user, server)) = canon.split_once('@') {
            if let Some(p) = self.avatars.get(user) {
                return Some(p.as_str());
            }
            if server == "lid" {
                if let Some(pn) = self.lid_to_pn.get(user) {
                    if let Some(p) = self.avatars.get(pn) {
                        return Some(p.as_str());
                    }
                    let pn_jid = format!("{pn}@s.whatsapp.net");
                    if let Some(p) = self.avatars.get(&pn_jid) {
                        return Some(p.as_str());
                    }
                }
            }
        }
        None
    }

    pub fn record_recent_sticker(&mut self, path: String) {
        self.recent_stickers.retain(|p| p != &path);
        self.recent_stickers.insert(0, path);
        if self.recent_stickers.len() > 80 {
            self.recent_stickers.truncate(80);
        }
        self.bump();
    }

    pub fn add_favorite_sticker(&mut self, path: String) {
        if !self.favorite_stickers.contains(&path) {
            self.favorite_stickers.insert(0, path);
            self.bump();
        }
    }

    pub fn toggle_favorite_sticker(&mut self, path: &str) -> bool {
        if let Some(pos) = self.favorite_stickers.iter().position(|p| p == path) {
            self.favorite_stickers.remove(pos);
            self.bump();
            false
        } else {
            self.favorite_stickers.insert(0, path.to_string());
            self.bump();
            true
        }
    }

    pub fn is_favorite_sticker(&self, path: &str) -> bool {
        self.favorite_stickers.iter().any(|p| p == path)
    }

    /// Resolves raw WhatsApp `@188704102576194` (LID or phone) mentions into `@DisplayName`.
    pub fn resolve_mentions(&self, text: &str) -> String {
        if !text.contains('@') {
            return text.to_string();
        }
        let bytes = text.as_bytes();
        let mut out = String::with_capacity(text.len() + 16);
        let mut i = 0;

        while i < bytes.len() {
            if bytes[i] == b'@' {
                let start = i + 1;
                let mut end = start;
                while end < bytes.len() && bytes[end].is_ascii_digit() {
                    end += 1;
                }
                let digit_len = end - start;
                let prev_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric();
                let next_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();

                if prev_ok && next_ok && (6..=20).contains(&digit_len) {
                    let digits = &text[start..end];
                    if let Some(name) = self.resolve_mention_digits(digits) {
                        out.push('@');
                        out.push_str(&name);
                        i = end;
                        continue;
                    }
                }
            }
            // Copy one UTF-8 character safely
            let ch = text[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
        out
    }

    fn resolve_mention_digits(&self, digits: &str) -> Option<String> {
        // Check if this is the logged-in user
        if self.own_phone.as_deref() == Some(digits) || self.own_lid.as_deref() == Some(digits) {
            if let ConnectionState::Connected { push_name, .. } = &self.connection {
                if !push_name.is_empty() {
                    return Some(push_name.clone());
                }
            }
            return Some("You".into());
        }

        // Direct contact match by user digits, @lid, or @s.whatsapp.net
        if let Some(name) = self.contacts.get(digits).filter(|n| !n.is_empty()) {
            return Some(name.clone());
        }
        let lid_jid = format!("{digits}@lid");
        if let Some(name) = self.contacts.get(&lid_jid).filter(|n| !n.is_empty()) {
            return Some(name.clone());
        }
        let pn_jid = format!("{digits}@s.whatsapp.net");
        if let Some(name) = self.contacts.get(&pn_jid).filter(|n| !n.is_empty()) {
            return Some(name.clone());
        }

        // LID -> PN lookup
        if let Some(pn) = self.lid_to_pn.get(digits) {
            if self.own_phone.as_deref() == Some(pn.as_str()) {
                return Some("You".into());
            }
            if let Some(name) = self.contacts.get(pn).filter(|n| !n.is_empty()) {
                return Some(name.clone());
            }
            let mapped_jid = format!("{pn}@s.whatsapp.net");
            if let Some(name) = self.contacts.get(&mapped_jid).filter(|n| !n.is_empty()) {
                return Some(name.clone());
            }
            if let Some(chat) = self.chats.get(&mapped_jid) {
                if !chat.name.is_empty() && !looks_like_raw_jid_or_phone(&chat.name) {
                    return Some(chat.name.clone());
                }
            }
        }

        // Fallback: check DM chat names directly
        for candidate in [&lid_jid, &pn_jid] {
            if let Some(chat) = self.chats.get(candidate) {
                if !chat.name.is_empty() && !looks_like_raw_jid_or_phone(&chat.name) {
                    return Some(chat.name.clone());
                }
            }
        }

        // Fallback: check sender names recorded across group messages
        for chat in self.chats.values() {
            for msg in chat.messages.iter().rev() {
                let user = msg.sender_jid.split('@').next().unwrap_or("");
                if user == digits
                    && !msg.sender_name.is_empty()
                    && !looks_like_raw_jid_or_phone(&msg.sender_name)
                {
                    return Some(msg.sender_name.clone());
                }
            }
        }

        None
    }

    /// Returns `(jid, display_name)` candidates for `@` autocomplete in a group chat.
    pub fn group_mention_candidates(&self, chat_jid: &str, query: &str) -> Vec<(String, String)> {
        let Some(chat) = self.chats.get(chat_jid) else {
            return Vec::new();
        };
        if !chat.is_group {
            return Vec::new();
        }
        let needle = query.trim().to_lowercase();
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();

        for msg in chat.messages.iter().rev() {
            if msg.from_me || msg.sender_jid.is_empty() || msg.sender_jid == "me" {
                continue;
            }
            let canon = Self::canonical_jid(&msg.sender_jid);
            if !seen.insert(canon.clone()) {
                continue;
            }
            let name = if !msg.sender_name.is_empty()
                && !looks_like_raw_jid_or_phone(&msg.sender_name)
            {
                msg.sender_name.clone()
            } else {
                self.resolve_name(&canon)
            };
            if needle.is_empty() || name.to_lowercase().contains(&needle) {
                out.push((canon, name));
                if out.len() >= 8 {
                    break;
                }
            }
        }
        out
    }

    pub fn set_contact_name(&mut self, jid: &str, name: &str) {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return;
        }
        let canon = Self::canonical_jid(jid);
        self.contacts.insert(canon.clone(), trimmed.to_string());
        if let Some((user, _)) = canon.split_once('@') {
            self.contacts.insert(user.to_string(), trimmed.to_string());
        }
        if let Some(chat) = self.chats.get_mut(&canon) {
            if chat.name.is_empty() || looks_like_raw_jid_or_phone(&chat.name) {
                chat.name = trimmed.to_string();
            }
        }
        self.bump();
    }

    pub fn resolve_name(&self, jid: &str) -> String {
        let canon = Self::canonical_jid(jid);
        if let Some(name) = self.contacts.get(&canon) {
            if !name.is_empty() {
                return name.clone();
            }
        }
        if let Some((user, server)) = canon.split_once('@') {
            if let Some(name) = self.contacts.get(user) {
                if !name.is_empty() {
                    return name.clone();
                }
            }
            if server == "lid" {
                if let Some(pn) = self.lid_to_pn.get(user) {
                    if let Some(name) = self.contacts.get(pn) {
                        if !name.is_empty() {
                            return name.clone();
                        }
                    }
                    let pn_jid = format!("{pn}@s.whatsapp.net");
                    if let Some(name) = self.contacts.get(&pn_jid) {
                        if !name.is_empty() {
                            return name.clone();
                        }
                    }
                    return format_phone(pn);
                }
            }
            if server == "s.whatsapp.net" {
                return format_phone(user);
            }
            if server == "g.us" {
                return format!("Group {}", &user[..user.len().min(8)]);
            }
            return user.to_string();
        }
        canon
    }

    pub fn ensure_chat(&mut self, jid: &str, preferred_name: Option<&str>) -> &mut Chat {
        let canon = Self::canonical_jid(jid);
        let fallback_name = preferred_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| self.resolve_name(&canon));

        let chat = self
            .chats
            .entry(canon.clone())
            .or_insert_with(|| Chat::new(canon, fallback_name.clone()));

        if let Some(pref) = preferred_name.map(str::trim).filter(|s| !s.is_empty()) {
            if chat.name.is_empty() || looks_like_raw_jid_or_phone(&chat.name) || chat.is_group {
                chat.name = pref.to_string();
            }
        }
        chat
    }

    pub fn upsert_message(&mut self, mut msg: ChatMessage, increment_unread: bool) {
        let canon = Self::canonical_jid(&msg.chat_jid);
        if Self::is_ignored_chat(&canon) {
            return;
        }
        msg.chat_jid = canon.clone();

        if !msg.from_me && !msg.sender_name.is_empty() && !canon.ends_with("@g.us") {
            self.set_contact_name(&canon, &msg.sender_name);
        } else if !msg.sender_name.is_empty() && !msg.sender_jid.is_empty() {
            self.set_contact_name(&msg.sender_jid, &msg.sender_name);
        }

        if msg.sender_name.is_empty() && !msg.from_me {
            msg.sender_name = self.resolve_name(&msg.sender_jid);
        }

        let is_active = self.window_visible && self.active_chat.as_deref() == Some(canon.as_str());
        let preferred_chat_name =
            if !msg.from_me && !canon.ends_with("@g.us") && !msg.sender_name.is_empty() {
                Some(msg.sender_name.clone())
            } else {
                None
            };

        let chat = self.ensure_chat(&canon, preferred_chat_name.as_deref());

        if let Some(existing) = chat.messages.iter_mut().find(|m| m.id == msg.id) {
            if !msg.text.is_empty() {
                existing.text = msg.text;
            }
            if msg.status > existing.status {
                existing.status = msg.status;
            }
            if msg.timestamp > existing.timestamp {
                existing.timestamp = msg.timestamp;
            }
            if matches!(existing.media, MessageMedia::None)
                && !matches!(msg.media, MessageMedia::None)
            {
                existing.media = msg.media;
            } else if !existing.media.has_local_file() && !matches!(msg.media, MessageMedia::None) {
                existing.media = msg.media;
            }
        } else {
            let preview = single_line_preview(&msg.text);
            let ts = msg.timestamp;
            let from_me = msg.from_me;
            chat.messages.push(msg);
            chat.messages.sort_by_key(|m| m.timestamp);
            if chat.messages.len() > 500 {
                let excess = chat.messages.len() - 500;
                chat.messages.drain(0..excess);
            }
            if ts >= chat.last_timestamp {
                chat.last_timestamp = ts;
                if !preview.is_empty() {
                    chat.last_message_preview = if from_me {
                        format!("You: {preview}")
                    } else {
                        preview
                    };
                }
            }
            if increment_unread && !from_me && !is_active {
                chat.unread_count = chat.unread_count.saturating_add(1);
            }
        }

        if let Some(last) = chat.messages.last() {
            if last.timestamp >= chat.last_timestamp {
                chat.last_timestamp = last.timestamp;
                let preview = single_line_preview(&last.text);
                if !preview.is_empty() {
                    chat.last_message_preview = if last.from_me {
                        format!("You: {preview}")
                    } else {
                        preview
                    };
                }
            }
        }

        self.bump();
    }

    pub fn update_message_media_path(&mut self, chat_jid: &str, msg_id: &str, path: Option<String>) {
        let canon = Self::canonical_jid(chat_jid);
        if let Some(chat) = self.chats.get_mut(&canon) {
            if let Some(msg) = chat.messages.iter_mut().find(|m| m.id == msg_id) {
                match &mut msg.media {
                    MessageMedia::Audio {
                        local_path,
                        downloading,
                        ..
                    }
                    | MessageMedia::Sticker {
                        local_path,
                        downloading,
                        ..
                    }
                    | MessageMedia::Image {
                        local_path,
                        downloading,
                        ..
                    } => {
                        if path.is_some() {
                            *local_path = path;
                        }
                        *downloading = false;
                    }
                    MessageMedia::None => {}
                }
                self.bump();
            }
        }
    }

    pub fn replace_optimistic_message(
        &mut self,
        chat_jid: &str,
        temp_id: &str,
        real_id: Option<String>,
        status: MessageStatus,
    ) {
        let canon = Self::canonical_jid(chat_jid);
        if let Some(chat) = self.chats.get_mut(&canon) {
            if let Some(msg) = chat.messages.iter_mut().find(|m| m.id == temp_id) {
                if let Some(id) = real_id {
                    msg.id = id;
                }
                msg.status = status;
                self.bump();
            }
        }
    }

    pub fn update_receipt(&mut self, chat_jid: &str, ids: &[String], status: MessageStatus) {
        let canon = Self::canonical_jid(chat_jid);
        let mut changed = false;
        if let Some(chat) = self.chats.get_mut(&canon) {
            for msg in &mut chat.messages {
                if msg.from_me && ids.iter().any(|id| id == &msg.id) && status > msg.status {
                    msg.status = status;
                    changed = true;
                }
            }
        }
        if changed {
            self.bump();
        }
    }

    pub fn mark_chat_read_local(&mut self, chat_jid: &str) -> Vec<(String, String)> {
        let canon = Self::canonical_jid(chat_jid);
        let mut unread_ids = Vec::new();
        if let Some(chat) = self.chats.get_mut(&canon) {
            if chat.unread_count > 0 {
                chat.unread_count = 0;
                for m in chat.messages.iter().rev().take(15) {
                    if !m.from_me && !m.id.starts_with("local-") {
                        unread_ids.push((m.id.clone(), m.sender_jid.clone()));
                    }
                }
                self.bump();
            }
        }
        unread_ids
    }

    pub fn sorted_chat_jids(&self, query: &str, filter: ChatFilter) -> Vec<String> {
        let needle = query.trim().to_lowercase();
        let mut list: Vec<&Chat> = self
            .chats
            .values()
            .filter(|c| !c.archived && !Self::is_ignored_chat(&c.jid))
            .filter(|c| match filter {
                ChatFilter::All => true,
                ChatFilter::Unread => c.unread_count > 0,
                ChatFilter::Groups => c.is_group,
            })
            .filter(|c| {
                if needle.is_empty() {
                    return true;
                }
                c.name.to_lowercase().contains(&needle)
                    || c.jid.to_lowercase().contains(&needle)
                    || c.last_message_preview.to_lowercase().contains(&needle)
            })
            .collect();

        list.sort_by(|a, b| {
            b.pinned
                .cmp(&a.pinned)
                .then_with(|| b.last_timestamp.cmp(&a.last_timestamp))
                .then_with(|| a.name.cmp(&b.name))
        });

        list.into_iter().map(|c| c.jid.clone()).collect()
    }

    pub fn recent_tray_chats(&self, limit: usize) -> Vec<(String, String, u32, String)> {
        let mut list: Vec<&Chat> = self
            .chats
            .values()
            .filter(|c| !c.archived && !Self::is_ignored_chat(&c.jid))
            .collect();

        list.sort_by(|a, b| {
            (b.unread_count > 0)
                .cmp(&(a.unread_count > 0))
                .then_with(|| b.last_timestamp.cmp(&a.last_timestamp))
        });

        list.into_iter()
            .take(limit)
            .map(|c| {
                let name = if c.name.is_empty() {
                    self.resolve_name(&c.jid)
                } else {
                    c.name.clone()
                };
                (
                    c.jid.clone(),
                    name,
                    c.unread_count,
                    c.last_message_preview.clone(),
                )
            })
            .collect()
    }
}

pub fn looks_like_raw_jid_or_phone(s: &str) -> bool {
    s.contains('@')
        || s.starts_with('+')
        || s.starts_with("Group ")
        || s.chars()
            .all(|c| c.is_ascii_digit() || c == '+' || c == ' ' || c == '-')
}

pub fn format_phone(digits: &str) -> String {
    let clean: String = digits.chars().filter(|c| c.is_ascii_digit()).collect();
    if clean.is_empty() {
        return digits.to_string();
    }
    format!("+{clean}")
}

pub fn single_line_preview(text: &str) -> String {
    let one_line: String = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if one_line.chars().count() > 80 {
        let truncated: String = one_line.chars().take(77).collect();
        format!("{truncated}...")
    } else {
        one_line
    }
}

pub fn format_chat_time(ts: i64) -> String {
    if ts <= 0 {
        return String::new();
    }
    let Some(dt) = Local.timestamp_opt(ts, 0).single() else {
        return String::new();
    };
    let now = Local::now();
    if dt.date_naive() == now.date_naive() {
        dt.format("%H:%M").to_string()
    } else if dt.date_naive() == now.date_naive() - chrono::Duration::days(1) {
        "Yesterday".to_string()
    } else if (now - dt).num_days() < 7 {
        dt.format("%a").to_string()
    } else {
        dt.format("%d/%m/%y").to_string()
    }
}

pub fn format_message_time(ts: i64) -> String {
    if ts <= 0 {
        return String::new();
    }
    Local
        .timestamp_opt(ts, 0)
        .single()
        .map(|dt| dt.format("%H:%M").to_string())
        .unwrap_or_default()
}

pub fn format_day_divider(ts: i64) -> String {
    if ts <= 0 {
        return String::new();
    }
    let Some(dt) = Local.timestamp_opt(ts, 0).single() else {
        return String::new();
    };
    let now = Local::now();
    if dt.date_naive() == now.date_naive() {
        "Today".to_string()
    } else if dt.date_naive() == now.date_naive() - chrono::Duration::days(1) {
        "Yesterday".to_string()
    } else {
        dt.format("%b %e, %Y").to_string()
    }
}

#[derive(Debug, Clone)]
pub enum BackendCommand {
    SendMessage {
        chat_jid: String,
        text: String,
        mentions: Vec<(String, String)>,
    },
    SendVoiceNote {
        chat_jid: String,
        ogg_path: String,
        ogg_bytes: Vec<u8>,
        duration_secs: u32,
        waveform: Vec<u8>,
    },
    SendAudioFile {
        chat_jid: String,
        file_path: String,
    },
    SendSticker {
        chat_jid: String,
        file_path: String,
    },
    SendImageFile {
        chat_jid: String,
        file_path: String,
    },
    FetchProfilePicture {
        jid: String,
        force: bool,
    },
    EnsureChatMedia {
        chat_jid: String,
        force_retry: bool,
    },
    StartVoiceCall {
        peer_jid: String,
    },
    AcceptIncomingCall,
    DeclineIncomingCall,
    HangupCall,
    ToggleCallMute,
    RequestPairCode {
        phone_number: String,
    },
    CancelPairCode,
    MarkChatRead {
        chat_jid: String,
        messages: Vec<(String, String)>,
    },
    LogoutAndReset,
    Reconnect,
    Shutdown,
}

#[derive(Debug, Clone)]
pub enum TrayAction {
    ToggleWindow,
    ShowChat(String),
    OpenPairing,
    ToggleNotifications,
    Quit,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_jid_strips_device_suffix() {
        assert_eq!(
            AppState::canonical_jid("31612345678:42@s.whatsapp.net"),
            "31612345678@s.whatsapp.net"
        );
        assert_eq!(
            AppState::canonical_jid("120363012345678901@g.us"),
            "120363012345678901@g.us"
        );
    }

    #[test]
    fn upsert_message_dedups_and_counts_unread() {
        let mut state = AppState::default();
        state.window_visible = false;

        let msg = ChatMessage {
            id: "MSG1".into(),
            chat_jid: "31612345678@s.whatsapp.net".into(),
            sender_jid: "31612345678@s.whatsapp.net".into(),
            sender_name: "Alice".into(),
            from_me: false,
            text: "Hey there!".into(),
            timestamp: 1_700_000_000,
            status: MessageStatus::Delivered,
            media: MessageMedia::None,
        };

        state.upsert_message(msg.clone(), true);
        state.upsert_message(msg, true);

        assert_eq!(state.total_unread(), 1);
        let chat = state.chats.get("31612345678@s.whatsapp.net").unwrap();
        assert_eq!(chat.name, "Alice");
        assert_eq!(chat.messages.len(), 1);
    }

    #[test]
    fn sorted_chats_respects_pinned_and_recency() {
        let mut state = AppState::default();
        let mut c1 = Chat::new("1@s.whatsapp.net".into(), "Older Pinned".into());
        c1.pinned = true;
        c1.last_timestamp = 100;
        let mut c2 = Chat::new("2@s.whatsapp.net".into(), "Newest".into());
        c2.last_timestamp = 500;
        let mut c3 = Chat::new("3@s.whatsapp.net".into(), "Middle".into());
        c3.last_timestamp = 300;
        state.chats.insert(c1.jid.clone(), c1);
        state.chats.insert(c2.jid.clone(), c2);
        state.chats.insert(c3.jid.clone(), c3);

        assert_eq!(
            state.sorted_chat_jids("", ChatFilter::All),
            vec!["1@s.whatsapp.net", "2@s.whatsapp.net", "3@s.whatsapp.net"]
        );
        assert_eq!(
            state.sorted_chat_jids("new", ChatFilter::All),
            vec!["2@s.whatsapp.net"]
        );
    }

    #[test]
    fn resolve_mentions_and_favorite_stickers() {
        let mut state = AppState::default();
        state.own_lid = Some("111222333444".into());
        state.set_contact_name("188704102576194@lid", "Max");
        state
            .lid_to_pn
            .insert("999888777666".into(), "31612345678".into());
        state.set_contact_name("31612345678@s.whatsapp.net", "Lisa");

        assert_eq!(
            state.resolve_mentions("yo @188704102576194 and @999888777666 check @111222333444"),
            "yo @Max and @Lisa check @You"
        );

        assert!(state.toggle_favorite_sticker("/tmp/a.webp"));
        assert!(state.is_favorite_sticker("/tmp/a.webp"));
        assert!(!state.toggle_favorite_sticker("/tmp/a.webp"));
        assert!(!state.is_favorite_sticker("/tmp/a.webp"));
    }
}
