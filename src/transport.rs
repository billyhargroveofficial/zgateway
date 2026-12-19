use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use grammers_client::Client;
use grammers_client::media::{Attribute, Document, Downloadable, Photo, PhotoSize};
use grammers_client::message::{Button, InputMessage, Message, ReplyMarkup};
use grammers_client::peer::{Peer, User};
use grammers_client::update::Update;
use grammers_mtsender::InvocationError;
use grammers_session::Session;
use grammers_session::types::{PeerAuth, PeerId, PeerKind, PeerRef};
use grammers_tl_types as tl;
use serde_json::{Map, Value, json};
use tokio::sync::Notify;

use crate::format::{MAX_MESSAGE_UTF16_LEN, format_message, split_text_with_entities};
use crate::session::FileSession;

pub const FILE_LIMIT: usize = 20 * 1024 * 1024;
pub const FILE_TTL: Duration = Duration::from_secs(3600);
pub const UPDATE_TTL: Duration = Duration::from_secs(86400);
pub const CALLBACK_TTL: Duration = Duration::from_secs(60);
pub const CACHE_LIMIT: usize = 256;

#[derive(Debug, Clone)]
pub enum ParamValue {
    Text(String),
    Json(Value),
}

impl ParamValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(s) => Some(s.as_str()),
            Self::Json(Value::String(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn to_string_lossy(&self) -> String {
        match self {
            Self::Text(s) => s.clone(),
            Self::Json(Value::String(s)) => s.clone(),
            Self::Json(Value::Number(n)) => n.to_string(),
            Self::Json(Value::Bool(b)) => b.to_string(),
            Self::Json(v) => v.to_string(),
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Text(s) => s.trim().parse::<i64>().ok(),
            Self::Json(Value::Number(n)) => n.as_i64(),
            Self::Json(Value::String(s)) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
    }

    pub fn as_json(&self) -> Option<&Value> {
        match self {
            Self::Json(v) => Some(v),
            Self::Text(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct UploadedFile {
    pub filename: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Default)]
pub struct Params {
    pub fields: HashMap<String, ParamValue>,
    pub files: HashMap<String, UploadedFile>,
}

impl Params {
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.fields.get(key).and_then(ParamValue::as_str)
    }

    pub fn get_i64(&self, key: &str) -> Option<i64> {
        self.fields.get(key).and_then(ParamValue::as_i64)
    }

    pub fn get_json(&self, key: &str) -> Option<&Value> {
        self.fields.get(key).and_then(ParamValue::as_json)
    }

    pub fn is_truthy(&self, key: &str) -> bool {
        self.fields
            .get(key)
            .is_some_and(|v| match v {
                ParamValue::Text(s) => !s.trim().is_empty(),
                ParamValue::Json(Value::Null) => false,
                ParamValue::Json(Value::Bool(b)) => *b,
                ParamValue::Json(Value::String(s)) => !s.trim().is_empty(),
                ParamValue::Json(Value::Array(a)) => !a.is_empty(),
                ParamValue::Json(Value::Object(m)) => !m.is_empty(),
                ParamValue::Json(Value::Number(n)) => n.as_i64().unwrap_or(1) != 0,
            })
    }

    pub fn is_yes(&self, key: &str) -> bool {
        self.fields
            .get(key)
            .is_some_and(|v| is_yes_str(&v.to_string_lossy()))
    }
}

pub fn is_yes_str(s: &str) -> bool {
    let lower = s.trim().to_ascii_lowercase();
    lower == "true" || lower == "1"
}

pub fn is_yes_value(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_i64() == Some(1),
        Some(Value::String(s)) => is_yes_str(s),
        _ => false,
    }
}

#[derive(Debug)]
pub enum TransportError {
    BadRequest(String),
    Permission(String),
    NotFound(String),
    PayloadTooLarge,
    Unavailable(String),
}

impl TransportError {
    pub fn is_client_error(&self) -> bool {
        matches!(
            self,
            Self::BadRequest(_) | Self::Permission(_) | Self::NotFound(_)
        )
    }

    pub fn short_name(&self) -> &'static str {
        match self {
            Self::BadRequest(_) => "ValueError",
            Self::Permission(_) => "PermissionError",
            Self::NotFound(_) => "FileNotFoundError",
            Self::PayloadTooLarge => "PayloadTooLarge",
            Self::Unavailable(_) => "TransportError",
        }
    }
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadRequest(m) => write!(f, "bad request: {m}"),
            Self::Permission(m) => write!(f, "permission denied: {m}"),
            Self::NotFound(m) => write!(f, "not found: {m}"),
            Self::PayloadTooLarge => write!(f, "payload too large"),
            Self::Unavailable(m) => write!(f, "unavailable: {m}"),
        }
    }
}

impl From<InvocationError> for TransportError {
    fn from(e: InvocationError) -> Self {
        Self::Unavailable(e.to_string())
    }
}

/// Bounded insertion/LRU-ordered map matching Python's `OrderedDict` + `move_to_end` + `CACHE_LIMIT`.
struct BoundedMap<K, V> {
    items: VecDeque<(K, V)>,
    limit: usize,
}

impl<K: PartialEq, V> BoundedMap<K, V> {
    fn new(limit: usize) -> Self {
        Self {
            items: VecDeque::new(),
            limit,
        }
    }

    fn insert(&mut self, key: K, value: V) {
        if let Some(pos) = self.items.iter().position(|(k, _)| *k == key) {
            self.items.remove(pos);
        }
        self.items.push_back((key, value));
        while self.items.len() > self.limit {
            self.items.pop_front();
        }
    }

    fn get(&self, key: &K) -> Option<&V> {
        self.items.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    fn contains_key(&self, key: &K) -> bool {
        self.items.iter().any(|(k, _)| k == key)
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let pos = self.items.iter().position(|(k, _)| k == key)?;
        self.items.remove(pos).map(|(_, v)| v)
    }

    fn clear(&mut self) {
        self.items.clear();
    }

    fn prune_front_while(&mut self, mut pred: impl FnMut(&V) -> bool) {
        while let Some((_, v)) = self.items.front() {
            if pred(v) {
                self.items.pop_front();
            } else {
                break;
            }
        }
    }
}

#[derive(Clone)]
enum CachedMedia {
    Photo(Photo),
    Document(Document),
}

impl Downloadable for CachedMedia {
    fn to_raw_input_location(&self) -> Option<tl::enums::InputFileLocation> {
        match self {
            Self::Photo(p) => p.to_raw_input_location(),
            Self::Document(d) => d.to_raw_input_location(),
        }
    }

    fn to_data(&self) -> Option<Vec<u8>> {
        match self {
            Self::Photo(p) => p.to_data(),
            Self::Document(d) => d.to_data(),
        }
    }

    fn size(&self) -> Option<usize> {
        match self {
            Self::Photo(p) => p.size(),
            Self::Document(d) => d.size(),
        }
    }

    fn dc_id(&self) -> Option<i32> {
        match self {
            Self::Photo(p) => p.dc_id(),
            Self::Document(d) => d.dc_id(),
        }
    }
}

struct FileEntry {
    expires_at: Instant,
    info: Value,
    media: CachedMedia,
}

struct TransportState {
    client: Option<Client>,
    session: Option<Arc<FileSession>>,
    me: Option<Value>,
    bot_username: Option<String>,
    peer_refs: HashMap<i64, PeerRef>,
    sequence: i64,
    updates: VecDeque<(Instant, i64, Value)>,
    recent: BoundedMap<(i64, i32), Value>,
    files: BoundedMap<String, FileEntry>,
    callbacks: BoundedMap<String, (Instant, i64)>,
}

impl TransportState {
    fn new() -> Self {
        Self {
            client: None,
            session: None,
            me: None,
            bot_username: None,
            peer_refs: HashMap::new(),
            sequence: 0,
            updates: VecDeque::new(),
            recent: BoundedMap::new(CACHE_LIMIT),
            files: BoundedMap::new(CACHE_LIMIT),
            callbacks: BoundedMap::new(CACHE_LIMIT),
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        while let Some((exp, _, _)) = self.updates.front() {
            if *exp <= now {
                self.updates.pop_front();
            } else {
                break;
            }
        }
        self.files.prune_front_while(|e| e.expires_at <= now);
        self.callbacks.prune_front_while(|(exp, _)| *exp <= now);
    }

    fn push_event(&mut self, mut event: Map<String, Value>) {
        self.expire();
        self.sequence += 1;
        event.insert("update_id".to_string(), json!(self.sequence));
        if self.updates.len() >= CACHE_LIMIT {
            self.updates.pop_front();
        }
        self.updates
            .push_back((Instant::now() + UPDATE_TTL, self.sequence, Value::Object(event)));
    }
}

pub struct Transport {
    bot_id: i64,
    allowed: HashSet<i64>,
    state: Mutex<TransportState>,
    ready: Arc<Notify>,
}

impl Transport {
    pub fn new(bot_id: i64, allowed: HashSet<i64>) -> Self {
        Self {
            bot_id,
            allowed,
            state: Mutex::new(TransportState::new()),
            ready: Arc::new(Notify::new()),
        }
    }

    pub fn bot_id(&self) -> i64 {
        self.bot_id
    }

    pub fn is_connected(&self) -> bool {
        self.state.lock().unwrap().client.is_some()
    }

    pub fn client(&self) -> Option<Client> {
        self.state.lock().unwrap().client.clone()
    }

    pub fn bot_username(&self) -> Option<String> {
        self.state.lock().unwrap().bot_username.clone()
    }

    pub fn start(
        &self,
        client: Client,
        session: Arc<FileSession>,
        me: &User,
    ) -> Result<(), TransportError> {
        if !me.is_bot() || me.id().bare_id_unchecked() != self.bot_id {
            return Err(TransportError::Permission(
                "unexpected bot identity".to_string(),
            ));
        }
        let mut st = self.state.lock().unwrap();
        if st.client.is_some() {
            return Err(TransportError::Unavailable(
                "transport already started".to_string(),
            ));
        }
        st.me = Some(user_json_from_user(self.bot_id, self.bot_id, Some(me)));
        st.bot_username = me.username().map(ToString::to_string);
        st.client = Some(client);
        st.session = Some(session);
        Ok(())
    }

    pub fn stop(&self) {
        let mut st = self.state.lock().unwrap();
        st.client = None;
        st.session = None;
        st.updates.clear();
        st.recent.clear();
        st.files.clear();
        st.callbacks.clear();
        st.peer_refs.clear();
        drop(st);
        self.ready.notify_waiters();
    }

    pub fn owns_file(&self, key: Option<&str>) -> bool {
        let Some(key) = key else {
            return false;
        };
        let mut st = self.state.lock().unwrap();
        st.expire();
        st.files.contains_key(&key.to_string())
    }

    pub async fn handle_update(&self, update: Update) {
        match update {
            Update::NewMessage(upd_msg) => {
                self.handle_incoming_message(&upd_msg).await;
            }
            Update::CallbackQuery(cb) => {
                self.handle_callback_query(&cb).await;
            }
            _ => {}
        }
    }

    async fn handle_incoming_message(&self, msg: &Message) {
        if msg.outgoing() {
            return;
        }
        let peer_id = msg.peer_id();
        if peer_id.kind() != PeerKind::User {
            return;
        }
        let uid = peer_id.bare_id_unchecked();
        if !self.allowed.contains(&uid) {
            return;
        }
        if let Some(sender) = msg.sender() {
            if sender.id().bare_id_unchecked() != uid {
                return;
            }
        }

        if let Ok(Some(peer_ref)) = msg.peer_ref().await {
            self.state.lock().unwrap().peer_refs.insert(uid, peer_ref);
        }

        let sender_json = match msg.sender() {
            Some(Peer::User(u)) => user_json_from_user(uid, self.bot_id, Some(u)),
            _ => user_json_from_user(uid, self.bot_id, None),
        };

        let mut st = self.state.lock().unwrap();
        if st.client.is_none() || st.recent.contains_key(&(uid, msg.id())) {
            return;
        }

        let mut result = Self::build_message_json(&mut st, uid, msg, sender_json);
        let has_content = ["text", "voice", "photo", "document", "audio"]
            .iter()
            .any(|k| result.get(*k).is_some());
        if !has_content {
            return;
        }

        if let tl::enums::Message::Message(raw_m) = &msg.raw {
            if let Some(tl::enums::MessageReplyHeader::Header(header)) = &raw_m.reply_to {
                if let Some(reply_mid) = header.reply_to_msg_id {
                    let peer_ok = match &header.reply_to_peer_id {
                        None => true,
                        Some(tl::enums::Peer::User(u)) => u.user_id == uid,
                        _ => false,
                    };
                    if peer_ok {
                        let reply_val = st
                            .recent
                            .get(&(uid, reply_mid))
                            .cloned()
                            .unwrap_or_else(|| {
                                json!({
                                    "message_id": reply_mid,
                                    "chat": chat_json(uid),
                                    "text": header.quote_text.clone().unwrap_or_default(),
                                })
                            });
                        if let Some(obj) = result.as_object_mut() {
                            obj.insert("reply_to_message".to_string(), reply_val);
                        }
                    }
                }
            }
        }

        let mut ev = Map::new();
        ev.insert("message".to_string(), result);
        st.push_event(ev);
        drop(st);
        self.ready.notify_waiters();
    }

    async fn handle_callback_query(&self, cb: &grammers_client::update::CallbackQuery) {
        let tl::enums::Update::BotCallbackQuery(q) = &cb.raw else {
            return;
        };
        let uid = q.user_id;
        if !self.allowed.contains(&uid) {
            return;
        }
        let peer_ok = matches!(q.peer, tl::enums::Peer::User(ref u) if u.user_id == uid);
        let Some(data) = q.data.as_deref().filter(|d| !d.is_empty()) else {
            return;
        };
        if !peer_ok {
            return;
        }

        if let Ok(Some(peer_ref)) = cb.peer_ref().await {
            self.state.lock().unwrap().peer_refs.insert(uid, peer_ref);
        }

        let sender_json = match cb.sender() {
            Some(Peer::User(u)) => user_json_from_user(uid, self.bot_id, Some(u)),
            _ => user_json_from_user(uid, self.bot_id, None),
        };

        let mut st = self.state.lock().unwrap();
        if st.client.is_none() {
            return;
        }
        let qid = q.query_id.to_string();
        st.callbacks
            .insert(qid.clone(), (Instant::now() + CALLBACK_TTL, q.query_id));
        let me = st
            .me
            .clone()
            .unwrap_or_else(|| user_json_from_user(self.bot_id, self.bot_id, None));
        let original = st.recent.get(&(uid, q.msg_id)).cloned().unwrap_or_else(|| {
            json!({
                "chat": chat_json(uid),
                "message_id": q.msg_id,
                "date": now_unix_secs(),
                "from": me,
            })
        });

        let mut ev = Map::new();
        ev.insert(
            "callback_query".to_string(),
            json!({
                "id": qid,
                "chat_instance": q.chat_instance.to_string(),
                "from": sender_json,
                "data": String::from_utf8_lossy(data),
                "message": original,
            }),
        );
        st.push_event(ev);
        drop(st);
        self.ready.notify_waiters();
    }

    fn extract_media_raw(
        st: &mut TransportState,
        raw_msg: &tl::enums::Message,
    ) -> Map<String, Value> {
        let mut out = Map::new();
        let tl::enums::Message::Message(raw_m) = raw_msg else {
            return out;
        };
        let Some(raw_media) = &raw_m.media else {
            return out;
        };

        match raw_media {
            tl::enums::MessageMedia::Photo(mp) => {
                let Some(tl::enums::Photo::Photo(ref p)) = mp.photo else {
                    return out;
                };
                let photo = Photo::from_raw_media(mp.clone());
                let (width, height, size) = largest_photo_dims(&photo);
                let key = random_file_key();
                let ext = ".jpg";
                let file_path = format!("media/{key}{ext}");
                let base = json!({
                    "file_id": key,
                    "file_unique_id": p.id.to_string(),
                    "file_size": size,
                });
                let mut info = base.clone();
                info.as_object_mut()
                    .unwrap()
                    .insert("file_path".to_string(), json!(file_path));
                st.files.insert(
                    key,
                    FileEntry {
                        expires_at: Instant::now() + FILE_TTL,
                        info,
                        media: CachedMedia::Photo(photo),
                    },
                );
                let mut photo_obj = base;
                let obj = photo_obj.as_object_mut().unwrap();
                obj.insert("width".to_string(), json!(width));
                obj.insert("height".to_string(), json!(height));
                out.insert("photo".to_string(), Value::Array(vec![photo_obj]));
            }
            tl::enums::MessageMedia::Document(md) => {
                let Some(tl::enums::Document::Document(ref d)) = md.document else {
                    return out;
                };
                let doc = Document::from_raw_media(md.clone());
                let key = random_file_key();
                let raw_name = doc.name();
                let ext = detect_extension(raw_name, Some(d.mime_type.as_str()));
                let sanitized_name = sanitize_filename(
                    raw_name.unwrap_or(&format!("file{ext}")),
                    &format!("file{ext}"),
                );
                let file_path = format!("media/{key}{ext}");
                let mut data = Map::new();
                data.insert("file_id".to_string(), json!(key));
                data.insert("file_unique_id".to_string(), json!(d.id.to_string()));
                data.insert("file_size".to_string(), json!(d.size.max(0)));
                let mut info = data.clone();
                info.insert("file_path".to_string(), json!(file_path));

                st.files.insert(
                    key,
                    FileEntry {
                        expires_at: Instant::now() + FILE_TTL,
                        info: Value::Object(info),
                        media: CachedMedia::Document(doc),
                    },
                );

                data.insert("mime_type".to_string(), json!(d.mime_type));
                data.insert("file_name".to_string(), json!(sanitized_name));

                let mut audio_attr: Option<(bool, i32)> = None;
                for attr in &d.attributes {
                    if let tl::enums::DocumentAttribute::Audio(a) = attr {
                        audio_attr = Some((a.voice, a.duration));
                        break;
                    }
                }
                if let Some((is_voice, duration)) = audio_attr {
                    data.insert("duration".to_string(), json!(duration));
                    let field = if is_voice { "voice" } else { "audio" };
                    out.insert(field.to_string(), Value::Object(data));
                } else {
                    out.insert("document".to_string(), Value::Object(data));
                }
            }
            _ => {}
        }
        out
    }

    fn build_message_json(
        st: &mut TransportState,
        uid: i64,
        msg: &Message,
        sender: Value,
    ) -> Value {
        Self::build_raw_message_json(st, uid, &msg.raw, sender)
    }

    fn build_raw_message_json(
        st: &mut TransportState,
        uid: i64,
        raw_msg: &tl::enums::Message,
        sender: Value,
    ) -> Value {
        let media = Self::extract_media_raw(st, raw_msg);
        let has_media = !media.is_empty();
        let (msg_id, raw_date, text_owned) = match raw_msg {
            tl::enums::Message::Message(m) => {
                let txt = if !m.message.is_empty() {
                    m.message.clone()
                } else if let Some(ref rm) = m.rich_message {
                    extract_tl_rich_message_text(rm)
                } else {
                    String::new()
                };
                (m.id, m.date as i64, txt)
            }
            tl::enums::Message::Service(m) => (m.id, m.date as i64, String::new()),
            tl::enums::Message::Empty(m) => (m.id, 0, String::new()),
        };
        let text = text_owned.as_str();
        let date = if raw_date > 0 {
            raw_date
        } else {
            now_unix_secs()
        };

        let mut obj = Map::new();
        obj.insert("message_id".to_string(), json!(msg_id));
        obj.insert("date".to_string(), json!(date));
        obj.insert("chat".to_string(), chat_json(uid));
        obj.insert("from".to_string(), sender);
        for (k, v) in media {
            obj.insert(k, v);
        }
        if !text.is_empty() {
            let key = if has_media { "caption" } else { "text" };
            obj.insert(key.to_string(), json!(text));
        }
        let val = Value::Object(obj);
        st.recent.insert((uid, msg_id), val.clone());
        val
    }

    pub async fn resolve_user_peer_ref(&self, uid: i64) -> PeerRef {
        if let Some(pr) = self.state.lock().unwrap().peer_refs.get(&uid).copied() {
            return pr;
        }
        let session = self.state.lock().unwrap().session.clone();
        if let Some(session) = session {
            if let Ok(Some(pr)) = session.peer_ref(PeerId::user_unchecked(uid)).await {
                self.state.lock().unwrap().peer_refs.insert(uid, pr);
                return pr;
            }
        }
        PeerRef {
            id: PeerId::user_unchecked(uid),
            auth: PeerAuth::default(),
        }
    }

    pub async fn download(&self, file_path: &str) -> Result<Vec<u8>, TransportError> {
        let stem = file_stem(file_path)
            .ok_or_else(|| TransportError::NotFound("unknown file path".to_string()))?;

        let (client, media) = {
            let mut st = self.state.lock().unwrap();
            let client = st
                .client
                .clone()
                .ok_or_else(|| TransportError::Unavailable("transport not started".to_string()))?;
            st.expire();
            let entry = st
                .files
                .get(&stem.to_string())
                .ok_or_else(|| TransportError::NotFound("unknown or expired file".to_string()))?;
            let stored_path = entry
                .info
                .get("file_path")
                .and_then(Value::as_str)
                .unwrap_or("");
            if stored_path != file_path {
                return Err(TransportError::NotFound("unknown file path".to_string()));
            }
            let declared_size = entry
                .info
                .get("file_size")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            if declared_size > FILE_LIMIT {
                return Err(TransportError::BadRequest("file is too large".to_string()));
            }
            (client, entry.media.clone())
        };

        let mut body = Vec::new();
        let mut iter = client.iter_download(&media);
        while let Some(chunk) = iter.next().await? {
            if body.len().saturating_add(chunk.len()) > FILE_LIMIT {
                return Err(TransportError::BadRequest("file is too large".to_string()));
            }
            body.extend_from_slice(&chunk);
        }
        if body.is_empty() {
            return Err(TransportError::NotFound("empty download".to_string()));
        }
        Ok(body)
    }

    async fn poll_updates(&self, params: &Params) -> Result<Value, TransportError> {
        let offset = params.get_i64("offset").unwrap_or(0);
        let limit = params.get_i64("limit").unwrap_or(100).clamp(1, 100) as usize;
        let timeout_secs = params.get_i64("timeout").unwrap_or(0).clamp(0, 60) as u64;

        let notified = self.ready.notified();
        {
            let mut st = self.state.lock().unwrap();
            st.expire();
            if offset < 0 {
                let keep = (-offset) as usize;
                while st.updates.len() > keep {
                    st.updates.pop_front();
                }
            } else {
                while let Some((_, uid, _)) = st.updates.front() {
                    if *uid < offset {
                        st.updates.pop_front();
                    } else {
                        break;
                    }
                }
                if offset > 0 {
                    st.sequence = st.sequence.max(offset - 1);
                }
            }
            if !st.updates.is_empty() || timeout_secs == 0 {
                let batch: Vec<Value> = st
                    .updates
                    .iter()
                    .take(limit)
                    .map(|(_, _, ev)| ev.clone())
                    .collect();
                return Ok(Value::Array(batch));
            }
        }

        let _ = tokio::time::timeout(Duration::from_secs(timeout_secs), notified).await;

        let mut st = self.state.lock().unwrap();
        st.expire();
        let batch: Vec<Value> = st
            .updates
            .iter()
            .take(limit)
            .map(|(_, _, ev)| ev.clone())
            .collect();
        Ok(Value::Array(batch))
    }

    pub async fn call(&self, method: &str, params: &Params) -> Result<Value, TransportError> {
        let client = {
            let mut st = self.state.lock().unwrap();
            st.expire();
            st.client
                .clone()
                .ok_or_else(|| TransportError::Unavailable("transport not started".to_string()))?
        };

        let lower = method.to_ascii_lowercase();
        match lower.as_str() {
            "getme" => {
                let st = self.state.lock().unwrap();
                return st
                    .me
                    .clone()
                    .ok_or_else(|| TransportError::Unavailable("bot info missing".to_string()));
            }
            "getupdates" => return self.poll_updates(params).await,
            "getfile" => {
                let file_id = params
                    .get_str("file_id")
                    .ok_or_else(|| TransportError::NotFound("unknown or expired file".to_string()))?;
                let mut st = self.state.lock().unwrap();
                st.expire();
                let entry = st.files.get(&file_id.to_string()).ok_or_else(|| {
                    TransportError::NotFound("unknown or expired file".to_string())
                })?;
                let size = entry
                    .info
                    .get("file_size")
                    .and_then(Value::as_u64)
                    .unwrap_or(0) as usize;
                if size > FILE_LIMIT {
                    return Err(TransportError::BadRequest("file is too large".to_string()));
                }
                return Ok(entry.info.clone());
            }
            "setmycommands" => {
                if params.is_truthy("scope") || params.is_truthy("language_code") {
                    return Err(TransportError::BadRequest(
                        "invalid default menu".to_string(),
                    ));
                }
                let commands_val = params
                    .get_json("commands")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        TransportError::BadRequest("invalid default menu".to_string())
                    })?;
                if commands_val.is_empty() || commands_val.len() > 100 {
                    return Err(TransportError::BadRequest(
                        "invalid default menu".to_string(),
                    ));
                }
                let mut items = Vec::with_capacity(commands_val.len());
                for c in commands_val {
                    let cmd = c
                        .get("command")
                        .and_then(Value::as_str)
                        .ok_or_else(|| TransportError::BadRequest("invalid command".to_string()))?;
                    let desc = c
                        .get("description")
                        .and_then(Value::as_str)
                        .ok_or_else(|| TransportError::BadRequest("invalid command".to_string()))?;
                    if !is_valid_bot_command(cmd)
                        || desc.is_empty()
                        || desc.chars().count() > 256
                    {
                        return Err(TransportError::BadRequest("invalid command".to_string()));
                    }
                    items.push(tl::enums::BotCommand::Command(tl::types::BotCommand {
                        ephemeral: false,
                        command: cmd.to_string(),
                        description: desc.to_string(),
                    }));
                }
                let res = client
                    .invoke(&tl::functions::bots::SetBotCommands {
                        scope: tl::enums::BotCommandScope::Default,
                        lang_code: String::new(),
                        commands: items,
                    })
                    .await?;
                return Ok(Value::Bool(res));
            }
            "answercallbackquery" => {
                let qid_str = params
                    .fields
                    .get("callback_query_id")
                    .map(ParamValue::to_string_lossy)
                    .ok_or_else(|| TransportError::BadRequest("unknown callback".to_string()))?;
                let (_, query_id) = self
                    .state
                    .lock()
                    .unwrap()
                    .callbacks
                    .remove(&qid_str)
                    .ok_or_else(|| TransportError::BadRequest("unknown callback".to_string()))?;
                let text = params.get_str("text").map(ToString::to_string);
                let alert = params.is_yes("show_alert");
                client
                    .invoke(&tl::functions::messages::SetBotCallbackAnswer {
                        alert,
                        query_id,
                        message: text,
                        url: None,
                        cache_time: 0,
                    })
                    .await?;
                return Ok(Value::Bool(true));
            }
            _ => {}
        }

        let is_upload = lower
            .strip_prefix("send")
            .is_some_and(|kind| upload_default_ext(kind).is_some());
        if !matches!(
            lower.as_str(),
            "sendmessage" | "editmessagetext" | "deletemessage" | "sendchataction"
        ) && !is_upload
        {
            return Err(TransportError::BadRequest("unsupported method".to_string()));
        }

        let uid = params
            .get_i64("chat_id")
            .ok_or_else(|| TransportError::BadRequest("invalid chat_id".to_string()))?;
        if !self.allowed.contains(&uid) {
            return Err(TransportError::Permission(
                "chat is not allowed".to_string(),
            ));
        }

        let peer = self.resolve_user_peer_ref(uid).await;

        if lower == "sendchataction" {
            let action_name = params.get_str("action").unwrap_or("");
            let action = match action_name {
                "typing" => tl::enums::SendMessageAction::SendMessageTypingAction,
                "upload_photo" => tl::enums::SendMessageAction::SendMessageUploadPhotoAction(
                    tl::types::SendMessageUploadPhotoAction { progress: 0 },
                ),
                "upload_document" => {
                    tl::enums::SendMessageAction::SendMessageUploadDocumentAction(
                        tl::types::SendMessageUploadDocumentAction { progress: 0 },
                    )
                }
                "upload_video" => tl::enums::SendMessageAction::SendMessageUploadVideoAction(
                    tl::types::SendMessageUploadVideoAction { progress: 0 },
                ),
                "upload_voice" => tl::enums::SendMessageAction::SendMessageUploadAudioAction(
                    tl::types::SendMessageUploadAudioAction { progress: 0 },
                ),
                "record_voice" => tl::enums::SendMessageAction::SendMessageRecordAudioAction,
                _ => {
                    return Err(TransportError::BadRequest(
                        "unsupported chat action".to_string(),
                    ));
                }
            };
            client
                .invoke(&tl::functions::messages::SetTyping {
                    peer: peer.into(),
                    top_msg_id: None,
                    action,
                })
                .await?;
            return Ok(Value::Bool(true));
        }

        let buttons = build_reply_markup(params.get_json("reply_markup"))?;
        let preview = link_preview_enabled(params);

        if lower == "editmessagetext" || lower == "deletemessage" {
            let mid = params
                .get_i64("message_id")
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| TransportError::BadRequest("invalid message_id".to_string()))?;

            let original = {
                let st = self.state.lock().unwrap();
                let orig = st.recent.get(&(uid, mid)).cloned();
                match orig {
                    Some(val)
                        if val
                            .get("from")
                            .and_then(|f| f.get("id"))
                            .and_then(Value::as_i64)
                            == Some(self.bot_id) =>
                    {
                        val
                    }
                    _ => {
                        return Err(TransportError::Permission(
                            "not a reply sent in this chat".to_string(),
                        ));
                    }
                }
            };

            if lower == "deletemessage" {
                client.delete_messages(peer, &[mid]).await?;
                self.state.lock().unwrap().recent.remove(&(uid, mid));
                return Ok(Value::Bool(true));
            }

            let raw_text = params.get_str("text").unwrap_or("");
            let (body, entities) = format_message(
                raw_text,
                params.get_str("parse_mode"),
                params.get_json("entities"),
                true,
            )
            .map_err(TransportError::BadRequest)?;

            let edit_req = tl::functions::messages::EditMessage {
                no_webpage: !preview,
                invert_media: false,
                peer: peer.into(),
                id: mid,
                message: Some(body.clone()),
                media: None,
                reply_markup: buttons.map(|rm| rm.raw),
                entities: if entities.is_empty() {
                    None
                } else {
                    Some(entities)
                },
                schedule_date: None,
                schedule_repeat_period: None,
                quick_reply_shortcut_id: None,
                rich_message: None,
            };

            match client.invoke(&edit_req).await {
                Ok(updates) => {
                    let me = self.me_json();
                    if let Some(edited_raw) = extract_edited_raw_message(updates) {
                        let mut st = self.state.lock().unwrap();
                        return Ok(Self::build_raw_message_json(&mut st, uid, &edited_raw, me));
                    }
                    let mut updated = original;
                    if let Some(obj) = updated.as_object_mut() {
                        obj.insert("text".to_string(), json!(body));
                    }
                    self.state
                        .lock()
                        .unwrap()
                        .recent
                        .insert((uid, mid), updated.clone());
                    return Ok(updated);
                }
                Err(InvocationError::Rpc(ref err)) if err.name == "MESSAGE_NOT_MODIFIED" => {
                    return Ok(original);
                }
                Err(e) => return Err(TransportError::from(e)),
            }
        }

        let reply_to = parse_reply_to(params, uid)?;
        let silent = params.is_yes("disable_notification");

        if lower == "sendmessage" {
            let raw_text = params.get_str("text").unwrap_or("");
            let (body, entities) = format_message(
                raw_text,
                params.get_str("parse_mode"),
                params.get_json("entities"),
                true,
            )
            .map_err(TransportError::BadRequest)?;

            let chunks = split_text_with_entities(&body, &entities, MAX_MESSAGE_UTF16_LEN);
            let me = self.me_json();
            let mut sent: Option<Value> = None;
            let raw_markup = buttons.map(|rm| rm.raw);

            for (chunk_text, chunk_entities) in chunks {
                if chunk_text.trim().is_empty() {
                    continue;
                }
                let mut input = InputMessage::new()
                    .text(chunk_text)
                    .fmt_entities(chunk_entities)
                    .link_preview(preview)
                    .silent(silent)
                    .reply_to(reply_to);
                if let Some(ref raw) = raw_markup {
                    input = input.reply_markup(ReplyMarkup { raw: raw.clone() });
                }
                let msg = client.send_message(peer, input).await?;
                let mut st = self.state.lock().unwrap();
                sent = Some(Self::build_message_json(&mut st, uid, &msg, me.clone()));
            }
            return sent.ok_or_else(|| TransportError::BadRequest("empty message".to_string()));
        }

        // Media upload methods: sendPhoto, sendDocument, sendAudio, sendVoice, sendVideo
        let kind = &lower[4..];
        let default_ext = upload_default_ext(kind)
            .ok_or_else(|| TransportError::BadRequest("unsupported method".to_string()))?;

        let upload = resolve_upload(params, kind)
            .ok_or_else(|| TransportError::BadRequest("multipart upload required".to_string()))?;
        let mut filename = sanitize_filename(&upload.filename, kind);
        if !has_extension(&filename) {
            filename.push_str(default_ext);
        }

        let (caption, caption_entities) = format_message(
            params.get_str("caption").unwrap_or(""),
            params.get_str("parse_mode"),
            params.get_json("caption_entities"),
            false,
        )
        .map_err(TransportError::BadRequest)?;

        let mut cursor = Cursor::new(&upload.bytes);
        let uploaded = client
            .upload_stream(&mut cursor, upload.bytes.len(), filename.clone())
            .await
            .map_err(|e| TransportError::Unavailable(format!("upload failed: {e}")))?;

        let mut input = InputMessage::new()
            .text(caption)
            .fmt_entities(caption_entities)
            .silent(silent)
            .reply_to(reply_to);
        if let Some(rm) = buttons {
            input = input.reply_markup(rm);
        }
        input = match kind {
            "photo" => input.photo(uploaded),
            "document" => input.file(uploaded),
            "audio" => input.document(uploaded).attribute(Attribute::Audio {
                duration: Duration::ZERO,
                title: None,
                performer: None,
            }),
            "voice" => input.document(uploaded).attribute(Attribute::Voice {
                duration: Duration::ZERO,
                waveform: None,
            }),
            "video" => input.document(uploaded).attribute(Attribute::Video {
                round_message: false,
                supports_streaming: true,
                duration: Duration::ZERO,
                w: 0,
                h: 0,
            }),
            _ => unreachable!(),
        };

        let msg = client.send_message(peer, input).await?;
        let me = self.me_json();
        let mut st = self.state.lock().unwrap();
        Ok(Self::build_message_json(&mut st, uid, &msg, me))
    }

    fn me_json(&self) -> Value {
        self.state
            .lock()
            .unwrap()
            .me
            .clone()
            .unwrap_or_else(|| user_json_from_user(self.bot_id, self.bot_id, None))
    }
}

fn upload_default_ext(kind: &str) -> Option<&'static str> {
    match kind {
        "photo" => Some(".jpg"),
        "document" => Some(".bin"),
        "audio" => Some(".mp3"),
        "voice" => Some(".ogg"),
        "video" => Some(".mp4"),
        _ => None,
    }
}

fn resolve_upload<'a>(params: &'a Params, kind: &str) -> Option<&'a UploadedFile> {
    if let Some(file) = params.files.get(kind) {
        return Some(file);
    }
    if let Some(attach_ref) = params.get_str(kind) {
        if let Some(field_name) = attach_ref.strip_prefix("attach://") {
            return params.files.get(field_name);
        }
    }
    None
}

fn parse_reply_to(params: &Params, uid: i64) -> Result<Option<i32>, TransportError> {
    if let Some(reply) = params.get_json("reply_parameters").and_then(Value::as_object) {
        if let Some(chat_val) = reply.get("chat_id") {
            let reply_uid = match chat_val {
                Value::Number(n) => n.as_i64(),
                Value::String(s) => s.trim().parse::<i64>().ok(),
                _ => None,
            }
            .ok_or_else(|| TransportError::BadRequest("invalid reply chat_id".to_string()))?;
            if reply_uid != uid {
                return Err(TransportError::Permission("cross-chat reply".to_string()));
            }
        }
        if let Some(mid_val) = reply.get("message_id") {
            let mid = match mid_val {
                Value::Number(n) => n.as_i64(),
                Value::String(s) => s.trim().parse::<i64>().ok(),
                _ => None,
            }
            .unwrap_or(0);
            if mid > 0 {
                return Ok(i32::try_from(mid).ok());
            }
        }
    }
    let mid = params.get_i64("reply_to_message_id").unwrap_or(0);
    if mid > 0 {
        Ok(i32::try_from(mid).ok())
    } else {
        Ok(None)
    }
}

fn link_preview_enabled(params: &Params) -> bool {
    if let Some(opts) = params
        .get_json("link_preview_options")
        .and_then(Value::as_object)
    {
        if let Some(disabled) = opts.get("is_disabled") {
            return !is_yes_value(Some(disabled));
        }
    }
    !params.is_yes("disable_web_page_preview")
}

pub fn build_reply_markup(markup: Option<&Value>) -> Result<Option<ReplyMarkup>, TransportError> {
    let Some(markup) = markup else {
        return Ok(None);
    };
    let Some(obj) = markup.as_object() else {
        return Err(TransportError::BadRequest(
            "unsupported keyboard".to_string(),
        ));
    };
    let Some(rows_val) = obj.get("inline_keyboard").and_then(Value::as_array) else {
        return Err(TransportError::BadRequest(
            "unsupported keyboard".to_string(),
        ));
    };
    let mut rows = Vec::with_capacity(rows_val.len());
    for row_val in rows_val {
        let row_arr = row_val.as_array().ok_or_else(|| {
            TransportError::BadRequest("invalid inline_keyboard row".to_string())
        })?;
        let mut buttons = Vec::with_capacity(row_arr.len());
        for item in row_arr {
            let text = item
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| TransportError::BadRequest("button missing text".to_string()))?;
            if let Some(cb) = item.get("callback_data").and_then(Value::as_str) {
                buttons.push(Button::data(text, cb.as_bytes().to_vec()));
            } else if let Some(url) = item.get("url").and_then(Value::as_str) {
                buttons.push(Button::url(text, url));
            } else {
                return Err(TransportError::BadRequest("unsupported button".to_string()));
            }
        }
        rows.push(buttons);
    }
    Ok(Some(ReplyMarkup::from_buttons(&rows)))
}

fn extract_edited_raw_message(updates: tl::enums::Updates) -> Option<tl::enums::Message> {
    let tl::enums::Updates::Updates(u) = updates else {
        return None;
    };
    for upd in u.updates {
        if let tl::enums::Update::EditMessage(em) = upd {
            return Some(em.message);
        }
    }
    None
}

fn largest_photo_dims(photo: &Photo) -> (i32, i32, usize) {
    let thumbs = photo.thumbs();
    let best = thumbs.iter().max_by_key(|t| t.size());
    match best {
        Some(PhotoSize::Size(s)) => (s.width, s.height, s.size.max(0) as usize),
        Some(PhotoSize::Progressive(s)) => (
            s.width,
            s.height,
            s.sizes.iter().copied().max().unwrap_or(0).max(0) as usize,
        ),
        Some(PhotoSize::Cached(s)) => (s.width, s.height, s.bytes.len()),
        Some(other) => (0, 0, other.size()),
        None => (0, 0, 0),
    }
}

pub fn is_valid_bot_command(cmd: &str) -> bool {
    let len = cmd.len();
    (1..=32).contains(&len)
        && cmd
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn detect_extension(filename: Option<&str>, mime_type: Option<&str>) -> String {
    if let Some(name) = filename {
        if let Some(dot) = name.rfind('.') {
            let ext = &name[dot..];
            if is_safe_extension(ext) {
                return ext.to_string();
            }
        }
    }
    if let Some(mime) = mime_type {
        if let Some(exts) = mime_guess::get_mime_extensions_str(mime) {
            if let Some(first) = exts.first() {
                let candidate = format!(".{first}");
                if is_safe_extension(&candidate) {
                    return candidate;
                }
            }
        }
    }
    ".bin".to_string()
}

fn is_safe_extension(ext: &str) -> bool {
    let Some(rest) = ext.strip_prefix('.') else {
        return false;
    };
    (1..=10).contains(&rest.len()) && rest.bytes().all(|b| b.is_ascii_alphanumeric())
}

fn sanitize_filename(raw: &str, fallback: &str) -> String {
    let normalized = raw.replace('\\', "/");
    let base = normalized
        .rsplit('/')
        .next()
        .unwrap_or("")
        .trim();
    if base.is_empty() || base == "." || base == ".." {
        fallback.to_string()
    } else {
        base.to_string()
    }
}

fn has_extension(name: &str) -> bool {
    match name.rfind('.') {
        Some(dot) if dot > 0 && dot + 1 < name.len() => true,
        _ => false,
    }
}

fn file_stem(path: &str) -> Option<&str> {
    let file_name = path.rsplit('/').next()?;
    if file_name.is_empty() {
        return None;
    }
    match file_name.rfind('.') {
        Some(dot) if dot > 0 => Some(&file_name[..dot]),
        _ => Some(file_name),
    }
}

fn random_file_key() -> String {
    let mut bytes = [0u8; 18];
    getrandom::fill(&mut bytes).expect("OS RNG unavailable");
    URL_SAFE_NO_PAD.encode(bytes)
}

fn chat_json(uid: i64) -> Value {
    json!({
        "id": uid,
        "type": "private",
    })
}

fn user_json_from_user(uid: i64, bot_id: i64, source: Option<&User>) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), json!(uid));
    obj.insert("is_bot".to_string(), json!(uid == bot_id));
    obj.insert("first_name".to_string(), json!(uid.to_string()));
    if let Some(u) = source {
        if u.id().bare_id_unchecked() == uid {
            if let Some(first) = u.first_name().filter(|s| !s.is_empty()) {
                obj.insert("first_name".to_string(), json!(first));
            }
            if let Some(last) = u.last_name().filter(|s| !s.is_empty()) {
                obj.insert("last_name".to_string(), json!(last));
            }
            if let Some(username) = u.username().filter(|s| !s.is_empty()) {
                obj.insert("username".to_string(), json!(username));
            }
        }
    }
    Value::Object(obj)
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

const MAX_RICH_DEPTH: usize = 32;

fn push_rich_sep(out: &mut String) {
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
}

fn append_tl_rich_text(out: &mut String, rt: &tl::enums::RichText, depth: usize) {
    if depth >= MAX_RICH_DEPTH {
        return;
    }
    match rt {
        tl::enums::RichText::TextEmpty => {}
        tl::enums::RichText::TextPlain(v) => out.push_str(&v.text),
        tl::enums::RichText::TextBold(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextItalic(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextUnderline(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextStrike(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextFixed(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextSubscript(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextSuperscript(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextMarked(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextAnchor(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextSpoiler(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextMention(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextHashtag(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextBotCommand(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextCashtag(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextAutoUrl(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextAutoEmail(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextAutoPhone(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextBankCard(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextMentionName(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextDate(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextDiff(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextButton(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextTonAddress(v) => append_tl_rich_text(out, &v.text, depth + 1),
        tl::enums::RichText::TextEmail(v) => {
            let start = out.len();
            append_tl_rich_text(out, &v.text, depth + 1);
            if out.len() == start {
                out.push_str(&v.email);
            }
        }
        tl::enums::RichText::TextPhone(v) => {
            let start = out.len();
            append_tl_rich_text(out, &v.text, depth + 1);
            if out.len() == start {
                out.push_str(&v.phone);
            }
        }
        tl::enums::RichText::TextUrl(v) => {
            let start = out.len();
            append_tl_rich_text(out, &v.text, depth + 1);
            let rendered = &out[start..];
            if !v.url.is_empty() {
                if rendered.is_empty() {
                    out.push_str(&v.url);
                } else if rendered != v.url {
                    out.push_str(" (");
                    out.push_str(&v.url);
                    out.push(')');
                }
            }
        }
        tl::enums::RichText::TextMath(v) => out.push_str(&v.source),
        tl::enums::RichText::TextCustomEmoji(v) => out.push_str(&v.alt),
        tl::enums::RichText::TextConcat(v) => {
            for item in &v.texts {
                append_tl_rich_text(out, item, depth + 1);
            }
        }
        tl::enums::RichText::TextImage(_) => {}
    }
}

fn append_tl_page_caption(out: &mut String, cap: &tl::enums::PageCaption, depth: usize) {
    let tl::enums::PageCaption::Caption(c) = cap;
    let mut tmp = String::new();
    append_tl_rich_text(&mut tmp, &c.text, depth + 1);
    let mut cred = String::new();
    append_tl_rich_text(&mut cred, &c.credit, depth + 1);
    if !cred.is_empty() {
        if !tmp.is_empty() {
            tmp.push_str(" — ");
        }
        tmp.push_str(&cred);
    }
    if !tmp.is_empty() {
        push_rich_sep(out);
        out.push_str(&tmp);
    }
}

fn append_tl_page_blocks(out: &mut String, blocks: &[tl::enums::PageBlock], depth: usize) {
    if depth >= MAX_RICH_DEPTH {
        return;
    }
    for blk in blocks {
        append_tl_page_block(out, blk, depth + 1);
    }
}

fn append_tl_page_block(out: &mut String, blk: &tl::enums::PageBlock, depth: usize) {
    if depth >= MAX_RICH_DEPTH {
        return;
    }
    match blk {
        tl::enums::PageBlock::Unsupported | tl::enums::PageBlock::Anchor(_) => {}
        tl::enums::PageBlock::Divider => {
            push_rich_sep(out);
            out.push_str("---");
        }
        tl::enums::PageBlock::Paragraph(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Title(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Subtitle(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Header(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Subheader(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Footer(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Kicker(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Thinking(v) => append_tl_text_block(out, &v.text, depth),
        tl::enums::PageBlock::Heading1(v) => append_tl_heading(out, 1, &v.text, depth),
        tl::enums::PageBlock::Heading2(v) => append_tl_heading(out, 2, &v.text, depth),
        tl::enums::PageBlock::Heading3(v) => append_tl_heading(out, 3, &v.text, depth),
        tl::enums::PageBlock::Heading4(v) => append_tl_heading(out, 4, &v.text, depth),
        tl::enums::PageBlock::Heading5(v) => append_tl_heading(out, 5, &v.text, depth),
        tl::enums::PageBlock::Heading6(v) => append_tl_heading(out, 6, &v.text, depth),
        tl::enums::PageBlock::Preformatted(v) => {
            let mut tmp = String::new();
            append_tl_rich_text(&mut tmp, &v.text, depth + 1);
            if !tmp.is_empty() {
                push_rich_sep(out);
                out.push_str("```");
                out.push_str(&v.language);
                out.push('\n');
                out.push_str(&tmp);
                if !tmp.ends_with('\n') {
                    out.push('\n');
                }
                out.push_str("```");
            }
        }
        tl::enums::PageBlock::Math(v) => {
            if !v.source.is_empty() {
                push_rich_sep(out);
                out.push_str(&v.source);
            }
        }
        tl::enums::PageBlock::List(v) => {
            for item in &v.items {
                let (checkbox, checked, body) = match item {
                    tl::enums::PageListItem::Text(it) => {
                        let mut b = String::new();
                        append_tl_rich_text(&mut b, &it.text, depth + 1);
                        (it.checkbox, it.checked, b)
                    }
                    tl::enums::PageListItem::Blocks(it) => {
                        let mut b = String::new();
                        append_tl_page_blocks(&mut b, &it.blocks, depth + 1);
                        (it.checkbox, it.checked, b)
                    }
                };
                if body.is_empty() {
                    continue;
                }
                push_rich_sep(out);
                if checkbox {
                    out.push_str(if checked { "[x] " } else { "[ ] " });
                } else {
                    out.push_str("- ");
                }
                out.push_str(&body);
            }
        }
        tl::enums::PageBlock::OrderedList(v) => {
            let mut auto_num = v.start.unwrap_or(1);
            for item in &v.items {
                let (checkbox, checked, num_opt, val_opt, body) = match item {
                    tl::enums::PageListOrderedItem::Text(it) => {
                        let mut b = String::new();
                        append_tl_rich_text(&mut b, &it.text, depth + 1);
                        (it.checkbox, it.checked, it.num.as_deref(), it.value, b)
                    }
                    tl::enums::PageListOrderedItem::Blocks(it) => {
                        let mut b = String::new();
                        append_tl_page_blocks(&mut b, &it.blocks, depth + 1);
                        (it.checkbox, it.checked, it.num.as_deref(), it.value, b)
                    }
                };
                if body.is_empty() {
                    continue;
                }
                push_rich_sep(out);
                if checkbox {
                    out.push_str(if checked { "[x] " } else { "[ ] " });
                } else if let Some(lbl) = num_opt.map(str::trim).filter(|s| !s.is_empty()) {
                    out.push_str(lbl);
                    if !lbl.ends_with('.') && !lbl.ends_with(')') {
                        out.push('.');
                    }
                    out.push(' ');
                } else {
                    let n = val_opt.unwrap_or(auto_num);
                    out.push_str(&format!("{n}. "));
                }
                out.push_str(&body);
                auto_num = auto_num.saturating_add(1);
            }
        }
        tl::enums::PageBlock::Blockquote(v) => {
            let mut inner = String::new();
            append_tl_rich_text(&mut inner, &v.text, depth + 1);
            let mut cap = String::new();
            append_tl_rich_text(&mut cap, &v.caption, depth + 1);
            if !cap.is_empty() {
                push_rich_sep(&mut inner);
                inner.push_str("— ");
                inner.push_str(&cap);
            }
            if !inner.is_empty() {
                push_rich_sep(out);
                for (i, line) in inner.lines().enumerate() {
                    if i > 0 {
                        out.push('\n');
                    }
                    out.push_str("> ");
                    out.push_str(line);
                }
            }
        }
        tl::enums::PageBlock::BlockquoteBlocks(v) => {
            let mut inner = String::new();
            append_tl_page_blocks(&mut inner, &v.blocks, depth + 1);
            let mut cap = String::new();
            append_tl_rich_text(&mut cap, &v.caption, depth + 1);
            if !cap.is_empty() {
                push_rich_sep(&mut inner);
                inner.push_str("— ");
                inner.push_str(&cap);
            }
            if !inner.is_empty() {
                push_rich_sep(out);
                for (i, line) in inner.lines().enumerate() {
                    if i > 0 {
                        out.push('\n');
                    }
                    out.push_str("> ");
                    out.push_str(line);
                }
            }
        }
        tl::enums::PageBlock::Pullquote(v) => {
            let mut inner = String::new();
            append_tl_rich_text(&mut inner, &v.text, depth + 1);
            let mut cap = String::new();
            append_tl_rich_text(&mut cap, &v.caption, depth + 1);
            if !cap.is_empty() {
                if !inner.is_empty() {
                    inner.push_str(" — ");
                }
                inner.push_str(&cap);
            }
            if !inner.is_empty() {
                push_rich_sep(out);
                out.push_str("> ");
                out.push_str(&inner);
            }
        }
        tl::enums::PageBlock::Details(v) => {
            let mut title = String::new();
            append_tl_rich_text(&mut title, &v.title, depth + 1);
            if !title.is_empty() {
                push_rich_sep(out);
                out.push_str(&title);
            }
            append_tl_page_blocks(out, &v.blocks, depth + 1);
        }
        tl::enums::PageBlock::Table(v) => {
            let mut title = String::new();
            append_tl_rich_text(&mut title, &v.title, depth + 1);
            if !title.is_empty() {
                push_rich_sep(out);
                out.push_str(&title);
            }
            for row in &v.rows {
                let tl::enums::PageTableRow::Row(r) = row;
                let mut row_s = String::new();
                for (i, cell) in r.cells.iter().enumerate() {
                    let tl::enums::PageTableCell::Cell(c) = cell;
                    if i > 0 {
                        row_s.push_str(" | ");
                    }
                    if let Some(ref txt) = c.text {
                        append_tl_rich_text(&mut row_s, txt, depth + 1);
                    }
                }
                if !row_s.is_empty() {
                    push_rich_sep(out);
                    out.push_str(&row_s);
                }
            }
        }
        tl::enums::PageBlock::Collage(v) => {
            append_tl_page_blocks(out, &v.items, depth + 1);
            append_tl_page_caption(out, &v.caption, depth);
        }
        tl::enums::PageBlock::Slideshow(v) => {
            append_tl_page_blocks(out, &v.items, depth + 1);
            append_tl_page_caption(out, &v.caption, depth);
        }
        tl::enums::PageBlock::Cover(v) => append_tl_page_block(out, &v.cover, depth + 1),
        tl::enums::PageBlock::EmbedPost(v) => {
            append_tl_page_blocks(out, &v.blocks, depth + 1);
            append_tl_page_caption(out, &v.caption, depth);
        }
        tl::enums::PageBlock::Photo(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::Video(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::Audio(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::Document(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::Embed(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::Map(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::InputPageBlockMap(v) => append_tl_page_caption(out, &v.caption, depth),
        tl::enums::PageBlock::AuthorDate(v) => {
            let mut tmp = String::new();
            append_tl_rich_text(&mut tmp, &v.author, depth + 1);
            if !tmp.is_empty() {
                push_rich_sep(out);
                out.push_str(&tmp);
            }
        }
        tl::enums::PageBlock::Channel(_)
        | tl::enums::PageBlock::RelatedArticles(_)
        | tl::enums::PageBlock::ButtonRow(_) => {}
    }
}

fn append_tl_text_block(out: &mut String, rt: &tl::enums::RichText, depth: usize) {
    let mut tmp = String::new();
    append_tl_rich_text(&mut tmp, rt, depth + 1);
    if !tmp.is_empty() {
        push_rich_sep(out);
        out.push_str(&tmp);
    }
}

fn append_tl_heading(out: &mut String, level: usize, rt: &tl::enums::RichText, depth: usize) {
    let mut tmp = String::new();
    append_tl_rich_text(&mut tmp, rt, depth + 1);
    if !tmp.is_empty() {
        push_rich_sep(out);
        for _ in 0..level.clamp(1, 6) {
            out.push('#');
        }
        out.push(' ');
        out.push_str(&tmp);
    }
}

fn extract_tl_rich_message_text(rm: &tl::enums::RichMessage) -> String {
    let tl::enums::RichMessage::Message(m) = rm;
    let mut out = String::new();
    append_tl_page_blocks(&mut out, &m.blocks, 0);
    out
}

#[cfg(test)]
mod rich_message_tests {
    use super::*;

    #[test]
    fn extracts_paragraph_and_ordered_list_from_tl_rich_message() {
        let rm = tl::enums::RichMessage::Message(tl::types::RichMessage {
            rtl: false,
            part: false,
            blocks: vec![
                tl::enums::PageBlock::Paragraph(tl::types::PageBlockParagraph {
                    text: tl::enums::RichText::TextConcat(tl::types::TextConcat {
                        texts: vec![
                            tl::enums::RichText::TextCustomEmoji(tl::types::TextCustomEmoji {
                                document_id: 1,
                                alt: "🎙".to_string(),
                            }),
                            tl::enums::RichText::TextPlain(tl::types::TextPlain {
                                text: " Plan:".to_string(),
                            }),
                        ],
                    }),
                }),
                tl::enums::PageBlock::OrderedList(tl::types::PageBlockOrderedList {
                    reversed: false,
                    start: Some(1),
                    r#type: None,
                    items: vec![
                        tl::enums::PageListOrderedItem::Text(tl::types::PageListOrderedItemText {
                            checkbox: false,
                            checked: false,
                            num: Some("1".to_string()),
                            text: tl::enums::RichText::TextPlain(tl::types::TextPlain {
                                text: "First item".to_string(),
                            }),
                            value: Some(1),
                            r#type: None,
                        }),
                        tl::enums::PageListOrderedItem::Blocks(tl::types::PageListOrderedItemBlocks {
                            checkbox: false,
                            checked: false,
                            num: Some("2.".to_string()),
                            blocks: vec![tl::enums::PageBlock::Paragraph(tl::types::PageBlockParagraph {
                                text: tl::enums::RichText::TextBold(Box::new(tl::types::TextBold {
                                    text: tl::enums::RichText::TextPlain(tl::types::TextPlain {
                                        text: "Second item".to_string(),
                                    }),
                                })),
                            })],
                            value: Some(2),
                            r#type: None,
                        }),
                    ],
                }),
            ],
            photos: vec![],
            documents: vec![],
        });

        assert_eq!(
            extract_tl_rich_message_text(&rm),
            "🎙 Plan:\n1. First item\n2. Second item"
        );
    }
}
