use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use grammers_session::types::{ChannelState, DcOption, PeerId, PeerInfo, UpdateState, UpdatesState};
use grammers_session::{BoxFuture, Session, SessionData};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct PersistedSession {
    home_dc: i32,
    dc_options: Vec<DcOption>,
    peer_infos: Vec<PeerInfo>,
    updates_state: UpdatesState,
}

impl From<&SessionData> for PersistedSession {
    fn from(data: &SessionData) -> Self {
        Self {
            home_dc: data.home_dc,
            dc_options: data.dc_options.values().cloned().collect(),
            peer_infos: data.peer_infos.values().cloned().collect(),
            updates_state: data.updates_state.clone(),
        }
    }
}

impl From<PersistedSession> for SessionData {
    fn from(p: PersistedSession) -> Self {
        let mut defaults = SessionData::default();
        defaults.home_dc = p.home_dc;
        for opt in p.dc_options {
            defaults.dc_options.insert(opt.id, opt);
        }
        let mut peer_infos = HashMap::with_capacity(p.peer_infos.len());
        for info in p.peer_infos {
            peer_infos.insert(info.id(), info);
        }
        defaults.peer_infos = peer_infos;
        defaults.updates_state = p.updates_state;
        defaults
    }
}

#[derive(Debug)]
pub enum FileSessionError {
    Poisoned,
    Io(std::io::Error),
    Serde(serde_json::Error),
}

impl fmt::Display for FileSessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Poisoned => write!(f, "session lock poisoned"),
            Self::Io(e) => write!(f, "session io error: {e}"),
            Self::Serde(e) => write!(f, "session codec error: {e}"),
        }
    }
}

impl std::error::Error for FileSessionError {}

/// Lightweight, atomic-write JSON file storage for `grammers-session`.
/// Avoids pulling in `libsql` so the binary stays tiny, low-RAM, and trivially cross-compilable.
pub struct FileSession {
    path: PathBuf,
    data: Mutex<SessionData>,
}

impl FileSession {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, FileSessionError> {
        let path = path.into();
        let data = if path.exists() {
            match fs::read(&path) {
                Ok(bytes) if !bytes.is_empty() => {
                    match serde_json::from_slice::<PersistedSession>(&bytes) {
                        Ok(persisted) => SessionData::from(persisted),
                        Err(_) => SessionData::default(),
                    }
                }
                _ => SessionData::default(),
            }
        } else {
            SessionData::default()
        };
        Ok(Self {
            path,
            data: Mutex::new(data),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn lock_data(&self) -> Result<MutexGuard<'_, SessionData>, FileSessionError> {
        self.data.lock().map_err(|_| FileSessionError::Poisoned)
    }

    pub fn save(&self) -> Result<(), FileSessionError> {
        let data = self.lock_data()?;
        Self::write_atomic(&self.path, &data)
    }

    fn write_atomic(path: &Path, data: &SessionData) -> Result<(), FileSessionError> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(FileSessionError::Io)?;
            }
        }
        let persisted = PersistedSession::from(data);
        let bytes = serde_json::to_vec(&persisted).map_err(FileSessionError::Serde)?;
        let tmp_path = PathBuf::from(format!("{}.tmp", path.display()));
        {
            let mut f = fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .mode(0o600)
                .open(&tmp_path)
                .map_err(FileSessionError::Io)?;
            f.write_all(&bytes).map_err(FileSessionError::Io)?;
            f.sync_all().map_err(FileSessionError::Io)?;
        }
        fs::rename(&tmp_path, path).map_err(FileSessionError::Io)?;
        Ok(())
    }
}

impl Session for FileSession {
    type Error = FileSessionError;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.lock_data()?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.lock_data()?;
            data.home_dc = dc_id;
            Self::write_atomic(&self.path, &data)?;
            Ok(())
        })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self.lock_data()?.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            let mut data = self.lock_data()?;
            let should_persist = dc_option.auth_key.is_some();
            data.dc_options.insert(dc_option.id, dc_option);
            if should_persist {
                Self::write_atomic(&self.path, &data)?;
            }
            Ok(())
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.peer_infos.get(&peer).cloned()) })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.lock_data()?;
            let is_new = !data.peer_infos.contains_key(&peer.id());
            let is_self = matches!(
                peer,
                PeerInfo::User {
                    is_self: Some(true),
                    ..
                }
            );
            data.peer_infos
                .entry(peer.id())
                .or_insert_with(|| peer.clone())
                .extend_info(&peer);
            if is_new || is_self {
                let _ = Self::write_atomic(&self.path, &data);
            }
            Ok(())
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.updates_state.clone()) })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut data = self.lock_data()?;
            match update {
                UpdateState::All(updates_state) => {
                    data.updates_state = updates_state;
                }
                UpdateState::Primary { pts, date, seq } => {
                    data.updates_state.pts = pts;
                    data.updates_state.date = date;
                    data.updates_state.seq = seq;
                }
                UpdateState::Secondary { qts } => {
                    data.updates_state.qts = qts;
                }
                UpdateState::Channel { id, pts } => {
                    data.updates_state.channels.retain(|c| c.id != id);
                    data.updates_state.channels.push(ChannelState { id, pts });
                }
            }
            let _ = Self::write_atomic(&self.path, &data);
            Ok(())
        })
    }
}
