//! Spotify upstream adapter for the CPPlayer SDK provider.
//!
//! Audio is decrypted by librespot and exposed to the host as a loopback WAV
//! stream. The SDK contract only accepts HTTP(S) media URLs, and Spotify's
//! encrypted CDN URLs cannot be played without librespot's session keys.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use librespot_core::authentication::Credentials;
use librespot_core::config::SessionConfig;
use librespot_core::session::Session;
use librespot_core::spotify_id::SpotifyId;
use librespot_core::spotify_uri::SpotifyUri;
use librespot_metadata::Lyrics as SpotifyLyrics;
use librespot_playback::audio_backend::Sink;
use librespot_playback::config::{Bitrate, PlayerConfig};
use librespot_playback::mixer::NoOpVolume;
use librespot_playback::player::{Player, PlayerEvent};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};

use super::cache::{
    DEFAULT_COOLDOWN_SECS, InflightRole, SHORT_RETRY_MAX_SECS, SharedCache, parse_retry_after_secs,
};
use super::models::*;
use super::spclient_catalog;
use crate::stream::{
    StreamSink, TrackStream, pcm_offset_for_ms, pcm_position_ms, stream_total_bytes,
};

const WEB_API: &str = "https://api.spotify.com/v1";
const DEVICE_AUTH_URL: &str = "https://accounts.spotify.com/oauth2/device/authorize";
const TOKEN_URL: &str = "https://accounts.spotify.com/api/token";
const DEVICE_CLIENT_ID: &str = "65b708073fc0480ea92a077233ca87bd";
const OAUTH_SCOPES: &[&str] = &[
    "streaming",
    "user-read-private",
    "user-read-email",
    "playlist-read-private",
    "playlist-read-collaborative",
    "user-library-read",
    "user-follow-read",
    "user-read-playback-state",
];

/// Spotify Web API rejects page sizes above 50 for the catalog endpoints used
/// here. The SDK allows up to 500, so requests are clamped instead of failing.
const SPOTIFY_PAGE_LIMIT: i32 = 50;
/// The SDK wire format permits at most 500 items per list.
const MAX_ALBUM_TRACKS: usize = 500;
/// Each slot owns a librespot player and one pre-sized WAV slice. Keep enough
/// headroom for the current track plus host preloading without unbounded growth.
const MAX_PLAYBACK_SLOTS: usize = 4;
/// Reuse a slice while the requested offset is buffered or within one
/// backpressure window. A real seek retires the slot so decoding starts at the
/// new position instead of waiting for the old Player to reach it.
const SEEK_REUSE_WINDOW_BYTES: u64 = 1 << 20;
static STREAM_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub struct ProviderError {
    pub category: &'static str,
    pub message: String,
}

impl ProviderError {
    pub fn new(category: &'static str, message: impl Into<String>) -> Self {
        Self {
            category,
            message: truncate(&message.into(), 4096),
        }
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new("Unsupported", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new("NotFound", message)
    }

    pub fn auth(message: impl Into<String>) -> Self {
        Self::new("Authentication", message)
    }

    pub fn network(message: impl Into<String>) -> Self {
        Self::new("Network", message)
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new("InvalidResponse", message)
    }

    pub fn runtime(message: impl Into<String>) -> Self {
        Self::new("Runtime", message)
    }

    pub fn cancelled() -> Self {
        Self::new("Timeout", "Operation cancelled")
    }

    pub fn into_failure(self) -> Failure {
        Failure {
            category: self.category.to_string(),
            message: self.message,
        }
    }
}

fn truncate(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        value.to_owned()
    } else {
        value.chars().take(max).collect()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StoredCredential {
    #[serde(default)]
    pub v: i32,
    #[serde(rename = "accessToken", default)]
    pub access_token: String,
    #[serde(rename = "refreshToken", default)]
    pub refresh_token: String,
    #[serde(rename = "expiresAt", default)]
    pub expires_at_epoch_ms: i64,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(rename = "userId", default)]
    pub user_id: Option<String>,
    #[serde(rename = "displayName", default)]
    pub display_name: Option<String>,
    #[serde(rename = "avatarUrl", default)]
    pub avatar_url: Option<String>,
}

impl Drop for SpotifySession {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.temp_dir);
    }
}

impl StoredCredential {
    pub fn parse(raw: Option<&str>) -> Option<Self> {
        let raw = raw?.trim();
        if raw.is_empty() {
            return None;
        }
        serde_json::from_str::<Self>(raw)
            .ok()
            .filter(|c| !c.access_token.is_empty() || !c.refresh_token.is_empty())
    }

    pub fn is_expired(&self) -> bool {
        self.expires_at_epoch_ms > 0
            && now_epoch_ms().saturating_add(60_000) >= self.expires_at_epoch_ms
    }

    pub fn encode(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub stream_port: u16,
    pub proxy: Option<String>,
    pub web_client_id: Option<String>,
    pub web_client_secret: Option<String>,
}

impl Settings {
    pub fn parse(raw: Option<&str>) -> Self {
        let mut settings = Self {
            stream_port: 0,
            proxy: None,
            web_client_id: None,
            web_client_secret: None,
        };
        let Some(value) = raw.and_then(|s| serde_json::from_str::<Value>(s).ok()) else {
            return settings;
        };
        if let Some(port) = value
            .get("stream_port")
            .or_else(|| value.get("streamPort"))
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            })
        {
            settings.stream_port = port.min(u16::MAX as u64) as u16;
        }
        settings.proxy = value
            .get("proxy")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| {
                let valid = url::Url::parse(s)
                    .ok()
                    .filter(|url| matches!(url.scheme(), "http" | "https"))
                    .and_then(|url| url.host_str().map(str::to_owned))
                    .is_some();
                if valid {
                    Some(s.to_owned())
                } else {
                    log::warn!(
                        "ignoring Spotify proxy setting with an unsupported URL or scheme; use http:// or https://"
                    );
                    None
                }
            });
        settings.web_client_id = value
            .get("web_client_id")
            .or_else(|| value.get("webClientId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        settings.web_client_secret = value
            .get("web_client_secret")
            .or_else(|| value.get("webClientSecret"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        settings
    }

    pub fn custom_web_app(&self) -> Option<(&str, &str)> {
        match (
            self.web_client_id.as_deref(),
            self.web_client_secret.as_deref(),
        ) {
            (Some(id), Some(secret)) => Some((id, secret)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
struct PendingLogin {
    device_code: String,
    expires_at_ms: i64,
    credential: Option<StoredCredential>,
}

static PENDING_LOGINS: OnceLock<Mutex<HashMap<String, PendingLogin>>> = OnceLock::new();

fn pending_logins() -> &'static Mutex<HashMap<String, PendingLogin>> {
    PENDING_LOGINS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn prune_pending_logins(now_ms: i64) {
    pending_logins()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .retain(|_, pending| pending.expires_at_ms > now_ms);
}

fn clear_pending_logins() {
    pending_logins()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quality {
    Q96,
    Q160,
    Q320,
}

impl Quality {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "ogg96" | "96" | "standard" | "low" => Some(Self::Q96),
            "ogg160" | "160" | "higher" | "high" => Some(Self::Q160),
            "ogg320" | "320" | "exhigh" | "veryhigh" => Some(Self::Q320),
            _ => None,
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Self::Q96 => "ogg96",
            Self::Q160 => "ogg160",
            Self::Q320 => "ogg320",
        }
    }

    pub fn bitrate(self) -> i32 {
        match self {
            Self::Q96 => 96_000,
            Self::Q160 => 160_000,
            Self::Q320 => 320_000,
        }
    }

    fn player_bitrate(self) -> Bitrate {
        match self {
            Self::Q96 => Bitrate::Bitrate96,
            Self::Q160 => Bitrate::Bitrate160,
            Self::Q320 => Bitrate::Bitrate320,
        }
    }
}

#[derive(Clone)]
struct StreamState {
    inner: Arc<StreamInner>,
}

struct StreamInner {
    owner: Weak<SpotifySession>,
    port: AtomicU16,
}

/// One librespot player and its own sink target. A session may need the
/// current track and a preloaded/next track at the same time, so they must not
/// share a mutable "current stream" slot.
struct PlaybackSlot {
    track_id: String,
    cell: Arc<Mutex<Option<Arc<TrackStream>>>>,
    player: Arc<Player>,
    closed: Arc<AtomicBool>,
    last_used_ms: AtomicU64,
}

impl PlaybackSlot {
    fn new(
        session: &Session,
        runtime: &tokio::runtime::Handle,
        track_id: &str,
        quality: Quality,
        session_closed: Arc<AtomicBool>,
    ) -> Self {
        let cell = Arc::new(Mutex::new(None));
        let sink_cell = cell.clone();
        let player_config = PlayerConfig {
            bitrate: quality.player_bitrate(),
            ..Default::default()
        };
        let player = Player::new(
            player_config,
            session.clone(),
            Box::new(NoOpVolume),
            move || -> Box<dyn Sink> { Box::new(StreamSink::new(sink_cell.clone())) },
        );
        let mut events = player.get_player_event_channel();
        let slot_closed = Arc::new(AtomicBool::new(false));
        let event_closed = slot_closed.clone();
        let event_cell = cell.clone();
        let expected_track = track_id.to_string();
        runtime.spawn(async move {
            while let Some(event) = events.recv().await {
                if event_closed.load(Ordering::SeqCst) || session_closed.load(Ordering::SeqCst) {
                    break;
                }
                match event {
                    PlayerEvent::EndOfTrack { track_id, .. }
                    | PlayerEvent::Stopped { track_id, .. } => {
                        if track_id.to_id() == expected_track {
                            if let Some(stream) = event_cell
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .as_ref()
                            {
                                stream.finish();
                            }
                        }
                    }
                    PlayerEvent::Unavailable { track_id, .. } => {
                        if track_id.to_id() == expected_track {
                            if let Some(stream) = event_cell
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .as_ref()
                            {
                                stream.mark_failed();
                            }
                        }
                    }
                    _ => {}
                }
            }
        });
        Self {
            track_id: track_id.to_string(),
            cell,
            player,
            closed: slot_closed,
            last_used_ms: AtomicU64::new(now_epoch_ms() as u64),
        }
    }

    fn touch(&self) {
        self.last_used_ms
            .store(now_epoch_ms() as u64, Ordering::Relaxed);
    }

    fn current_stream(&self) -> Option<Arc<TrackStream>> {
        self.cell
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn take_stream(&self) -> Option<Arc<TrackStream>> {
        self.cell
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }

    fn play_from(
        &self,
        temp_dir: &Path,
        duration_ms: i64,
        absolute_start: u64,
    ) -> Result<Arc<TrackStream>, ProviderError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(ProviderError::runtime("Playback slot is closed"));
        }
        if let Some(old) = self.take_stream() {
            old.finish();
        }
        let duration_ms = i32::try_from(duration_ms).unwrap_or(i32::MAX);
        // Start the decoder at the exact millisecond that maps to the requested
        // byte offset, then label the slice with that same mapping. Rounding
        // the other way would make the slice's first bytes older than its
        // declared offset.
        let position_ms = pcm_position_ms(absolute_start);
        let stream_start = pcm_offset_for_ms(position_ms);
        let stream = TrackStream::create(temp_dir, &self.track_id, duration_ms, stream_start)
            .map_err(|error| ProviderError::runtime(format!("Create audio stream: {error}")))?;
        *self
            .cell
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(stream.clone());
        let uri = SpotifyUri::Track {
            id: SpotifyId::from_base62(&self.track_id)
                .map_err(|_| ProviderError::invalid("Invalid Spotify track ID"))?,
        };
        self.player.load(uri, true, position_ms);
        Ok(stream)
    }

    fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.player.stop();
        if let Some(stream) = self.take_stream() {
            stream.finish();
        }
    }
}

pub struct SpotifySession {
    pub provider_id: String,
    pub account_id: String,
    settings: Settings,
    credential: Mutex<Option<StoredCredential>>,
    custom_app_token: AsyncMutex<Option<TokenResponse>>,
    runtime: tokio::runtime::Runtime,
    http: reqwest::Client,
    session: AsyncMutex<Option<Session>>,
    playback: AsyncMutex<HashMap<String, Arc<PlaybackSlot>>>,
    temp_dir: PathBuf,
    stream_state: StreamState,
    server_shutdown: AsyncMutex<Option<oneshot::Sender<()>>>,
    cancel_epoch: AtomicU64,
    cancel_notify: Notify,
    closed: Arc<AtomicBool>,
}

impl SpotifySession {
    pub fn create(
        provider_id: String,
        account_id: String,
        credential: Option<String>,
        settings_json: Option<String>,
        temp_root: Option<PathBuf>,
    ) -> Result<Arc<Self>, ProviderError> {
        let settings = Settings::parse(settings_json.as_deref());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| ProviderError::runtime(format!("tokio runtime: {e}")))?;
        let mut http_builder = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("CPPlayer-Spotify/0.2");
        if let Some(proxy) = settings.proxy.as_deref() {
            match reqwest::Proxy::all(proxy) {
                Ok(proxy) => http_builder = http_builder.proxy(proxy),
                Err(error) => log::warn!("ignoring invalid Spotify proxy setting: {error}"),
            }
        }
        let http = http_builder
            .build()
            .map_err(|e| ProviderError::runtime(format!("http client: {e}")))?;
        let credential = StoredCredential::parse(credential.as_deref());
        let temp_dir = stream_temp_dir(temp_root.as_deref())?;
        let session = Arc::new_cyclic(|weak| {
            let state = StreamState {
                inner: Arc::new(StreamInner {
                    owner: weak.clone(),
                    port: AtomicU16::new(0),
                }),
            };
            Self {
                provider_id,
                account_id,
                settings,
                credential: Mutex::new(credential),
                custom_app_token: AsyncMutex::new(None),
                runtime,
                http,
                session: AsyncMutex::new(None),
                playback: AsyncMutex::new(HashMap::new()),
                temp_dir,
                stream_state: state,
                server_shutdown: AsyncMutex::new(None),
                cancel_epoch: AtomicU64::new(0),
                cancel_notify: Notify::new(),
                closed: Arc::new(AtomicBool::new(false)),
            }
        });
        Ok(session)
    }

    pub fn runtime(&self) -> &tokio::runtime::Runtime {
        &self.runtime
    }

    fn is_cancelled(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    pub fn cancel(&self) {
        self.cancel_epoch.fetch_add(1, Ordering::SeqCst);
        self.cancel_notify.notify_waiters();
    }

    pub fn cancel_epoch(&self) -> u64 {
        self.cancel_epoch.load(Ordering::SeqCst)
    }

    /// Resolves once [cancel] is called after `epoch` was observed.
    pub async fn cancelled(&self, epoch: u64) {
        loop {
            let notified = self.cancel_notify.notified();
            if self.cancel_epoch.load(Ordering::SeqCst) != epoch {
                return;
            }
            notified.await;
        }
    }

    pub fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.cancel();
        let _ = self.runtime.block_on(async {
            if let Some(tx) = self.server_shutdown.lock().await.take() {
                let _ = tx.send(());
            }
            self.close_playback_slots().await;
            *self.session.lock().await = None;
        });
        let _ = std::fs::remove_dir_all(&self.temp_dir);
    }

    fn credential(&self) -> Option<StoredCredential> {
        self.credential.lock().ok().and_then(|c| c.clone())
    }

    fn set_credential(&self, value: Option<StoredCredential>) {
        if let Ok(mut guard) = self.credential.lock() {
            *guard = value;
        }
    }

    async fn access_token(&self) -> Result<String, ProviderError> {
        let Some(mut credential) = self.credential() else {
            return Err(ProviderError::auth("Not logged in"));
        };
        if credential.access_token.is_empty() || credential.is_expired() {
            if credential.refresh_token.is_empty() {
                return Err(ProviderError::auth(
                    "Spotify credential has expired; sign in again",
                ));
            }
            let refreshed = refresh_access_token(&self.http, &credential.refresh_token).await?;
            credential.access_token = refreshed.access_token;
            credential.expires_at_epoch_ms = refreshed.expires_at_epoch_ms;
            if !refreshed.refresh_token.is_empty() {
                credential.refresh_token = refreshed.refresh_token;
            }
            self.set_credential(Some(credential.clone()));
        }
        Ok(credential.access_token)
    }

    async fn ensure_session(&self) -> Result<Session, ProviderError> {
        {
            let guard = self.session.lock().await;
            if let Some(session) = guard.as_ref() {
                return Ok(session.clone());
            }
        }
        let token = self.access_token().await?;
        let session = self.connect_session(token).await?;
        *self.session.lock().await = Some(session.clone());
        Ok(session)
    }

    async fn connect_session(&self, token: String) -> Result<Session, ProviderError> {
        let mut config = SessionConfig::default();
        config.client_id = DEVICE_CLIENT_ID.to_string();
        if let Some(proxy) = self
            .settings
            .proxy
            .as_deref()
            .and_then(|s| url::Url::parse(s).ok())
        {
            config.proxy = Some(proxy);
        }
        let session = Session::new(config, None);
        session
            .connect(Credentials::with_access_token(token), false)
            .await
            .map_err(|error| {
                log::debug!("Spotify session connect failed: {error}");
                ProviderError::auth("Spotify session connection failed")
            })?;
        Ok(session)
    }

    async fn prepare_stream(
        &self,
        track_id: &str,
        quality: Quality,
        absolute_start: u64,
    ) -> Result<Arc<TrackStream>, ProviderError> {
        let track = self.get_track(track_id).await?;
        if track.durationMs <= 0 {
            return Err(ProviderError::invalid("Spotify track duration is invalid"));
        }
        let session = self.ensure_session().await?;
        let key = format!("{track_id}|{}", quality.key());
        let mut playback = self.playback.lock().await;
        if let Some(slot) = playback.get(&key) {
            if let Some(stream) = slot.current_stream() {
                if stream.covers(absolute_start)
                    && !slot.player.is_invalid()
                    && absolute_start <= stream.generated().saturating_add(SEEK_REUSE_WINDOW_BYTES)
                {
                    slot.touch();
                    return Ok(stream);
                }
            }
        }
        // librespot creates its Sink once per Player. Loading a new position on
        // the same Player leaves already-decoded packets from the previous
        // position in flight; those packets would be written at the start of
        // the new slice. Retire the whole slot so the new stream only ever sees
        // packets produced by a Player started at the requested position.
        if let Some(old) = playback.remove(&key) {
            old.close();
        }
        while playback.len() >= MAX_PLAYBACK_SLOTS {
            let oldest = playback
                .iter()
                .min_by_key(|(_, slot)| slot.last_used_ms.load(Ordering::Relaxed))
                .map(|(key, _)| key.clone());
            let Some(oldest) = oldest else {
                break;
            };
            if let Some(slot) = playback.remove(&oldest) {
                slot.close();
            }
        }
        let slot = Arc::new(PlaybackSlot::new(
            &session,
            self.runtime.handle(),
            track_id,
            quality,
            self.closed.clone(),
        ));
        // Keep the map lock until the slot has a stream. Concurrent range
        // requests for the same key then reuse that stream instead of racing
        // to replace the freshly created Player.
        let stream = slot.play_from(&self.temp_dir, track.durationMs, absolute_start)?;
        playback.insert(key, slot);
        Ok(stream)
    }

    async fn close_playback_slots(&self) {
        let slots = {
            let mut playback = self.playback.lock().await;
            playback.drain().map(|(_, slot)| slot).collect::<Vec<_>>()
        };
        for slot in slots {
            slot.close();
        }
    }

    pub async fn current_account(&self) -> Result<AccountSession, ProviderError> {
        let Some(mut credential) = self.credential() else {
            return Ok(AccountSession::default());
        };
        if credential.account_id().is_none() {
            self.access_token().await?;
            // access_token may have refreshed the stored credential.
            credential = self
                .credential()
                .ok_or_else(|| ProviderError::auth("Not logged in"))?;
            self.resolve_account_identity(&mut credential).await?;
            self.set_credential(Some(credential.clone()));
        }
        let user_id = credential.account_id().map(str::to_owned);
        Ok(AccountSession {
            loggedIn: true,
            userId: user_id.clone(),
            nickname: credential
                .display_name
                .filter(|name| !is_blank(name))
                .map(|name| cap_text(&name, 2048))
                .or(user_id),
            avatarUrl: credential
                .avatar_url
                .filter(|value| valid_avatar_url(value)),
        })
    }

    pub async fn authenticate(
        &self,
        req: AuthActionRequest,
    ) -> Result<AuthActionResult, ProviderError> {
        match req.action.as_str() {
            "qr.key" => {
                let key = random_key();
                Ok(AuthActionResult {
                    success: true,
                    key: Some(key),
                    code: Some(200),
                    status: Some(200),
                    ..Default::default()
                })
            }
            "qr.create" => self.qr_create(req.key).await,
            "qr.check" => self.qr_check(req.key).await,
            "logout" => {
                self.set_credential(None);
                clear_pending_logins();
                self.close_playback_slots().await;
                *self.session.lock().await = None;
                Ok(AuthActionResult {
                    success: true,
                    code: Some(200),
                    status: Some(200),
                    ..Default::default()
                })
            }
            _ => Err(ProviderError::unsupported(format!(
                "Unsupported auth action: {}",
                req.action
            ))),
        }
    }

    async fn qr_create(&self, key: Option<String>) -> Result<AuthActionResult, ProviderError> {
        let Some(key) = key.filter(|k| !k.is_empty()) else {
            return Err(ProviderError::auth("Missing QR flow key"));
        };
        let scope = OAUTH_SCOPES.join(" ");
        let response = self
            .http
            .post(DEVICE_AUTH_URL)
            .form(&[
                ("client_id", DEVICE_CLIENT_ID),
                ("scope", scope.as_str()),
                ("intent", "login"),
            ])
            .send()
            .await
            .map_err(|e| transport_error("Device authorization", e))?;
        let status = response.status();
        let body = response
            .json::<Value>()
            .await
            .map_err(|e| ProviderError::invalid(format!("Device authorization response: {e}")))?;
        if !status.is_success() {
            let reason = body
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("device authorization rejected");
            return Err(ProviderError::auth(safe_upstream_message(reason)));
        }
        let device_code = body
            .get("device_code")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ProviderError::invalid("Device authorization omitted device_code"))?;
        let user_code = body
            .get("user_code")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ProviderError::invalid("Device authorization omitted user_code"))?;
        let url = body
            .get("verification_uri_complete")
            .and_then(Value::as_str)
            .or_else(|| body.get("verification_uri").and_then(Value::as_str))
            .filter(|s| s.starts_with("https://"))
            .ok_or_else(|| {
                ProviderError::invalid("Device authorization omitted verification URL")
            })?;
        let expires_in = body
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600);
        let interval = body
            .get("interval")
            .and_then(Value::as_u64)
            .unwrap_or(5)
            .max(1);
        let pending = PendingLogin {
            device_code: device_code.to_string(),
            credential: None,
            expires_at_ms: now_epoch_ms().saturating_add((expires_in as i64) * 1000),
        };
        let now = now_epoch_ms();
        prune_pending_logins(now);
        pending_logins()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key.clone(), pending);
        Ok(AuthActionResult {
            success: true,
            code: Some(200),
            status: Some(200),
            key: Some(key),
            url: Some(url.to_string()),
            message: Some(format!(
                "Open the URL or enter code {user_code} at spotify.com/pair (poll every {interval}s)"
            )),
            ..Default::default()
        })
    }

    async fn qr_check(&self, key: Option<String>) -> Result<AuthActionResult, ProviderError> {
        let Some(key) = key.filter(|k| !k.is_empty()) else {
            return Err(ProviderError::auth("Missing QR flow key"));
        };
        let pending = pending_logins()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&key)
            .cloned();
        let Some(pending) = pending else {
            return Ok(pending_result(800, "Login flow is not active"));
        };
        if now_epoch_ms() >= pending.expires_at_ms {
            pending_logins()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&key);
            return Ok(pending_result(
                800,
                "Device code expired; request a new QR code",
            ));
        }
        if let Some(credential) = pending.credential {
            return Ok(self.finish_qr_login(key, credential).await);
        }
        let response = self
            .http
            .post(TOKEN_URL)
            .form(&[
                ("client_id", DEVICE_CLIENT_ID),
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ("device_code", pending.device_code.as_str()),
            ])
            .send()
            .await
            .map_err(|e| transport_error("Device token poll", e))?;
        let status = response.status();
        let body = response
            .json::<Value>()
            .await
            .map_err(|e| ProviderError::invalid(format!("Device token response: {e}")))?;
        if status.is_success() {
            let access_token = body
                .get("access_token")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ProviderError::invalid("Spotify token response omitted access_token")
                })?;
            let refresh_token = body
                .get("refresh_token")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let expires_in = body
                .get("expires_in")
                .and_then(Value::as_u64)
                .unwrap_or(3600);
            let credential = StoredCredential {
                v: 1,
                access_token: access_token.to_string(),
                refresh_token: refresh_token.to_string(),
                expires_at_epoch_ms: now_epoch_ms().saturating_add((expires_in as i64) * 1000),
                username: None,
                user_id: None,
                display_name: None,
                avatar_url: None,
            };
            // The device code is consumed. Keep the exchanged credential so a
            // cancelled verification can resume without exchanging it again.
            if let Some(flow) = pending_logins()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .get_mut(&key)
            {
                flow.credential = Some(credential.clone());
            }
            return Ok(self.finish_qr_login(key, credential).await);
        }
        let error = body
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("authorization_failed");
        match error {
            "authorization_pending" => Ok(pending_result(801, "Waiting for authorization")),
            "slow_down" => Ok(pending_result(801, "Waiting for authorization")),
            "expired_token" => {
                pending_logins()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&key);
                Ok(pending_result(
                    800,
                    "Device code expired; request a new QR code",
                ))
            }
            "access_denied" => {
                pending_logins()
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&key);
                Ok(AuthActionResult {
                    success: false,
                    code: Some(403),
                    status: Some(403),
                    key: Some(key),
                    message: Some("Spotify authorization was denied".to_string()),
                    ..Default::default()
                })
            }
            _ => Ok(AuthActionResult {
                success: false,
                code: Some(status.as_u16() as i32),
                status: Some(status.as_u16() as i32),
                key: Some(key),
                message: Some(safe_upstream_message(error)),
                ..Default::default()
            }),
        }
    }

    async fn finish_qr_login(
        &self,
        key: String,
        mut credential: StoredCredential,
    ) -> AuthActionResult {
        let identity = self.resolve_account_identity(&mut credential).await;
        pending_logins()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&key);
        if let Err(error) = identity {
            log::warn!("{}", error.message);
            return pending_result(422, &error.message);
        }
        AuthActionResult {
            success: true,
            code: Some(803),
            status: Some(803),
            key: Some(key),
            cookie: Some(credential.encode()),
            message: Some("Spotify authorization complete".to_string()),
            ..Default::default()
        }
    }

    async fn resolve_account_identity(
        &self,
        credential: &mut StoredCredential,
    ) -> Result<(), ProviderError> {
        let token = &credential.access_token;
        let web_error = match tokio::time::timeout(
            Duration::from_secs(4),
            self.web_get_with_token("me", &[], token),
        )
        .await
        {
            Ok(Ok(profile)) => {
                apply_account_profile(credential, &profile);
                if credential.user_id.is_some() {
                    return Ok(());
                }
                "Spotify profile omitted a valid account ID".to_owned()
            }
            Ok(Err(error)) => format!("Spotify profile request failed: {}", error.message),
            Err(_) => "Spotify profile request timed out".to_owned(),
        };

        // Authenticate the new token directly. The playback session may still
        // belong to the previous account.
        if let Ok(Ok(session)) = tokio::time::timeout(
            Duration::from_secs(6),
            self.connect_session(credential.access_token.clone()),
        )
        .await
        {
            let username = session.username();
            if username != "UNKNOWN" && valid_account_id(&username) {
                credential.user_id = Some(username.clone());
                if let Ok(Ok(profile)) = tokio::time::timeout(
                    Duration::from_secs(3),
                    spclient_catalog::fetch_user_profile(&session, &username),
                )
                .await
                {
                    if !is_blank(&profile.nickname) {
                        credential.display_name = Some(profile.nickname);
                    }
                    if let Some(avatar) = profile.avatarUrl.filter(|u| valid_avatar_url(u)) {
                        credential.avatar_url = Some(avatar);
                    }
                }
                session.shutdown();
                return Ok(());
            }
            session.shutdown();
        }
        Err(ProviderError::auth(format!(
            "{web_error}; Spotify session could not confirm the account identity"
        )))
    }

    async fn custom_app_access_token(&self) -> Result<Option<String>, ProviderError> {
        let Some((client_id, client_secret)) = self.settings.custom_web_app() else {
            return Ok(None);
        };
        let mut guard = self.custom_app_token.lock().await;
        if let Some(existing) = guard.as_ref() {
            let expired = existing.expires_at_epoch_ms > 0
                && now_epoch_ms().saturating_add(60_000) >= existing.expires_at_epoch_ms;
            if !expired && !existing.access_token.is_empty() {
                return Ok(Some(existing.access_token.clone()));
            }
        }
        let response = self
            .http
            .post(TOKEN_URL)
            .basic_auth(client_id, Some(client_secret))
            .form(&[("grant_type", "client_credentials")])
            .send()
            .await
            .map_err(|e| transport_error("Spotify app token", e))?;
        let status = response.status();
        let body = response
            .json::<Value>()
            .await
            .map_err(|e| ProviderError::invalid(format!("Spotify app token response: {e}")))?;
        if !status.is_success() {
            let reason = body
                .get("error_description")
                .or_else(|| body.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("custom Spotify web_client_id / web_client_secret rejected");
            return Err(ProviderError::auth(safe_upstream_message(reason)));
        }
        let access_token = body
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ProviderError::invalid("Spotify app token omitted access_token"))?;
        let expires_in = body
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600);
        let token = TokenResponse {
            access_token: access_token.to_string(),
            refresh_token: String::new(),
            expires_at_epoch_ms: now_epoch_ms().saturating_add((expires_in as i64) * 1000),
        };
        let value = token.access_token.clone();
        *guard = Some(token);
        Ok(Some(value))
    }

    fn web_bucket(&self, using_custom_app: bool) -> String {
        if using_custom_app {
            if let Some(cid) = self.settings.web_client_id.as_deref() {
                return format!("app:{cid}");
            }
        }
        "shared_device_web_api".to_string()
    }

    async fn web_get(&self, path: &str, query: &[(&str, String)]) -> Result<Value, ProviderError> {
        self.web_get_cached(path, query, false).await
    }

    async fn web_get_public(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Value, ProviderError> {
        self.web_get_cached(path, query, true).await
    }

    async fn web_get_cached(
        &self,
        path: &str,
        query: &[(&str, String)],
        allow_custom_app: bool,
    ) -> Result<Value, ProviderError> {
        let custom_token = if allow_custom_app {
            self.custom_app_access_token().await?
        } else {
            None
        };
        let using_custom_app = custom_token.is_some();
        let bucket = self.web_bucket(using_custom_app);
        let scope_key = if using_custom_app {
            bucket.clone()
        } else {
            format!("user:{}", self.account_id)
        };
        let cache_key = build_web_cache_key(&scope_key, path, query);
        let now = now_epoch_ms();

        if let Some(cached) = SharedCache::global()
            .web_json
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&cache_key, now)
        {
            return Ok(cached);
        }

        if let Some(remaining_secs) = SharedCache::global().check_cooldown(&bucket, now) {
            return Err(ProviderError::new(
                "RateLimit",
                rate_limit_message(&bucket, remaining_secs, None),
            ));
        }

        match SharedCache::global().acquire_inflight(&cache_key) {
            InflightRole::Leader(guard) => {
                let token = match custom_token {
                    Some(token) => token,
                    None => self.access_token().await?,
                };
                let result = self
                    .web_get_with_retry(path, query, &token, &bucket)
                    .await;
                if let Ok(ref value) = result {
                    let now = now_epoch_ms();
                    SharedCache::global().clear_cooldown(&bucket);
                    SharedCache::global()
                        .web_json
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .insert(cache_key, value.clone(), now);
                }
                guard.finish(result.clone());
                result
            }
            InflightRole::Follower(mut rx) => loop {
                if let Some(res) = rx.borrow().clone() {
                    return res;
                }
                if rx.changed().await.is_err() {
                    return Err(ProviderError::network(
                        "Concurrent Spotify Web API request ended unexpectedly",
                    ));
                }
            },
        }
    }

    async fn web_get_with_retry(
        &self,
        path: &str,
        query: &[(&str, String)],
        token: &str,
        bucket: &str,
    ) -> Result<Value, ProviderError> {
        for attempt in 0..=1 {
            let url = format!("{WEB_API}/{path}");
            let response = self
                .http
                .get(url)
                .query(query)
                .bearer_auth(token)
                .send()
                .await
                .map_err(|e| transport_error("Spotify Web API", e))?;
            let status = response.status();
            let retry_after = parse_retry_after_secs(response.headers());
            let body_text = response.text().await.map_err(|e| {
                ProviderError::invalid(format!("Spotify Web API response (HTTP {status}): {e}"))
            })?;
            let body: Value = serde_json::from_str(&body_text).unwrap_or(Value::Null);

            if status.is_success() {
                if body.is_null() {
                    return Err(ProviderError::invalid(format!(
                        "Spotify Web API returned non-JSON payload (HTTP {status})"
                    )));
                }
                return Ok(body);
            }

            if status.as_u16() == 429 {
                let api_reason = body
                    .get("error")
                    .and_then(|e| e.get("reason"))
                    .and_then(Value::as_str);
                if attempt == 0 {
                    if let Some(secs) = retry_after.filter(|&s| s <= SHORT_RETRY_MAX_SECS) {
                        tokio::time::sleep(Duration::from_secs(secs)).await;
                        continue;
                    }
                }
                let cooldown = retry_after.unwrap_or(DEFAULT_COOLDOWN_SECS);
                SharedCache::global().set_cooldown_secs(bucket, cooldown, now_epoch_ms());
                return Err(ProviderError::new(
                    "RateLimit",
                    rate_limit_message(bucket, cooldown, api_reason),
                ));
            }

            let reason = body
                .get("error")
                .and_then(|e| e.get("message").or_else(|| e.get("status")).or(Some(e)))
                .and_then(Value::as_str)
                .unwrap_or("Spotify Web API request failed");
            let reason = format!("HTTP {status}: {}", safe_upstream_message(reason));
            let category = match status.as_u16() {
                401 => ProviderError::auth(reason),
                404 => ProviderError::not_found(reason),
                s if s >= 500 => ProviderError::network(reason),
                _ => ProviderError::invalid(reason),
            };
            return Err(category);
        }
        Err(ProviderError::new("RateLimit", "Spotify Web API rate limited"))
    }

    async fn web_get_with_token(
        &self,
        path: &str,
        query: &[(&str, String)],
        token: &str,
    ) -> Result<Value, ProviderError> {
        let bucket = self.web_bucket(false);
        self.web_get_with_retry(path, query, token, &bucket).await
    }

    async fn search_web_page(
        &self,
        keyword: &str,
        search_type: &str,
        limit: i32,
        offset: i32,
    ) -> Result<Value, ProviderError> {
        let custom_app = self.settings.custom_web_app().is_some();
        let initial_limit = if custom_app {
            limit.clamp(1, 10)
        } else {
            spotify_limit(limit)
        };
        let res = self
            .web_get_public(
                "search",
                &[
                    ("q", keyword.to_string()),
                    ("type", search_type.to_string()),
                    ("limit", initial_limit.to_string()),
                    ("offset", offset.to_string()),
                ],
            )
            .await;
        // Spotify Development Mode apps (2026) reject search limits > 10 with HTTP 400.
        if let Err(ref err) = res {
            if initial_limit > 10 && err.category == "InvalidResponse" && err.message.contains("400")
            {
                return self
                    .web_get_public(
                        "search",
                        &[
                            ("q", keyword.to_string()),
                            ("type", search_type.to_string()),
                            ("limit", "10".to_string()),
                            ("offset", offset.to_string()),
                        ],
                    )
                    .await;
            }
        }
        res
    }

    pub async fn search_tracks(&self, req: SearchRequest) -> Result<TrackPage, ProviderError> {
        let page = self
            .search_web_page(&req.keyword, "track", req.limit, req.offset)
            .await?;
        let tracks = page
            .get("tracks")
            .ok_or_else(|| ProviderError::invalid("Spotify search omitted tracks"))?;
        let items = tracks
            .get("items")
            .and_then(Value::as_array)
            .map(|items| {
                let list: Vec<Track> = items.iter().filter_map(web_track).collect();
                let now = now_epoch_ms();
                let mut cache = SharedCache::global()
                    .tracks
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for t in &list {
                    cache.insert(t.id.clone(), t.clone(), now);
                }
                list
            })
            .unwrap_or_default();
        Ok(TrackPage {
            total: tracks.get("total").and_then(Value::as_i64),
            hasMore: tracks.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn get_track(&self, id: &str) -> Result<Track, ProviderError> {
        let now = now_epoch_ms();
        if let Some(cached) = SharedCache::global()
            .tracks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(id, now)
        {
            return Ok(cached);
        }

        if let Ok(session) = self.ensure_session().await {
            match spclient_catalog::fetch_single_track(&session, id).await {
                Ok(track) => {
                    SharedCache::global()
                        .tracks
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .insert(track.id.clone(), track.clone(), now_epoch_ms());
                    return Ok(track);
                }
                Err(err) if err.category == "InvalidResponse" => return Err(err),
                Err(err) => {
                    log::debug!("SpClient get_track({id}) fallback to Web API: {}", err.message);
                }
            }
        }

        let page = self
            .web_get_public(&format!("tracks/{}", encode_path(id)), &[])
            .await?;
        let track = web_track(&page)
            .ok_or_else(|| ProviderError::invalid("Spotify track payload is incomplete"))?;
        SharedCache::global()
            .tracks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(track.id.clone(), track.clone(), now_epoch_ms());
        Ok(track)
    }

    pub async fn get_tracks(&self, ids: &[String]) -> Result<TrackBatch, ProviderError> {
        if ids.is_empty() {
            return Ok(TrackBatch::default());
        }
        let now = now_epoch_ms();
        let mut found = HashMap::<String, Track>::new();
        let mut missing = Vec::<String>::new();
        {
            let mut cache = SharedCache::global()
                .tracks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for id in ids {
                if let Some(track) = cache.get(id, now) {
                    found.insert(id.clone(), track);
                } else if !missing.contains(id) {
                    missing.push(id.clone());
                }
            }
        }

        if !missing.is_empty() {
            let mut spclient_ok = false;
            if let Ok(session) = self.ensure_session().await {
                if let Ok(batch) = spclient_catalog::fetch_tracks_batch(&session, &missing).await {
                    spclient_ok = true;
                    let now = now_epoch_ms();
                    let mut cache = SharedCache::global()
                        .tracks
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    for (id, track) in batch {
                        cache.insert(id.clone(), track.clone(), now);
                        found.insert(id, track);
                    }
                }
            }
            let still_missing: Vec<String> = missing
                .into_iter()
                .filter(|id| !found.contains_key(id))
                .collect();
            if !still_missing.is_empty() && !spclient_ok {
                for chunk in still_missing.chunks(50) {
                    let joined = chunk.join(",");
                    let page = self
                        .web_get_public("tracks", &[("ids", joined)])
                        .await?;
                    if let Some(items) = page.get("tracks").and_then(Value::as_array) {
                        let now = now_epoch_ms();
                        let mut cache = SharedCache::global()
                            .tracks
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        for (index, item) in items.iter().enumerate() {
                            if let Some(input_id) = chunk.get(index) {
                                if let Some(track) = web_track(item) {
                                    cache.insert(input_id.clone(), track.clone(), now);
                                    found.insert(input_id.clone(), track);
                                }
                            }
                        }
                    }
                }
            }
        }

        let items = ids
            .iter()
            .map(|id| match found.get(id).cloned() {
                Some(track) => TrackOutcome {
                    id: id.clone(),
                    track: Some(track),
                    failure: None,
                },
                None => TrackOutcome {
                    id: id.clone(),
                    failure: Some(Failure {
                        category: "NotFound".to_string(),
                        message: "Spotify track was not found".to_string(),
                    }),
                    track: None,
                },
            })
            .collect();
        Ok(TrackBatch { items })
    }

    pub async fn get_lyrics(&self, id: &str) -> Result<Lyrics, ProviderError> {
        let spotify_id = SpotifyId::from_base62(id)
            .map_err(|_| ProviderError::invalid("Invalid Spotify track ID"))?;
        let session = self.ensure_session().await?;
        let lyrics = SpotifyLyrics::get(&session, &spotify_id)
            .await
            .map_err(|e| ProviderError::not_found(format!("Spotify lyrics: {e}")))?;
        let mut lrc = String::new();
        let mut ttml = String::new();
        for line in &lyrics.lyrics.lines {
            let start = line.start_time_ms.parse::<u64>().unwrap_or(0);
            if line.words.trim().is_empty() {
                continue;
            }
            let min = start / 60_000;
            let sec = (start % 60_000) / 1000;
            let centis = (start % 1000) / 10;
            lrc.push_str(&format!("[{min:02}:{sec:02}.{centis:02}]{}\n", line.words));
            let end = line.end_time_ms.parse::<u64>().unwrap_or(start);
            ttml.push_str(&format!(
                "<p begin=\"{start}ms\" end=\"{end}ms\">{}</p>\n",
                xml_escape(&line.words)
            ));
        }
        if lrc.trim().is_empty() && ttml.trim().is_empty() {
            return Err(ProviderError::not_found(
                "Spotify has no lyrics for this track",
            ));
        }
        Ok(Lyrics {
            id: id.to_string(),
            lrc: (!lrc.trim().is_empty()).then_some(lrc),
            ttml: (!ttml.trim().is_empty()).then(|| {
                format!(
                    "<tt xmlns=\"http://www.w3.org/ns/ttml\"><body><div>\n{ttml}</div></body></tt>"
                )
            }),
            yrc: None,
            translation: None,
            romanization: None,
        })
    }

    pub async fn resolve(&self, req: ResolveRequest) -> Result<MediaResource, ProviderError> {
        let quality = Quality::parse(&req.quality)
            .ok_or_else(|| ProviderError::unsupported("Unsupported Spotify quality key"))?;
        let track = self.get_track(&req.id).await?;
        if track.durationMs <= 0 {
            return Err(ProviderError::invalid("Spotify track duration is invalid"));
        }
        self.ensure_session().await?;
        self.ensure_server().await?;
        let port = self.stream_state.inner.port.load(Ordering::SeqCst);
        if port == 0 {
            return Err(ProviderError::runtime(
                "Loopback stream server is not ready",
            ));
        }
        Ok(MediaResource {
            url: format!(
                "http://127.0.0.1:{port}/stream/{}?quality={}",
                encode_path(&req.id),
                quality.key()
            ),
            actualQuality: quality.key().to_string(),
            headers: Vec::new(),
            expiresAtEpochMs: None,
            format: Some("WAV".to_string()),
            // The HTTP resource is 44.1 kHz, 16-bit stereo PCM WAV.
            bitrate: Some(1_411_200),
            sizeBytes: Some(
                stream_total_bytes(i32::try_from(track.durationMs).unwrap_or(i32::MAX)) as i64,
            ),
        })
    }

    async fn ensure_server(&self) -> Result<u16, ProviderError> {
        let mut guard = self.server_shutdown.lock().await;
        let port = self.stream_state.inner.port.load(Ordering::SeqCst);
        if port != 0 && guard.is_some() {
            return Ok(port);
        }
        let listener = match tokio::net::TcpListener::bind(("127.0.0.1", self.settings.stream_port))
            .await
        {
            Ok(listener) => listener,
            Err(error) if self.settings.stream_port != 0 => {
                log::warn!(
                    "configured Spotify stream port {} is unavailable ({error}); using an ephemeral port",
                    self.settings.stream_port
                );
                tokio::net::TcpListener::bind(("127.0.0.1", 0))
                    .await
                    .map_err(|_| ProviderError::runtime("Bind loopback stream failed"))?
            }
            Err(_) => {
                return Err(ProviderError::runtime("Bind loopback stream failed"));
            }
        };
        let port = listener
            .local_addr()
            .map_err(|e| ProviderError::runtime(format!("Loopback address: {e}")))?
            .port();
        self.stream_state.inner.port.store(port, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        *guard = Some(tx);
        let state = self.stream_state.clone();
        let app = Router::new()
            .route("/stream/{id}", get(stream_handler))
            .with_state(state);
        let shutdown = async {
            let _ = rx.await;
        };
        self.runtime.spawn(async move {
            if let Err(e) = axum::serve(listener, app)
                .with_graceful_shutdown(shutdown)
                .await
            {
                log::warn!("loopback stream server stopped: {e}");
            }
        });
        Ok(port)
    }

    async fn resolve_tracks_ordered(&self, ids: &[String]) -> Result<Vec<Track>, ProviderError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let batch = self.get_tracks(ids).await?;
        Ok(batch
            .items
            .into_iter()
            .filter_map(|outcome| outcome.track)
            .collect())
    }

    async fn fetch_playlist_bundle(
        &self,
        id: &str,
    ) -> Result<super::cache::CachedPlaylistBundle, ProviderError> {
        let now = now_epoch_ms();
        if let Some(cached) = SharedCache::global()
            .playlists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(id, now)
        {
            return Ok(cached);
        }
        let session = self.ensure_session().await?;
        let bundle = spclient_catalog::fetch_single_playlist(&session, id).await?;
        SharedCache::global()
            .playlists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(id.to_string(), bundle.clone(), now_epoch_ms());
        Ok(bundle)
    }

    async fn fetch_artist_bundle(
        &self,
        id: &str,
    ) -> Result<super::cache::CachedArtistBundle, ProviderError> {
        let now = now_epoch_ms();
        if let Some(cached) = SharedCache::global()
            .artists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(id, now)
        {
            return Ok(cached);
        }
        let session = self.ensure_session().await?;
        let bundle = spclient_catalog::fetch_single_artist(&session, id).await?;
        SharedCache::global()
            .artists
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(id.to_string(), bundle.clone(), now_epoch_ms());
        Ok(bundle)
    }

    async fn resolve_self_username(&self) -> Result<String, ProviderError> {
        if let Some(cred) = self.credential() {
            if let Some(id) = cred.account_id() {
                return Ok(id.to_string());
            }
        }
        let session = self.ensure_session().await?;
        let username = session.username();
        if username != "UNKNOWN" && valid_account_id(&username) {
            return Ok(username);
        }
        Err(ProviderError::auth("Spotify account identity is unavailable"))
    }

    pub async fn search_playlists(
        &self,
        req: SearchRequest,
    ) -> Result<PlaylistPage, ProviderError> {
        let page = self
            .search_web_page(&req.keyword, "playlist", req.limit, req.offset)
            .await?;
        let playlists = page
            .get("playlists")
            .ok_or_else(|| ProviderError::invalid("Spotify search omitted playlists"))?;
        let items = playlists
            .get("items")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(web_playlist).collect())
            .unwrap_or_default();
        Ok(PlaylistPage {
            total: playlists.get("total").and_then(Value::as_i64),
            hasMore: playlists.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn get_playlist(&self, id: &str) -> Result<Playlist, ProviderError> {
        match self.fetch_playlist_bundle(id).await {
            Ok(bundle) => return Ok(bundle.playlist),
            Err(err) if err.category == "InvalidResponse" => return Err(err),
            Err(err) => {
                log::debug!("SpClient get_playlist({id}) fallback to Web API: {}", err.message);
            }
        }
        let page = self
            .web_get_public(&format!("playlists/{}", encode_path(id)), &[])
            .await?;
        web_playlist(&page)
            .ok_or_else(|| ProviderError::invalid("Spotify playlist payload is incomplete"))
    }

    pub async fn get_playlist_tracks(
        &self,
        req: PagedIdRequest,
    ) -> Result<TrackPage, ProviderError> {
        let offset = req.offset.max(0) as usize;
        let limit = (req.limit.max(1) as usize).min(500);
        if let Ok(bundle) = self.fetch_playlist_bundle(&req.id).await {
            let total = bundle.track_ids.len();
            let slice: Vec<String> = bundle
                .track_ids
                .iter()
                .skip(offset)
                .take(limit)
                .cloned()
                .collect();
            let items = self.resolve_tracks_ordered(&slice).await?;
            return Ok(TrackPage {
                total: i64::try_from(total).ok(),
                hasMore: Some(offset.saturating_add(slice.len()) < total),
                items,
            });
        }

        let page = self
            .web_get_public(
                &format!("playlists/{}/tracks", encode_path(&req.id)),
                &[
                    ("limit", spotify_limit(req.limit).to_string()),
                    ("offset", req.offset.to_string()),
                    ("additional_types", "track".to_string()),
                ],
            )
            .await?;
        let items = page
            .get("items")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.get("track"))
                    .filter_map(web_track)
                    .collect()
            })
            .unwrap_or_default();
        Ok(TrackPage {
            total: page.get("total").and_then(Value::as_i64),
            hasMore: page.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn get_user_playlists(
        &self,
        req: PagedIdRequest,
    ) -> Result<PlaylistPage, ProviderError> {
        let offset = req.offset.max(0) as usize;
        let limit = (req.limit.max(1) as usize).min(500);
        if let Ok(session) = self.ensure_session().await {
            if let Ok((items, total, has_more)) =
                spclient_catalog::fetch_rootlist_playlists(&session, offset, limit).await
            {
                return Ok(PlaylistPage {
                    total,
                    hasMore: Some(has_more),
                    items,
                });
            }
        }

        let page = self
            .web_get(
                "me/playlists",
                &[
                    ("limit", spotify_limit(req.limit).to_string()),
                    ("offset", req.offset.to_string()),
                ],
            )
            .await?;
        let items = page
            .get("items")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(web_playlist).collect())
            .unwrap_or_default();
        Ok(PlaylistPage {
            total: page.get("total").and_then(Value::as_i64),
            hasMore: page.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn search_albums(&self, req: SearchRequest) -> Result<AlbumPage, ProviderError> {
        let page = self
            .search_web_page(&req.keyword, "album", req.limit, req.offset)
            .await?;
        let albums = page
            .get("albums")
            .ok_or_else(|| ProviderError::invalid("Spotify search omitted albums"))?;
        let items = albums
            .get("items")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(web_album).collect())
            .unwrap_or_default();
        Ok(AlbumPage {
            total: albums.get("total").and_then(Value::as_i64),
            hasMore: albums.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn get_album(&self, id: &str) -> Result<AlbumDetails, ProviderError> {
        let now = now_epoch_ms();
        if let Some(cached) = SharedCache::global()
            .album_details
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(id, now)
        {
            return Ok(cached);
        }

        if let Ok(session) = self.ensure_session().await {
            match spclient_catalog::fetch_single_album(&session, id).await {
                Ok((album, mut track_ids)) => {
                    track_ids.truncate(MAX_ALBUM_TRACKS);
                    let tracks = self
                        .resolve_tracks_ordered(&track_ids)
                        .await?
                        .into_iter()
                        .map(|mut track| {
                            if track.album.as_deref().map(is_blank).unwrap_or(true) {
                                track.album = Some(album.title.clone());
                            }
                            if track.coverUrl.is_none() {
                                track.coverUrl = album.coverUrl.clone();
                            }
                            track
                        })
                        .collect::<Vec<_>>();
                    let album = Album {
                        trackCount: i32::try_from(tracks.len()).ok(),
                        ..album
                    };
                    let details = AlbumDetails { album, tracks };
                    SharedCache::global()
                        .album_details
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .insert(id.to_string(), details.clone(), now_epoch_ms());
                    return Ok(details);
                }
                Err(err) if err.category == "InvalidResponse" => return Err(err),
                Err(err) => {
                    log::debug!("SpClient get_album({id}) fallback to Web API: {}", err.message);
                }
            }
        }

        let page = self
            .web_get_public(&format!("albums/{}", encode_path(id)), &[])
            .await?;
        let album = web_album(&page)
            .ok_or_else(|| ProviderError::invalid("Spotify album payload is incomplete"))?;
        let mut tracks = Vec::<Track>::new();
        let mut offset = 0usize;
        loop {
            let tracks_page = self
                .web_get_public(
                    &format!("albums/{}/tracks", encode_path(id)),
                    &[
                        ("limit", SPOTIFY_PAGE_LIMIT.to_string()),
                        ("offset", offset.to_string()),
                    ],
                )
                .await?;
            if let Some(items) = tracks_page.get("items").and_then(Value::as_array) {
                tracks.extend(items.iter().filter_map(web_track));
            }
            if tracks.len() >= MAX_ALBUM_TRACKS {
                tracks.truncate(MAX_ALBUM_TRACKS);
                break;
            }
            let has_more = tracks_page
                .get("next")
                .map(|next| !next.is_null())
                .unwrap_or(false);
            if !has_more {
                break;
            }
            offset = offset.saturating_add(SPOTIFY_PAGE_LIMIT as usize);
        }
        // Spotify's album track objects are simplified and have no album field.
        // Fill it from the album metadata so the host's track contract stays useful.
        let tracks = tracks
            .into_iter()
            .map(|mut track| {
                if track.album.as_deref().map(is_blank).unwrap_or(true) {
                    track.album = Some(album.title.clone());
                }
                if track.coverUrl.is_none() {
                    track.coverUrl = album.coverUrl.clone();
                }
                track
            })
            .collect::<Vec<_>>();
        // ProviderHost requires trackCount to match the returned list exactly.
        let album = Album {
            trackCount: i32::try_from(tracks.len()).ok(),
            ..album
        };
        let details = AlbumDetails { album, tracks };
        SharedCache::global()
            .album_details
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(id.to_string(), details.clone(), now_epoch_ms());
        Ok(details)
    }

    pub async fn search_artists(&self, req: SearchRequest) -> Result<ArtistPage, ProviderError> {
        let page = self
            .search_web_page(&req.keyword, "artist", req.limit, req.offset)
            .await?;
        let artists = page
            .get("artists")
            .ok_or_else(|| ProviderError::invalid("Spotify search omitted artists"))?;
        let items = artists
            .get("items")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(web_catalog_artist).collect())
            .unwrap_or_default();
        Ok(ArtistPage {
            total: artists.get("total").and_then(Value::as_i64),
            hasMore: artists.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn get_artist(&self, id: &str) -> Result<CatalogArtist, ProviderError> {
        match self.fetch_artist_bundle(id).await {
            Ok(bundle) => return Ok(bundle.artist),
            Err(err) if err.category == "InvalidResponse" => return Err(err),
            Err(err) => {
                log::debug!("SpClient get_artist({id}) fallback to Web API: {}", err.message);
            }
        }
        let page = self
            .web_get_public(&format!("artists/{}", encode_path(id)), &[])
            .await?;
        web_catalog_artist(&page)
            .ok_or_else(|| ProviderError::invalid("Spotify artist payload is incomplete"))
    }

    pub async fn get_artist_tracks(&self, req: PagedIdRequest) -> Result<TrackPage, ProviderError> {
        let offset = req.offset.max(0) as usize;
        let limit = (req.limit.max(1) as usize).min(500);
        if let Ok(bundle) = self.fetch_artist_bundle(&req.id).await {
            let country = self
                .session
                .lock()
                .await
                .as_ref()
                .map(|s| s.country())
                .unwrap_or_default();
            let chosen = bundle
                .top_tracks_by_country
                .iter()
                .find(|(c, tracks)| !country.is_empty() && c.eq_ignore_ascii_case(&country) && !tracks.is_empty())
                .or_else(|| {
                    bundle
                        .top_tracks_by_country
                        .iter()
                        .find(|(c, tracks)| c.is_empty() && !tracks.is_empty())
                })
                .or_else(|| {
                    bundle
                        .top_tracks_by_country
                        .iter()
                        .max_by_key(|(_, tracks)| tracks.len())
                })
                .map(|(_, tracks)| tracks.as_slice())
                .unwrap_or(&[]);
            if !chosen.is_empty() {
                let slice: Vec<String> = chosen.iter().skip(offset).take(limit).cloned().collect();
                let items = self.resolve_tracks_ordered(&slice).await?;
                return Ok(TrackPage {
                    total: i64::try_from(chosen.len()).ok(),
                    hasMore: Some(offset.saturating_add(slice.len()) < chosen.len()),
                    items,
                });
            }
        }

        let page = self
            .web_get_public(
                &format!("artists/{}/top-tracks", encode_path(&req.id)),
                &[("market", "from_token".to_string())],
            )
            .await?;
        let all = page
            .get("tracks")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(web_track).collect::<Vec<_>>())
            .unwrap_or_default();
        let items = all
            .iter()
            .skip(offset)
            .take(limit)
            .cloned()
            .collect::<Vec<_>>();
        Ok(TrackPage {
            total: Some(all.len() as i64),
            hasMore: Some(offset + items.len() < all.len()),
            items,
        })
    }

    pub async fn get_artist_albums(&self, req: PagedIdRequest) -> Result<AlbumPage, ProviderError> {
        let offset = req.offset.max(0) as usize;
        let limit = (req.limit.max(1) as usize).min(500);
        if let Ok(bundle) = self.fetch_artist_bundle(&req.id).await {
            let total = bundle.album_ids.len();
            let slice: Vec<String> = bundle
                .album_ids
                .iter()
                .skip(offset)
                .take(limit)
                .cloned()
                .collect();
            let items = self.resolve_albums_ordered(&slice).await?;
            return Ok(AlbumPage {
                total: i64::try_from(total).ok(),
                hasMore: Some(offset.saturating_add(slice.len()) < total),
                items,
            });
        }

        let page = self
            .web_get_public(
                &format!("artists/{}/albums", encode_path(&req.id)),
                &[
                    ("limit", spotify_limit(req.limit).to_string()),
                    ("offset", req.offset.to_string()),
                    ("include_groups", "album,single,compilation".to_string()),
                ],
            )
            .await?;
        let items = page
            .get("items")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(web_album).collect())
            .unwrap_or_default();
        Ok(AlbumPage {
            total: page.get("total").and_then(Value::as_i64),
            hasMore: page.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    async fn resolve_albums_ordered(&self, ids: &[String]) -> Result<Vec<Album>, ProviderError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let now = now_epoch_ms();
        let mut found = HashMap::<String, Album>::new();
        let mut missing = Vec::<String>::new();
        {
            let mut cache = SharedCache::global()
                .albums
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for id in ids {
                if let Some(album) = cache.get(id, now) {
                    found.insert(id.clone(), album);
                } else if !missing.contains(id) {
                    missing.push(id.clone());
                }
            }
        }
        if !missing.is_empty() {
            let session = self.ensure_session().await?;
            let batch = spclient_catalog::fetch_albums_batch(&session, &missing).await?;
            let now = now_epoch_ms();
            let mut cache = SharedCache::global()
                .albums
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (id, album) in batch {
                cache.insert(id.clone(), album.clone(), now);
                found.insert(id, album);
            }
        }
        Ok(ids.iter().filter_map(|id| found.get(id).cloned()).collect())
    }

    pub async fn get_similar_artists(&self, id: &str) -> Result<ArtistPage, ProviderError> {
        let bundle = self.fetch_artist_bundle(id).await?;
        let related: Vec<String> = bundle.related_ids.iter().take(50).cloned().collect();
        if related.is_empty() {
            return Ok(ArtistPage {
                total: Some(0),
                hasMore: Some(false),
                items: Vec::new(),
            });
        }
        let now = now_epoch_ms();
        let mut found = HashMap::<String, CatalogArtist>::new();
        let mut missing = Vec::<String>::new();
        {
            let mut cache = SharedCache::global()
                .artists
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for rel_id in &related {
                if let Some(b) = cache.get(rel_id, now) {
                    found.insert(rel_id.clone(), b.artist);
                } else if !missing.contains(rel_id) {
                    missing.push(rel_id.clone());
                }
            }
        }
        if !missing.is_empty() {
            let session = self.ensure_session().await?;
            if let Ok(batch) = spclient_catalog::fetch_artists_batch(&session, &missing).await {
                let now = now_epoch_ms();
                let mut cache = SharedCache::global()
                    .artists
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                for (rel_id, rel_bundle) in batch {
                    found.insert(rel_id.clone(), rel_bundle.artist.clone());
                    cache.insert(rel_id, rel_bundle, now);
                }
            }
        }
        let items: Vec<CatalogArtist> = related
            .iter()
            .filter_map(|rel_id| found.get(rel_id).cloned())
            .collect();
        Ok(ArtistPage {
            total: i64::try_from(items.len()).ok(),
            hasMore: Some(false),
            items,
        })
    }

    pub async fn get_user_profile(&self, id: &str) -> Result<UserProfile, ProviderError> {
        let is_self = id.eq_ignore_ascii_case("self");
        let target = if is_self {
            self.resolve_self_username().await?
        } else {
            id.to_string()
        };
        if let Ok(session) = self.ensure_session().await {
            if let Ok(profile) = spclient_catalog::fetch_user_profile(&session, &target).await {
                return Ok(profile);
            }
        }
        let path = if is_self {
            "me".to_string()
        } else {
            format!("users/{}", encode_path(&target))
        };
        let json = self.web_get(&path, &[]).await?;
        let user_id = json
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| valid_account_id(s))
            .unwrap_or(&target)
            .to_string();
        let nickname = json
            .get("display_name")
            .and_then(Value::as_str)
            .filter(|s| !is_blank(s))
            .unwrap_or(&user_id)
            .to_string();
        let avatar = json
            .get("images")
            .and_then(Value::as_array)
            .and_then(|imgs| imgs.first())
            .and_then(|img| img.get("url"))
            .and_then(Value::as_str)
            .filter(|u| valid_avatar_url(u))
            .map(str::to_owned);
        let followers = json
            .get("followers")
            .and_then(|f| f.get("total"))
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v.max(0)).ok())
            .unwrap_or(0);
        Ok(UserProfile {
            id: user_id,
            nickname: cap_text(&nickname, 2048),
            avatarUrl: avatar,
            signature: None,
            playlistCount: 0,
            follows: 0,
            followeds: followers,
        })
    }

    pub async fn get_like_list_page(
        &self,
        req: PagedIdRequest,
    ) -> Result<IdPage, ProviderError> {
        let offset = req.offset.max(0) as usize;
        let limit = (req.limit.max(1) as usize).min(500);
        if let Ok(session) = self.ensure_session().await {
            let username = self
                .resolve_self_username()
                .await
                .unwrap_or_else(|_| session.username());
            if let Ok((ids, has_next_page)) =
                spclient_catalog::fetch_collection_track_ids(&session, &username).await
            {
                if !has_next_page || offset.saturating_add(limit) <= ids.len() {
                    let page_items: Vec<String> =
                        ids.iter().skip(offset).take(limit).cloned().collect();
                    let has_more =
                        offset.saturating_add(page_items.len()) < ids.len() || has_next_page;
                    return Ok(IdPage {
                        total: (!has_next_page)
                            .then(|| i64::try_from(ids.len()).ok())
                            .flatten(),
                        hasMore: has_more,
                        items: page_items,
                    });
                }
            }
        }

        let web_limit = limit.min(50);
        let page = self
            .web_get(
                "me/tracks",
                &[
                    ("limit", web_limit.to_string()),
                    ("offset", offset.to_string()),
                ],
            )
            .await?;
        let items: Vec<String> = page
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|entry| entry.get("track"))
                    .filter_map(|track| track.get("id").and_then(Value::as_str))
                    .filter(|id| valid_id(id))
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let total = page.get("total").and_then(Value::as_i64);
        let has_more = page
            .get("next")
            .map(|v| !v.is_null())
            .unwrap_or(false);
        Ok(IdPage {
            items,
            total,
            hasMore: has_more,
        })
    }

    pub async fn get_like_list(&self, id: &str) -> Result<IdList, ProviderError> {
        let page = self
            .get_like_list_page(PagedIdRequest {
                id: id.to_string(),
                limit: 500,
                offset: 0,
            })
            .await?;
        Ok(IdList { items: page.items })
    }

    pub async fn get_user_albums(&self, req: UserListRequest) -> Result<AlbumPage, ProviderError> {
        let limit = spotify_limit(req.limit);
        let page = self
            .web_get(
                "me/albums",
                &[
                    ("limit", limit.to_string()),
                    ("offset", req.offset.max(0).to_string()),
                ],
            )
            .await?;
        let items = page
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|entry| entry.get("album"))
                    .filter_map(web_album)
                    .collect()
            })
            .unwrap_or_default();
        Ok(AlbumPage {
            total: page.get("total").and_then(Value::as_i64),
            hasMore: page.get("next").map(|v| !v.is_null()),
            items,
        })
    }

    pub async fn get_user_follows(&self, req: UserListRequest) -> Result<ArtistPage, ProviderError> {
        if req.offset > 0 {
            return Ok(ArtistPage {
                items: Vec::new(),
                total: None,
                hasMore: Some(false),
            });
        }
        let limit = spotify_limit(req.limit);
        let page = self
            .web_get(
                "me/following",
                &[
                    ("type", "artist".to_string()),
                    ("limit", limit.to_string()),
                ],
            )
            .await?;
        let artists = page
            .get("artists")
            .ok_or_else(|| ProviderError::invalid("Spotify following omitted artists"))?;
        let items = artists
            .get("items")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(web_catalog_artist).collect())
            .unwrap_or_default();
        let has_more = artists
            .get("next")
            .map(|v| !v.is_null())
            .or(Some(false));
        Ok(ArtistPage {
            total: artists.get("total").and_then(Value::as_i64),
            hasMore: has_more,
            items,
        })
    }

    pub async fn get_similar_songs(
        &self,
        req: SimilarSongsRequest,
    ) -> Result<TrackPage, ProviderError> {
        let limit = (req.limit.max(1) as usize).min(100);
        let session = self.ensure_session().await?;
        let ids = spclient_catalog::fetch_radio_track_ids(&session, &req.id, limit).await?;
        let items = self.resolve_tracks_ordered(&ids).await?;
        Ok(TrackPage {
            total: i64::try_from(items.len()).ok(),
            hasMore: Some(false),
            items,
        })
    }

    async fn collect_user_seed_tracks(&self, max_seeds: usize) -> Vec<String> {
        let mut seeds = Vec::new();
        if let Ok(likes) = self
            .get_like_list_page(PagedIdRequest {
                id: "self".to_string(),
                limit: 25,
                offset: 0,
            })
            .await
        {
            if !likes.items.is_empty() {
                let start = ((now_epoch_ms() / 60_000) as usize) % likes.items.len();
                for offset in 0..likes.items.len() {
                    let id = &likes.items[(start + offset) % likes.items.len()];
                    if !seeds.contains(id) {
                        seeds.push(id.clone());
                        if seeds.len() >= max_seeds {
                            return seeds;
                        }
                    }
                }
            }
        }
        if let Ok(playlists) = self
            .get_user_playlists(PagedIdRequest {
                id: "self".to_string(),
                limit: 10,
                offset: 0,
            })
            .await
        {
            for pl in playlists.items.iter().take(3) {
                if let Ok(tracks) = self
                    .get_playlist_tracks(PagedIdRequest {
                        id: pl.id.clone(),
                        limit: 10,
                        offset: 0,
                    })
                    .await
                {
                    for tr in tracks.items {
                        if !seeds.contains(&tr.id) {
                            seeds.push(tr.id);
                            if seeds.len() >= max_seeds {
                                return seeds;
                            }
                        }
                    }
                }
            }
        }
        seeds
    }

    pub async fn get_personal_fm(&self) -> Result<TrackPage, ProviderError> {
        let session = self.ensure_session().await?;
        let seeds = self.collect_user_seed_tracks(2).await;
        let Some(seed) = seeds.first() else {
            return Ok(TrackPage {
                items: Vec::new(),
                total: Some(0),
                hasMore: Some(false),
            });
        };
        let ids = spclient_catalog::fetch_radio_track_ids(&session, seed, 20).await?;
        let items = self.resolve_tracks_ordered(&ids).await?;
        Ok(TrackPage {
            total: i64::try_from(items.len()).ok(),
            hasMore: Some(!items.is_empty()),
            items,
        })
    }

    pub async fn get_recommended_songs(
        &self,
        req: RecommendationsRequest,
    ) -> Result<TrackPage, ProviderError> {
        let limit = (req.limit.max(1) as usize).min(100);
        let session = self.ensure_session().await?;
        let seeds = self.collect_user_seed_tracks(2).await;
        if seeds.is_empty() {
            return Ok(TrackPage {
                items: Vec::new(),
                total: Some(0),
                hasMore: Some(false),
            });
        }
        let mut combined_ids = Vec::new();
        for seed in &seeds {
            if let Ok(ids) = spclient_catalog::fetch_radio_track_ids(&session, seed, limit).await {
                for id in ids {
                    if !combined_ids.contains(&id) {
                        combined_ids.push(id);
                        if combined_ids.len() >= limit {
                            break;
                        }
                    }
                }
            }
            if combined_ids.len() >= limit {
                break;
            }
        }
        let items = self.resolve_tracks_ordered(&combined_ids).await?;
        Ok(TrackPage {
            total: i64::try_from(items.len()).ok(),
            hasMore: Some(false),
            items,
        })
    }
}

fn build_web_cache_key(scope: &str, path: &str, query: &[(&str, String)]) -> String {
    let mut pairs: Vec<(&str, &str)> = query.iter().map(|(k, v)| (*k, v.as_str())).collect();
    pairs.sort_unstable();
    let mut out = format!("{scope}|{path}");
    for (k, v) in pairs {
        out.push('|');
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

fn rate_limit_message(bucket: &str, wait_secs: u64, api_reason: Option<&str>) -> String {
    let reason_tag = api_reason
        .map(|r| format!(" ({r})"))
        .unwrap_or_default();
    if bucket == "shared_device_web_api" {
        format!(
            "HTTP 429 Too Many Requests{reason_tag}: Spotify 公共桌面 Client ID 触发限流，请等待约 {wait_secs} 秒；建议在音源设置中填写自建 Spotify Developer App 的 web_client_id / web_client_secret 以使用独立搜索配额"
        )
    } else {
        format!("HTTP 429 Too Many Requests{reason_tag}: retry after ~{wait_secs}s")
    }
}

impl StoredCredential {
    fn account_id(&self) -> Option<&str> {
        self.user_id
            .as_deref()
            .filter(|id| valid_account_id(id))
            .or_else(|| {
                self.username
                    .as_deref()
                    .filter(|id| *id != "UNKNOWN" && valid_account_id(id))
            })
    }
}

fn apply_account_profile(credential: &mut StoredCredential, profile: &Value) {
    credential.user_id = profile
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| valid_account_id(id))
        .map(str::to_owned);
    credential.display_name = profile
        .get("display_name")
        .and_then(Value::as_str)
        .filter(|name| !is_blank(name))
        .map(|name| cap_text(name, 2048));
    credential.avatar_url = profile
        .get("images")
        .and_then(Value::as_array)
        .and_then(|images| images.first())
        .and_then(|image| image.get("url"))
        .and_then(Value::as_str)
        .filter(|value| valid_avatar_url(value))
        .map(str::to_owned);
}

fn valid_avatar_url(value: &str) -> bool {
    value.encode_utf16().count() <= 16_384
        && !value.chars().any(|ch| ch < ' ')
        && url::Url::parse(value).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
        })
}

fn valid_account_id(id: &str) -> bool {
    !is_blank(id)
        && id.encode_utf16().count() <= 1024
        && !id.chars().any(|ch| ch.is_ascii_control())
}

pub(crate) fn is_blank(value: &str) -> bool {
    value.trim().is_empty()
}

pub(crate) fn cap_text(value: &str, max: usize) -> String {
    if value.chars().count() <= max {
        value.to_owned()
    } else {
        value.chars().take(max).collect()
    }
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 1024 && !value.bytes().any(|b| b < 32 || b == 127)
}

fn optional_text(value: Option<&Value>, max: usize) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| cap_text(s, max))
}

pub(crate) fn optional_url(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| s.starts_with("https://") || s.starts_with("http://"))
        .map(str::to_owned)
}

fn spotify_limit(limit: i32) -> i32 {
    limit.clamp(1, SPOTIFY_PAGE_LIMIT)
}

fn stream_temp_dir(base: Option<&Path>) -> Result<PathBuf, ProviderError> {
    let serial = STREAM_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
    let base = base
        .map(Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!(
        "cp_spotify_streams_{}_{}",
        std::process::id(),
        serial
    ));
    std::fs::create_dir_all(&dir)
        .map_err(|error| ProviderError::runtime(format!("Create audio temp directory: {error}")))?;
    Ok(dir)
}

fn pending_result(code: i32, message: &str) -> AuthActionResult {
    AuthActionResult {
        success: false,
        code: Some(code),
        status: Some(code),
        message: Some(message.to_string()),
        ..Default::default()
    }
}

fn random_key() -> String {
    use std::hash::{BuildHasher, Hasher};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u128(nanos);
    format!("spotify-{:016x}{:016x}", hasher.finish(), nanos as u64)
}

fn transport_error(context: &str, error: reqwest::Error) -> ProviderError {
    if error.is_timeout() {
        ProviderError::new("Timeout", format!("{context}: {error}"))
    } else {
        ProviderError::network(format!("{context}: {error}"))
    }
}

fn safe_upstream_message(value: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        "Spotify request failed".to_string()
    } else {
        value.chars().take(300).collect()
    }
}

fn encode_path(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn web_artist(value: &Value) -> Option<Artist> {
    let name = value
        .get("name")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())?;
    Some(Artist {
        id: value
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| valid_id(s))
            .map(str::to_owned),
        name: cap_text(name, 4096),
    })
}

fn web_track(value: &Value) -> Option<Track> {
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| valid_id(s))?;
    let artists = value
        .get("artists")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(web_artist).take(64).collect())
        .unwrap_or_default();
    let album = value.get("album");
    Some(Track {
        id: id.to_string(),
        title: cap_text(
            value
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())?
                .trim(),
            4096,
        ),
        artists,
        durationMs: value
            .get("duration_ms")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .max(0),
        album: optional_text(album.and_then(|a| a.get("name")), 4096),
        coverUrl: optional_url(
            album
                .and_then(|a| a.get("images"))
                .and_then(Value::as_array)
                .and_then(|items| items.first())
                .and_then(|v| v.get("url")),
        ),
    })
}

fn web_playlist(value: &Value) -> Option<Playlist> {
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| valid_id(s))?;
    let owner = value.get("owner");
    let images = value.get("images").and_then(Value::as_array);
    Some(Playlist {
        id: id.to_string(),
        title: cap_text(
            value
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())?
                .trim(),
            4096,
        ),
        coverUrl: optional_url(
            images
                .and_then(|items| items.first())
                .and_then(|v| v.get("url")),
        ),
        trackCount: value
            .get("tracks")
            .and_then(|t| t.get("total"))
            .and_then(Value::as_i64)
            .filter(|n| *n >= 0)
            .and_then(|n| i32::try_from(n).ok()),
        creatorId: owner
            .and_then(|o| o.get("id"))
            .and_then(Value::as_str)
            .filter(|s| valid_id(s))
            .map(str::to_owned),
        creatorName: owner
            .and_then(|o| o.get("display_name"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(|s| cap_text(s.trim(), 4096)),
        description: optional_text(value.get("description"), 65536),
    })
}

fn web_album(value: &Value) -> Option<Album> {
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| valid_id(s))?;
    let artists = value
        .get("artists")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(web_artist).take(64).collect())
        .unwrap_or_default();
    let images = value.get("images").and_then(Value::as_array);
    Some(Album {
        id: id.to_string(),
        title: cap_text(
            value
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())?
                .trim(),
            4096,
        ),
        artists,
        coverUrl: optional_url(
            images
                .and_then(|items| items.first())
                .and_then(|v| v.get("url")),
        ),
        trackCount: value
            .get("total_tracks")
            .and_then(Value::as_i64)
            .filter(|n| *n >= 0)
            .and_then(|n| i32::try_from(n).ok()),
        releasedAtEpochMs: value
            .get("release_date")
            .and_then(Value::as_str)
            .and_then(parse_release_date_ms),
        company: optional_text(value.get("label"), 4096),
        description: None,
    })
}

fn web_catalog_artist(value: &Value) -> Option<CatalogArtist> {
    let id = value
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| valid_id(s))?;
    Some(CatalogArtist {
        id: id.to_string(),
        name: cap_text(
            value
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())?
                .trim(),
            4096,
        ),
        avatarUrl: optional_url(
            value
                .get("images")
                .and_then(Value::as_array)
                .and_then(|items| items.first())
                .and_then(|v| v.get("url")),
        ),
        description: value
            .get("genres")
            .and_then(Value::as_array)
            .map(|genres| {
                genres
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .filter(|s| !s.is_empty())
            .map(|s| cap_text(&s, 65536)),
        aliases: Vec::new(),
        albumCount: None,
        trackCount: None,
    })
}

fn parse_release_date_ms(value: &str) -> Option<i64> {
    let parts = value.split('-').collect::<Vec<_>>();
    let year = parts.first()?.parse::<i32>().ok()?;
    let month = parts.get(1).and_then(|v| v.parse::<u8>().ok()).unwrap_or(1);
    let day = parts.get(2).and_then(|v| v.parse::<u8>().ok()).unwrap_or(1);
    let date =
        time::Date::from_calendar_date(year, time::Month::try_from(month).ok()?, day).ok()?;
    let datetime = date.with_hms(0, 0, 0).ok()?.assume_utc();
    Some(datetime.unix_timestamp().saturating_mul(1000))
}

struct TokenResponse {
    access_token: String,
    refresh_token: String,
    expires_at_epoch_ms: i64,
}

async fn refresh_access_token(
    http: &reqwest::Client,
    refresh_token: &str,
) -> Result<TokenResponse, ProviderError> {
    let response = http
        .post(TOKEN_URL)
        .form(&[
            ("client_id", DEVICE_CLIENT_ID),
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
        ])
        .send()
        .await
        .map_err(|e| transport_error("Spotify token refresh", e))?;
    let status = response.status();
    let body = response
        .json::<Value>()
        .await
        .map_err(|e| ProviderError::invalid(format!("Spotify token response: {e}")))?;
    if !status.is_success() {
        return Err(ProviderError::auth(
            "Spotify credential refresh failed; sign in again",
        ));
    }
    let access_token = body
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ProviderError::invalid("Spotify token response omitted access_token"))?;
    let expires_in = body
        .get("expires_in")
        .and_then(Value::as_u64)
        .unwrap_or(3600);
    Ok(TokenResponse {
        access_token: access_token.to_string(),
        refresh_token: body
            .get("refresh_token")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        expires_at_epoch_ms: now_epoch_ms().saturating_add((expires_in as i64) * 1000),
    })
}

async fn stream_handler(
    State(state): State<StreamState>,
    AxumPath(track_id): AxumPath<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let Some(owner) = state.inner.owner.upgrade() else {
        return (StatusCode::GONE, "provider session closed").into_response();
    };
    if owner.is_cancelled() {
        return (StatusCode::GONE, "provider session closed").into_response();
    }
    let quality = match params.get("quality").map(String::as_str) {
        Some(value) => match Quality::parse(value) {
            Some(quality) => quality,
            None => return (StatusCode::BAD_REQUEST, "Unsupported quality").into_response(),
        },
        None => Quality::Q320,
    };
    let range = parse_range(headers.get(header::RANGE));
    let start_hint = range.as_ref().and_then(|range| range.start).unwrap_or(0);
    let mut stream = match owner.prepare_stream(&track_id, quality, start_hint).await {
        Ok(stream) => stream,
        Err(error) => return upstream_error(error),
    };
    let total = stream.total();
    if total == 0 {
        return (StatusCode::NOT_FOUND, "Empty audio stream").into_response();
    }
    // A suffix range (`bytes=-N`) only reveals its start after the logical
    // total is known. Re-open the slice at that offset instead of decoding the
    // entire track from zero just to reach the tail.
    if let Some(suffix) = range.as_ref().and_then(|range| range.suffix) {
        let suffix_start = total.saturating_sub(suffix);
        if suffix_start > 0 {
            stream = match owner.prepare_stream(&track_id, quality, suffix_start).await {
                Ok(stream) => stream,
                Err(error) => return upstream_error(error),
            };
        }
    }
    let (start, end) = resolve_range(range.as_ref(), total);
    if start >= total || end <= start {
        let mut response =
            (StatusCode::RANGE_NOT_SATISFIABLE, "Range not satisfiable").into_response();
        if let Ok(value) = HeaderValue::from_str(&format!("bytes */{total}")) {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
        return response;
    }
    // Answer every satisfiable Range request with 206, including `bytes=0-`.
    // Some media engines use the status code alone to decide whether the
    // endpoint is seekable.
    let is_partial = range.is_some();
    let status = if is_partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, "audio/wav"),
            (header::ACCEPT_RANGES, "bytes"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        Body::from_stream(stream.read_sequential(start, end)),
    )
        .into_response();
    let length = end - start;
    response
        .headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    if is_partial {
        if let Ok(value) = HeaderValue::from_str(&format!("bytes {start}-{}/{total}", end - 1)) {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
    }
    response
}

fn upstream_error(error: ProviderError) -> Response {
    let status = match error.category {
        "NotFound" => StatusCode::NOT_FOUND,
        "Authentication" => StatusCode::UNAUTHORIZED,
        "RateLimit" => StatusCode::TOO_MANY_REQUESTS,
        "Timeout" => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::BAD_GATEWAY,
    };
    (status, error.message).into_response()
}

struct ByteRange {
    start: Option<u64>,
    end: Option<u64>,
    suffix: Option<u64>,
}

fn parse_range(value: Option<&HeaderValue>) -> Option<ByteRange> {
    let raw = value?.to_str().ok()?.trim().strip_prefix("bytes=")?;
    let first = raw.split(',').next()?.trim();
    if let Some(suffix) = first.strip_prefix('-') {
        return suffix.parse::<u64>().ok().map(|suffix| ByteRange {
            start: None,
            end: None,
            suffix: Some(suffix),
        });
    }
    let (start, end) = first.split_once('-')?;
    let start = start.trim().parse::<u64>().ok()?;
    let end = end.trim().parse::<u64>().ok().filter(|end| *end >= start);
    Some(ByteRange {
        start: Some(start),
        end,
        suffix: None,
    })
}

fn resolve_range(range: Option<&ByteRange>, total: u64) -> (u64, u64) {
    let Some(range) = range else {
        return (0, total);
    };
    if let Some(suffix) = range.suffix {
        let start = total.saturating_sub(suffix);
        return (start, total);
    }
    let start = range.start.unwrap_or(0).min(total);
    let end = range
        .end
        .map(|end| end.saturating_add(1))
        .unwrap_or(total)
        .min(total);
    (start, end.max(start))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_accept_only_http_proxies() {
        let http = Settings::parse(Some(r#"{"proxy":"http://127.0.0.1:7890"}"#));
        assert_eq!(http.proxy.as_deref(), Some("http://127.0.0.1:7890"));

        let https = Settings::parse(Some(r#"{"proxy":"https://proxy.example:8443"}"#));
        assert_eq!(https.proxy.as_deref(), Some("https://proxy.example:8443"));

        let socks = Settings::parse(Some(r#"{"proxy":"socks5://127.0.0.1:1080"}"#));
        assert_eq!(socks.proxy, None);
    }

    #[test]
    fn settings_parse_custom_web_app_credentials() {
        let snake = Settings::parse(Some(
            r#"{"web_client_id":"  cid-123 ","web_client_secret":"sec-456"}"#,
        ));
        assert_eq!(snake.custom_web_app(), Some(("cid-123", "sec-456")));

        let camel = Settings::parse(Some(
            r#"{"webClientId":"cid-abc","webClientSecret":"sec-def"}"#,
        ));
        assert_eq!(camel.custom_web_app(), Some(("cid-abc", "sec-def")));

        let partial = Settings::parse(Some(r#"{"web_client_id":"cid-only","web_client_secret":"  "}"#));
        assert_eq!(partial.custom_web_app(), None);
    }

    #[test]
    fn web_cache_key_sorts_query_parameters() {
        let k1 = build_web_cache_key(
            "app:cid",
            "search",
            &[("q", "abc".to_string()), ("type", "track".to_string())],
        );
        let k2 = build_web_cache_key(
            "app:cid",
            "search",
            &[("type", "track".to_string()), ("q", "abc".to_string())],
        );
        assert_eq!(k1, k2);
    }

    #[test]
    fn stream_temp_dir_honors_explicit_base() {
        let base = tempfile::tempdir().unwrap();
        let dir = stream_temp_dir(Some(base.path())).unwrap();
        assert!(dir.starts_with(base.path()));
        assert!(dir.is_dir());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
