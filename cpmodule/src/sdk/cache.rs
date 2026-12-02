//! Process-wide bounded TTL caches, single-flight coalescing, and 429 cooldown state.
//!
//! CPPlayer-KMP pools multiple `NativeSession` instances per provider context to run
//! concurrent UI calls. Sharing caches and rate-limit cooldowns across sessions ensures
//! a `429` or metadata hit on one lane immediately protects all sibling lanes.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::HeaderMap;
use serde_json::Value;
use tokio::sync::watch;

use super::models::{Album, AlbumDetails, CatalogArtist, Playlist, Track};
use super::spotify::ProviderError;

pub const CATALOG_TTL_MS: u64 = 10 * 60 * 1000;
pub const PLAYLIST_TTL_MS: u64 = 3 * 60 * 1000;
pub const WEB_CACHE_TTL_MS: u64 = 2 * 60 * 1000;
pub const SHORT_RETRY_MAX_SECS: u64 = 3;
pub const DEFAULT_COOLDOWN_SECS: u64 = 30;
pub const MAX_COOLDOWN_SECS: u64 = 120;

#[derive(Debug, Clone)]
struct CacheEntry<V> {
    value: V,
    inserted_at_ms: i64,
    last_used_ms: i64,
}

pub struct TtlCache<V> {
    entries: HashMap<String, CacheEntry<V>>,
    ttl_ms: u64,
    max_entries: usize,
}

impl<V: Clone> TtlCache<V> {
    pub fn new(ttl_ms: u64, max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            ttl_ms,
            max_entries: max_entries.max(1),
        }
    }

    pub fn get(&mut self, key: &str, now_ms: i64) -> Option<V> {
        let ttl = self.ttl_ms as i64;
        let expired = self
            .entries
            .get(key)
            .is_some_and(|entry| now_ms.saturating_sub(entry.inserted_at_ms) >= ttl);
        if expired {
            self.entries.remove(key);
            return None;
        }
        let entry = self.entries.get_mut(key)?;
        entry.last_used_ms = now_ms;
        Some(entry.value.clone())
    }

    pub fn insert(&mut self, key: String, value: V, now_ms: i64) {
        let ttl = self.ttl_ms as i64;
        self.entries
            .retain(|_, entry| now_ms.saturating_sub(entry.inserted_at_ms) < ttl);
        if !self.entries.contains_key(&key) && self.entries.len() >= self.max_entries {
            if let Some(evict_key) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used_ms)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&evict_key);
            }
        }
        self.entries.insert(
            key,
            CacheEntry {
                value,
                inserted_at_ms: now_ms,
                last_used_ms: now_ms,
            },
        );
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[derive(Debug, Clone)]
pub struct CachedArtistBundle {
    pub artist: CatalogArtist,
    pub top_tracks_by_country: Vec<(String, Vec<String>)>,
    pub album_ids: Vec<String>,
    pub related_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct CachedPlaylistBundle {
    pub playlist: Playlist,
    pub track_ids: Vec<String>,
}

type InflightResult = Result<Value, ProviderError>;
type InflightTx = Arc<watch::Sender<Option<InflightResult>>>;

pub struct SharedCache {
    pub tracks: Mutex<TtlCache<Track>>,
    pub albums: Mutex<TtlCache<Album>>,
    pub album_details: Mutex<TtlCache<AlbumDetails>>,
    pub artists: Mutex<TtlCache<CachedArtistBundle>>,
    pub playlists: Mutex<TtlCache<CachedPlaylistBundle>>,
    pub web_json: Mutex<TtlCache<Value>>,
    rate_limits: Mutex<HashMap<String, i64>>,
    inflight_web: Mutex<HashMap<String, InflightTx>>,
}

impl SharedCache {
    fn new() -> Self {
        Self {
            tracks: Mutex::new(TtlCache::new(CATALOG_TTL_MS, 1024)),
            albums: Mutex::new(TtlCache::new(CATALOG_TTL_MS, 256)),
            album_details: Mutex::new(TtlCache::new(CATALOG_TTL_MS, 256)),
            artists: Mutex::new(TtlCache::new(CATALOG_TTL_MS, 256)),
            playlists: Mutex::new(TtlCache::new(PLAYLIST_TTL_MS, 256)),
            web_json: Mutex::new(TtlCache::new(WEB_CACHE_TTL_MS, 256)),
            rate_limits: Mutex::new(HashMap::new()),
            inflight_web: Mutex::new(HashMap::new()),
        }
    }

    pub fn global() -> &'static Self {
        static CACHE: OnceLock<SharedCache> = OnceLock::new();
        CACHE.get_or_init(SharedCache::new)
    }

    pub fn check_cooldown(&self, bucket: &str, now_ms: i64) -> Option<u64> {
        let mut guard = self
            .rate_limits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let until_ms = *guard.get(bucket)?;
        if until_ms <= now_ms {
            guard.remove(bucket);
            return None;
        }
        let remaining_ms = (until_ms - now_ms) as u64;
        Some(remaining_ms.div_ceil(1000).max(1))
    }

    pub fn set_cooldown_secs(&self, bucket: &str, secs: u64, now_ms: i64) {
        let clamped = secs.clamp(1, MAX_COOLDOWN_SECS);
        let until_ms = now_ms.saturating_add((clamped as i64) * 1000);
        let mut guard = self
            .rate_limits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .entry(bucket.to_string())
            .and_modify(|existing| {
                if until_ms > *existing {
                    *existing = until_ms;
                }
            })
            .or_insert(until_ms);
    }

    pub fn clear_cooldown(&self, bucket: &str) {
        self.rate_limits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(bucket);
    }

    /// Joins an existing in-flight Web API request for `key` or becomes the leader.
    pub fn acquire_inflight(&'static self, key: &str) -> InflightRole {
        let mut guard = self
            .inflight_web
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(tx) = guard.get(key) {
            return InflightRole::Follower(tx.subscribe());
        }
        let (tx, _rx) = watch::channel(None);
        let tx = Arc::new(tx);
        guard.insert(key.to_string(), tx.clone());
        InflightRole::Leader(InflightGuard {
            key: key.to_string(),
            tx,
            completed: false,
            cache: self,
        })
    }
}

pub enum InflightRole {
    Leader(InflightGuard),
    Follower(watch::Receiver<Option<InflightResult>>),
}

pub struct InflightGuard {
    key: String,
    tx: InflightTx,
    completed: bool,
    cache: &'static SharedCache,
}

impl InflightGuard {
    pub fn finish(mut self, result: InflightResult) {
        self.cache
            .inflight_web
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.key);
        let _ = self.tx.send(Some(result));
        self.completed = true;
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.cache
                .inflight_web
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&self.key);
            // Notify followers that the leader was cancelled before completion.
            let _ = self.tx.send(Some(Err(ProviderError::cancelled())));
        }
    }
}

pub fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

pub fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get("retry-after")?.to_str().ok()?.trim();
    raw.parse::<u64>().ok().filter(|&secs| secs > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn ttl_cache_expires_and_evicts_oldest() {
        let mut cache = TtlCache::new(1_000, 2);
        cache.insert("a".to_string(), 1, 100);
        cache.insert("b".to_string(), 2, 200);
        assert_eq!(cache.get("a", 300), Some(1));
        // Inserting "c" should evict "b" because "a" was touched more recently (at 300).
        cache.insert("c".to_string(), 3, 400);
        assert_eq!(cache.get("a", 500), Some(1));
        assert_eq!(cache.get("b", 500), None);
        assert_eq!(cache.get("c", 500), Some(3));
        // At 1100, "a" (inserted at 100) is expired.
        assert_eq!(cache.get("a", 1100), None);
        assert_eq!(cache.get("c", 1100), Some(3));
    }

    #[test]
    fn cooldown_gates_and_expires() {
        let cache = SharedCache::new();
        cache.set_cooldown_secs("bucket-test", 15, 10_000);
        assert_eq!(cache.check_cooldown("bucket-test", 10_500), Some(15));
        assert_eq!(cache.check_cooldown("bucket-test", 24_100), Some(1));
        assert_eq!(cache.check_cooldown("bucket-test", 25_000), None);
    }

    #[test]
    fn retry_after_parses_positive_seconds() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", HeaderValue::from_static("12"));
        assert_eq!(parse_retry_after_secs(&headers), Some(12));

        headers.insert("retry-after", HeaderValue::from_static("0"));
        assert_eq!(parse_retry_after_secs(&headers), None);

        headers.insert("retry-after", HeaderValue::from_static("invalid"));
        assert_eq!(parse_retry_after_secs(&headers), None);
    }
}
