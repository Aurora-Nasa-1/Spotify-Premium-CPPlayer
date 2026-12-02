//! Shared session logic for JNI and C ABI entry points.
//!
//! Handles are process-local registry IDs, never raw pointers. That keeps
//! `cancel`/`close` safe after a session has been closed and lets an in-flight
//! invoke keep its `Arc` alive until it returns.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use super::operations::tags;
use super::spotify::{ProviderError, SpotifySession};
use super::wire::{WireReader, WireWriter};

pub struct NativeSessionHandle {
    pub session: Arc<SpotifySession>,
    /// Serialize invokes on one handle. The host does not use concurrent
    /// invokes on a single session, but keeping this guard makes cancel/close
    /// deterministic when embedded callers do.
    invoke_lock: Mutex<()>,
    closed: AtomicBool,
}

impl NativeSessionHandle {
    pub fn new(
        provider_id: String,
        account_id: String,
        credential: Option<String>,
        settings: Option<String>,
        temp_root: Option<PathBuf>,
    ) -> Result<Self, ProviderError> {
        let session =
            SpotifySession::create(provider_id, account_id, credential, settings, temp_root)?;
        Ok(Self {
            session,
            invoke_lock: Mutex::new(()),
            closed: AtomicBool::new(false),
        })
    }
}

static NEXT_HANDLE: AtomicI64 = AtomicI64::new(1);
static SESSIONS: OnceLock<Mutex<HashMap<i64, Arc<NativeSessionHandle>>>> = OnceLock::new();

fn sessions() -> &'static Mutex<HashMap<i64, Arc<NativeSessionHandle>>> {
    SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn lookup(handle: i64) -> Option<Arc<NativeSessionHandle>> {
    if handle == 0 {
        return None;
    }
    sessions()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&handle)
        .cloned()
}

pub fn create_session_handle(
    provider_id: String,
    account_id: String,
    credential: Option<String>,
    settings: Option<String>,
    temp_root: Option<PathBuf>,
) -> Result<i64, ProviderError> {
    let handle =
        NativeSessionHandle::new(provider_id, account_id, credential, settings, temp_root)?;
    let id = NEXT_HANDLE.fetch_add(1, Ordering::SeqCst);
    sessions()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(id, Arc::new(handle));
    Ok(id)
}

pub fn invoke_session(handle: i64, operation: i32, input: &[u8]) -> Option<Vec<u8>> {
    let handle = lookup(handle)?;
    if handle.closed.load(Ordering::SeqCst) {
        return None;
    }
    let _guard = handle
        .invoke_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if handle.closed.load(Ordering::SeqCst) {
        return None;
    }
    let epoch = handle.session.cancel_epoch();
    // Panics deliberately escape to the ABI boundary, where cpp_invoke returns
    // INVOKE_FAILED and JNI returns null instead of fabricating a business
    // failure. The ABI contract reserves internal panics for the ABI layer.
    let response = handle.session.runtime().block_on(async {
        tokio::select! {
            result = dispatch(handle.session.clone(), operation, input) => result,
            _ = handle.session.cancelled(epoch) => Err(ProviderError::cancelled()),
        }
    });
    Some(match response {
        Ok(bytes) => {
            let mut out = Vec::with_capacity(bytes.len() + 1);
            out.push(0);
            out.extend_from_slice(&bytes);
            out
        }
        Err(error) => {
            let mut out = Vec::with_capacity(128);
            out.push(1);
            let mut writer = WireWriter::new();
            error.into_failure().write(&mut writer);
            out.extend_from_slice(&writer.finish().unwrap_or_default());
            out
        }
    })
}

pub fn cancel_session(handle: i64) {
    if let Some(handle) = lookup(handle) {
        handle.session.cancel();
    }
}

pub fn close_session(handle: i64) {
    let Some(handle) = sessions()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(&handle)
    else {
        return;
    };
    handle.closed.store(true, Ordering::SeqCst);
    handle.session.cancel();
    // Wait for an invoke that already passed the closed check. The Arc above
    // keeps the session alive even if another thread is still using it.
    let _guard = handle
        .invoke_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    handle.session.close();
}

async fn dispatch(
    session: Arc<SpotifySession>,
    operation: i32,
    input: &[u8],
) -> Result<Vec<u8>, ProviderError> {
    let mut reader = WireReader::new(input)
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    match operation {
        tags::CAPABILITIES => {
            let _ = super::models::Bytes::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let capabilities = super::models::Capabilities {
                supported: super::operations::supported_capabilities()
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
            };
            let mut w = WireWriter::new();
            capabilities.write(&mut w);
            w.finish()
                .map_err(|e| ProviderError::invalid(format!("Wire encoding error: {e}")))
        }
        tags::SEARCH => {
            let request = super::models::SearchRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_search(&request)?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let page = session.search_tracks(request).await?;
            encode(page)
        }
        tags::GET => {
            let request = super::models::IdRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_id(&request.id)?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let track = session.get_track(&request.id).await?;
            encode(track)
        }
        tags::GETMANY => {
            let request = super::models::BatchRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            for id in &request.ids {
                validate_id(id)?;
            }
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let batch = session.get_tracks(&request.ids).await?;
            encode(batch)
        }
        tags::RESOLVE => {
            let request = super::models::ResolveRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_id(&request.id)?;
            if request.quality.trim().is_empty() {
                return Err(ProviderError::invalid("Quality key must not be blank"));
            }
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let resource = session.resolve(request).await?;
            encode(resource)
        }
        tags::GETLYRICS => {
            let request = super::models::IdRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_id(&request.id)?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let lyrics = session.get_lyrics(&request.id).await?;
            encode(lyrics)
        }
        tags::SEARCHPLAYLISTS => {
            let request = read_search(&mut reader)?;
            let page = session.search_playlists(request).await?;
            encode(page)
        }
        tags::GETPLAYLIST => {
            let request = read_id(&mut reader)?;
            let playlist = session.get_playlist(&request.id).await?;
            encode(playlist)
        }
        tags::GETPLAYLISTTRACKS => {
            let request = read_paged(&mut reader)?;
            let page = session.get_playlist_tracks(request).await?;
            encode(page)
        }
        tags::GETUSERPLAYLISTS => {
            let request = read_paged(&mut reader)?;
            let page = session.get_user_playlists(request).await?;
            encode(page)
        }
        tags::SEARCHALBUMS => {
            let request = read_search(&mut reader)?;
            let page = session.search_albums(request).await?;
            encode(page)
        }
        tags::GETALBUM => {
            let request = read_id(&mut reader)?;
            let album = session.get_album(&request.id).await?;
            encode(album)
        }
        tags::SEARCHARTISTS => {
            let request = read_search(&mut reader)?;
            let page = session.search_artists(request).await?;
            encode(page)
        }
        tags::GETARTIST => {
            let request = read_id(&mut reader)?;
            let artist = session.get_artist(&request.id).await?;
            encode(artist)
        }
        tags::GETARTISTTRACKS => {
            let request = read_paged(&mut reader)?;
            let page = session.get_artist_tracks(request).await?;
            encode(page)
        }
        tags::GETARTISTALBUMS => {
            let request = read_paged(&mut reader)?;
            let page = session.get_artist_albums(request).await?;
            encode(page)
        }
        tags::GETRECOMMENDEDSONGS => {
            let request = super::models::RecommendationsRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            if !(1..=500).contains(&request.limit) || request.mode.len() > 256 {
                return Err(ProviderError::invalid("Invalid recommendations arguments"));
            }
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let page = session.get_recommended_songs(request).await?;
            encode(page)
        }
        tags::GETUSERPROFILE => {
            let request = super::models::UserRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_id(&request.id)?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let profile = session.get_user_profile(&request.id).await?;
            encode(profile)
        }
        tags::GETUSERFOLLOWS => {
            let request = read_user_list(&mut reader)?;
            let page = session.get_user_follows(request).await?;
            encode(page)
        }
        tags::GETLIKELIST => {
            let request = super::models::UserRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_id(&request.id)?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let ids = session.get_like_list(&request.id).await?;
            encode(ids)
        }
        tags::GETUSERALBUMS => {
            let request = read_user_list(&mut reader)?;
            let page = session.get_user_albums(request).await?;
            encode(page)
        }
        tags::GETPERSONALFM => {
            let _ = super::models::Bytes::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let page = session.get_personal_fm().await?;
            encode(page)
        }
        tags::GETSIMILARSONGS => {
            let request = super::models::SimilarSongsRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            validate_id(&request.id)?;
            if !(1..=500).contains(&request.limit) {
                return Err(ProviderError::invalid("Invalid similar-songs limit"));
            }
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            let page = session.get_similar_songs(request).await?;
            encode(page)
        }
        tags::GETSIMILARARTISTS => {
            let request = read_id(&mut reader)?;
            let page = session.get_similar_artists(&request.id).await?;
            encode(page)
        }
        tags::GETLIKELISTPAGE => {
            let request = read_paged(&mut reader)?;
            let page = session.get_like_list_page(request).await?;
            encode(page)
        }
        tags::GETCURRENTACCOUNT => {
            let _ = super::models::Bytes::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            encode(session.current_account().await?)
        }
        tags::AUTHENTICATE => {
            let request = super::models::AuthActionRequest::read(&mut reader)
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            reader
                .finish()
                .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
            encode(session.authenticate(request).await?)
        }
        other => Err(ProviderError::unsupported(format!(
            "Unsupported operation tag: {other}"
        ))),
    }
}

fn encode<T>(value: T) -> Result<Vec<u8>, ProviderError>
where
    T: WireSerialize,
{
    let mut writer = WireWriter::new();
    value.write_wire(&mut writer);
    writer
        .finish()
        .map_err(|e| ProviderError::invalid(format!("Wire encoding error: {e}")))
}

trait WireSerialize {
    fn write_wire(&self, writer: &mut WireWriter);
}

impl<T> WireSerialize for T
where
    T: WireWrite,
{
    fn write_wire(&self, writer: &mut WireWriter) {
        self.write(writer);
    }
}

pub trait WireWrite {
    fn write(&self, writer: &mut WireWriter);
}

macro_rules! wire_write {
    ($($ty:ty),* $(,)?) => {
        $(impl WireWrite for $ty {
            fn write(&self, writer: &mut WireWriter) { <$ty>::write(self, writer); }
        })*
    };
}

wire_write!(
    super::models::Capabilities,
    super::models::Track,
    super::models::TrackPage,
    super::models::TrackBatch,
    super::models::MediaResource,
    super::models::Lyrics,
    super::models::Playlist,
    super::models::PlaylistPage,
    super::models::Album,
    super::models::AlbumPage,
    super::models::AlbumDetails,
    super::models::CatalogArtist,
    super::models::ArtistPage,
    super::models::UserProfile,
    super::models::IdList,
    super::models::IdPage,
    super::models::AccountSession,
    super::models::AuthActionResult,
);

fn read_id(reader: &mut WireReader) -> Result<super::models::IdRequest, ProviderError> {
    let request = super::models::IdRequest::read(reader)
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    validate_id(&request.id)?;
    reader
        .finish()
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    Ok(request)
}

fn read_paged(reader: &mut WireReader) -> Result<super::models::PagedIdRequest, ProviderError> {
    let request = super::models::PagedIdRequest::read(reader)
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    validate_id(&request.id)?;
    if !(1..=500).contains(&request.limit) || request.offset < 0 {
        return Err(ProviderError::invalid("Invalid paging arguments"));
    }
    reader
        .finish()
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    Ok(request)
}

fn read_user_list(reader: &mut WireReader) -> Result<super::models::UserListRequest, ProviderError> {
    let request = super::models::UserListRequest::read(reader)
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    validate_id(&request.id)?;
    if !(1..=500).contains(&request.limit) || request.offset < 0 {
        return Err(ProviderError::invalid("Invalid paging arguments"));
    }
    reader
        .finish()
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    Ok(request)
}

fn read_search(reader: &mut WireReader) -> Result<super::models::SearchRequest, ProviderError> {
    let request = super::models::SearchRequest::read(reader)
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    validate_search(&request)?;
    reader
        .finish()
        .map_err(|e| ProviderError::invalid(format!("Wire decoding error: {e}")))?;
    Ok(request)
}

fn validate_search(request: &super::models::SearchRequest) -> Result<(), ProviderError> {
    if request.keyword.trim().is_empty() || request.keyword.len() > 4096 {
        return Err(ProviderError::invalid("Invalid search keyword"));
    }
    if !(1..=500).contains(&request.limit) || request.offset < 0 {
        return Err(ProviderError::invalid("Invalid search paging arguments"));
    }
    Ok(())
}

fn validate_id(id: &str) -> Result<(), ProviderError> {
    if id.is_empty() || id.len() > 1024 || id.bytes().any(|b| b < 32 || b == 127) {
        return Err(ProviderError::invalid("Invalid opaque ID"));
    }
    Ok(())
}
