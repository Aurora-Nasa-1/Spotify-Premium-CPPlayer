//! SpClient / librespot-metadata helpers for fetching catalog data without
//! hitting the heavily rate-limited public Spotify Web API (`api.spotify.com/v1`).

use std::collections::{HashMap, HashSet};

use librespot_core::file_id::FileId;
use librespot_core::session::Session;
use librespot_core::spotify_id::SpotifyId;
use librespot_core::spotify_uri::SpotifyUri;
use librespot_metadata::image::{ImageSize, Images, PictureSizes};
use librespot_metadata::playlist::list::SelectedListContent;
use librespot_metadata::{Album as MetaAlbum, Artist as MetaArtist, Metadata, Playlist as MetaPlaylist, Track as MetaTrack};
use librespot_protocol::extended_metadata::{
    BatchedEntityRequest, EntityRequest, ExtensionQuery,
};
use librespot_protocol::extension_kind::ExtensionKind;
use librespot_protocol::metadata::{
    Album as ProtoAlbum, Artist as ProtoArtist, Track as ProtoTrack,
};
use librespot_protocol::playlist4_external::SelectedListContent as ProtoSelectedListContent;
use protobuf::{EnumOrUnknown, Message};
use serde_json::Value;

use super::cache::{CachedArtistBundle, CachedPlaylistBundle};
use super::models::{Album, Artist, CatalogArtist, Playlist, Track, UserProfile};
use super::spotify::{ProviderError, cap_text, is_blank, optional_url};

const EXTENDED_BATCH_LIMIT: usize = 50;

pub fn image_url_from_file_id(session: &Session, file_id: &FileId) -> Option<String> {
    if file_id.0 == [0u8; 20] {
        return None;
    }
    let hex = file_id.to_base16();
    let url = match session.get_user_attribute("image-url") {
        Some(template) if template.contains("{file_id}") => template.replace("{file_id}", &hex),
        _ => format!("https://i.scdn.co/image/{hex}"),
    };
    optional_url(Some(&Value::String(url)))
}

pub fn best_image_url(session: &Session, images: &Images) -> Option<String> {
    let preferred = [
        ImageSize::LARGE,
        ImageSize::DEFAULT,
        ImageSize::XLARGE,
        ImageSize::SMALL,
    ];
    for size in preferred {
        if let Some(img) = images.iter().find(|img| img.size == size) {
            if let Some(url) = image_url_from_file_id(session, &img.id) {
                return Some(url);
            }
        }
    }
    images
        .iter()
        .find_map(|img| image_url_from_file_id(session, &img.id))
}

fn best_picture_url(session: &Session, sizes: &PictureSizes, raw_picture: &[u8]) -> Option<String> {
    for preferred in ["xlarge", "large", "default", "small"] {
        if let Some(pic) = sizes
            .iter()
            .find(|p| p.target_name.eq_ignore_ascii_case(preferred))
        {
            if let Some(url) = optional_url(Some(&Value::String(pic.url.clone()))) {
                return Some(url);
            }
        }
    }
    for pic in sizes.iter() {
        if let Some(url) = optional_url(Some(&Value::String(pic.url.clone()))) {
            return Some(url);
        }
    }
    if !raw_picture.is_empty() && raw_picture.len() <= 20 {
        let fid = FileId::from_raw(raw_picture);
        return image_url_from_file_id(session, &fid);
    }
    None
}

pub fn meta_track_to_sdk(session: &Session, track: &MetaTrack) -> Option<Track> {
    let title = track.name.trim();
    if title.is_empty() {
        return None;
    }
    let artists = track
        .artists
        .iter()
        .filter(|a| !a.name.trim().is_empty())
        .take(64)
        .map(|a| Artist {
            id: Some(a.id.to_id()),
            name: cap_text(a.name.trim(), 4096),
        })
        .collect();
    let album_name = track.album.name.trim();
    let album = if album_name.is_empty() {
        None
    } else {
        Some(cap_text(album_name, 4096))
    };
    let cover_url = best_image_url(session, &track.album.covers)
        .or_else(|| best_image_url(session, &track.album.cover_group));
    Some(Track {
        id: track.id.to_id(),
        title: cap_text(title, 4096),
        artists,
        durationMs: i64::from(track.duration.max(0)),
        album,
        coverUrl: cover_url,
    })
}

pub fn meta_album_to_sdk(session: &Session, album: &MetaAlbum) -> Option<(Album, Vec<String>)> {
    let title = album.name.trim();
    if title.is_empty() {
        return None;
    }
    let artists = album
        .artists
        .iter()
        .filter(|a| !a.name.trim().is_empty())
        .take(64)
        .map(|a| Artist {
            id: Some(a.id.to_id()),
            name: cap_text(a.name.trim(), 4096),
        })
        .collect();
    let cover_url = best_image_url(session, &album.covers)
        .or_else(|| best_image_url(session, &album.cover_group));
    let track_ids: Vec<String> = album
        .tracks()
        .filter_map(|uri| match uri {
            SpotifyUri::Track { id } => Some(id.to_base62()),
            _ => None,
        })
        .collect();
    let released_at = if album.date.year() > 0 {
        Some(album.date.as_timestamp_ms())
    } else {
        None
    };
    let company = (!album.label.trim().is_empty()).then(|| cap_text(album.label.trim(), 4096));
    let sdk_album = Album {
        id: album.id.to_id(),
        title: cap_text(title, 4096),
        artists,
        coverUrl: cover_url,
        trackCount: i32::try_from(track_ids.len()).ok(),
        releasedAtEpochMs: released_at,
        company,
        description: None,
    };
    Some((sdk_album, track_ids))
}

pub fn meta_artist_to_bundle(session: &Session, artist: &MetaArtist) -> Option<CachedArtistBundle> {
    let name = artist.name.trim();
    if name.is_empty() {
        return None;
    }
    let avatar_url = best_image_url(session, &artist.portraits)
        .or_else(|| best_image_url(session, &artist.portrait_group));
    let description = artist
        .biographies
        .iter()
        .map(|b| b.text.trim())
        .find(|t| !t.is_empty())
        .map(|t| cap_text(t, 65536));

    let mut seen_albums = HashSet::new();
    let mut album_ids = Vec::new();
    for uri in artist
        .albums_current()
        .chain(artist.singles_current())
        .chain(artist.compilations_current())
    {
        if let SpotifyUri::Album { id } = uri {
            let b62 = id.to_base62();
            if seen_albums.insert(b62.clone()) {
                album_ids.push(b62);
            }
        }
    }

    let top_tracks_by_country = artist
        .top_tracks
        .iter()
        .map(|tt| {
            let ids = tt
                .tracks
                .iter()
                .filter_map(|uri| match uri {
                    SpotifyUri::Track { id } => Some(id.to_base62()),
                    _ => None,
                })
                .collect();
            (tt.country.clone(), ids)
        })
        .collect();

    let related_ids = artist
        .related
        .iter()
        .map(|rel| rel.id.to_id())
        .collect();

    let catalog = CatalogArtist {
        id: artist.id.to_id(),
        name: cap_text(name, 4096),
        avatarUrl: avatar_url,
        description,
        aliases: Vec::new(),
        albumCount: i32::try_from(album_ids.len()).ok(),
        trackCount: None,
    };

    Some(CachedArtistBundle {
        artist: catalog,
        top_tracks_by_country,
        album_ids,
        related_ids,
    })
}

pub fn meta_playlist_to_bundle(
    session: &Session,
    playlist: &MetaPlaylist,
) -> Option<CachedPlaylistBundle> {
    let title = playlist.name().trim();
    if title.is_empty() {
        return None;
    }
    let owner = match &playlist.id {
        SpotifyUri::Playlist { user, .. } => user.clone(),
        _ => None,
    }
    .filter(|u| !is_blank(u));
    let cover_url = best_picture_url(
        session,
        &playlist.attributes.picture_sizes,
        &playlist.attributes.picture,
    );
    let description = (!playlist.attributes.description.trim().is_empty())
        .then(|| cap_text(playlist.attributes.description.trim(), 65536));
    let track_ids: Vec<String> = playlist
        .tracks()
        .filter_map(|uri| match uri {
            SpotifyUri::Track { id } => Some(id.to_base62()),
            _ => None,
        })
        .collect();
    let track_count = (playlist.length >= 0)
        .then_some(playlist.length)
        .or_else(|| i32::try_from(track_ids.len()).ok());
    let sdk_playlist = Playlist {
        id: playlist.id.to_id(),
        title: cap_text(title, 4096),
        coverUrl: cover_url,
        trackCount: track_count,
        creatorId: owner.clone(),
        creatorName: owner.map(|u| cap_text(&u, 4096)),
        description,
    };
    Some(CachedPlaylistBundle {
        playlist: sdk_playlist,
        track_ids,
    })
}

async fn fetch_extended_raw(
    session: &Session,
    kind: ExtensionKind,
    uris: &[SpotifyUri],
) -> Result<Vec<(String, Vec<u8>)>, ProviderError> {
    if uris.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(uris.len());
    for chunk in uris.chunks(EXTENDED_BATCH_LIMIT) {
        let req = BatchedEntityRequest {
            entity_request: chunk
                .iter()
                .map(|uri| EntityRequest {
                    entity_uri: uri.to_uri(),
                    query: vec![ExtensionQuery {
                        extension_kind: EnumOrUnknown::new(kind),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let res = session
            .spclient()
            .get_extended_metadata(req)
            .await
            .map_err(|e| ProviderError::network(format!("SpClient metadata: {e}")))?;
        for array in res.extended_metadata {
            for item in array.extension_data {
                if let Some(any) = item.extension_data.into_option() {
                    if !any.value.is_empty() {
                        out.push((item.entity_uri, any.value));
                    }
                }
            }
        }
    }
    Ok(out)
}

pub async fn fetch_tracks_batch(
    session: &Session,
    ids: &[String],
) -> Result<HashMap<String, Track>, ProviderError> {
    let mut uris = Vec::with_capacity(ids.len());
    for id in ids {
        if let Ok(sp_id) = SpotifyId::from_base62(id) {
            uris.push(SpotifyUri::Track { id: sp_id });
        }
    }
    let raw_items = fetch_extended_raw(session, ExtensionKind::TRACK_V4, &uris).await?;
    let mut result = HashMap::with_capacity(raw_items.len());
    for (_uri, bytes) in raw_items {
        if let Ok(proto) = ProtoTrack::parse_from_bytes(&bytes) {
            if let Ok(meta) = MetaTrack::try_from(&proto) {
                if let Some(sdk) = meta_track_to_sdk(session, &meta) {
                    result.insert(sdk.id.clone(), sdk);
                }
            }
        }
    }
    Ok(result)
}

pub async fn fetch_albums_batch(
    session: &Session,
    ids: &[String],
) -> Result<HashMap<String, Album>, ProviderError> {
    let mut uris = Vec::with_capacity(ids.len());
    for id in ids {
        if let Ok(sp_id) = SpotifyId::from_base62(id) {
            uris.push(SpotifyUri::Album { id: sp_id });
        }
    }
    let raw_items = fetch_extended_raw(session, ExtensionKind::ALBUM_V4, &uris).await?;
    let mut result = HashMap::with_capacity(raw_items.len());
    for (_uri, bytes) in raw_items {
        if let Ok(proto) = ProtoAlbum::parse_from_bytes(&bytes) {
            if let Ok(meta) = MetaAlbum::try_from(&proto) {
                if let Some((sdk_album, _)) = meta_album_to_sdk(session, &meta) {
                    result.insert(sdk_album.id.clone(), sdk_album);
                }
            }
        }
    }
    Ok(result)
}

pub async fn fetch_artists_batch(
    session: &Session,
    ids: &[String],
) -> Result<HashMap<String, CachedArtistBundle>, ProviderError> {
    let mut uris = Vec::with_capacity(ids.len());
    for id in ids {
        if let Ok(sp_id) = SpotifyId::from_base62(id) {
            uris.push(SpotifyUri::Artist { id: sp_id });
        }
    }
    let raw_items = fetch_extended_raw(session, ExtensionKind::ARTIST_V4, &uris).await?;
    let mut result = HashMap::with_capacity(raw_items.len());
    for (_uri, bytes) in raw_items {
        if let Ok(proto) = ProtoArtist::parse_from_bytes(&bytes) {
            if let Ok(meta) = MetaArtist::try_from(&proto) {
                if let Some(bundle) = meta_artist_to_bundle(session, &meta) {
                    result.insert(bundle.artist.id.clone(), bundle);
                }
            }
        }
    }
    Ok(result)
}

pub async fn fetch_single_track(session: &Session, id: &str) -> Result<Track, ProviderError> {
    let sp_id = SpotifyId::from_base62(id)
        .map_err(|_| ProviderError::invalid("Invalid Spotify track ID"))?;
    let uri = SpotifyUri::Track { id: sp_id };
    let meta = MetaTrack::get(session, &uri)
        .await
        .map_err(|e| ProviderError::not_found(format!("Spotify track metadata: {e}")))?;
    meta_track_to_sdk(session, &meta)
        .ok_or_else(|| ProviderError::invalid("Spotify track metadata is incomplete"))
}

pub async fn fetch_single_album(
    session: &Session,
    id: &str,
) -> Result<(Album, Vec<String>), ProviderError> {
    let sp_id = SpotifyId::from_base62(id)
        .map_err(|_| ProviderError::invalid("Invalid Spotify album ID"))?;
    let uri = SpotifyUri::Album { id: sp_id };
    let meta = MetaAlbum::get(session, &uri)
        .await
        .map_err(|e| ProviderError::not_found(format!("Spotify album metadata: {e}")))?;
    meta_album_to_sdk(session, &meta)
        .ok_or_else(|| ProviderError::invalid("Spotify album metadata is incomplete"))
}

pub async fn fetch_single_artist(
    session: &Session,
    id: &str,
) -> Result<CachedArtistBundle, ProviderError> {
    let sp_id = SpotifyId::from_base62(id)
        .map_err(|_| ProviderError::invalid("Invalid Spotify artist ID"))?;
    let uri = SpotifyUri::Artist { id: sp_id };
    let meta = MetaArtist::get(session, &uri)
        .await
        .map_err(|e| ProviderError::not_found(format!("Spotify artist metadata: {e}")))?;
    meta_artist_to_bundle(session, &meta)
        .ok_or_else(|| ProviderError::invalid("Spotify artist metadata is incomplete"))
}

pub async fn fetch_single_playlist(
    session: &Session,
    id: &str,
) -> Result<CachedPlaylistBundle, ProviderError> {
    let sp_id = SpotifyId::from_base62(id)
        .map_err(|_| ProviderError::invalid("Invalid Spotify playlist ID"))?;
    let uri = SpotifyUri::Playlist {
        id: sp_id,
        user: None,
    };
    let meta = MetaPlaylist::get(session, &uri)
        .await
        .map_err(|e| ProviderError::not_found(format!("Spotify playlist metadata: {e}")))?;
    meta_playlist_to_bundle(session, &meta)
        .ok_or_else(|| ProviderError::invalid("Spotify playlist metadata is incomplete"))
}

pub async fn fetch_rootlist_playlists(
    session: &Session,
    offset: usize,
    limit: usize,
) -> Result<(Vec<Playlist>, Option<i64>, bool), ProviderError> {
    // Request the full rootlist window once (usually <= 500) so folders can be filtered out
    // cleanly before paging.
    let bytes = session
        .spclient()
        .get_rootlist(0, Some(500))
        .await
        .map_err(|e| ProviderError::network(format!("SpClient rootlist: {e}")))?;
    let proto = ProtoSelectedListContent::parse_from_bytes(&bytes)
        .map_err(|e| ProviderError::invalid(format!("Rootlist decode: {e}")))?;
    let root = SelectedListContent::try_from(&proto)
        .map_err(|e| ProviderError::invalid(format!("Rootlist conversion: {e}")))?;

    let mut all = Vec::new();
    let meta_items = &root.contents.meta_items;
    for (idx, item) in root.contents.items.iter().enumerate() {
        let SpotifyUri::Playlist { id, user } = &item.id else {
            continue;
        };
        let meta = meta_items.get(idx);
        let title = meta
            .map(|m| m.attributes.name.trim())
            .filter(|s| !s.is_empty())
            .map(|s| cap_text(s, 4096));
        let Some(title) = title else {
            continue;
        };
        let owner = meta
            .map(|m| m.owner_username.as_str())
            .filter(|u| !is_blank(u))
            .map(str::to_owned)
            .or_else(|| user.clone().filter(|u| !is_blank(u)));
        let cover_url = meta.and_then(|m| {
            best_picture_url(session, &m.attributes.picture_sizes, &m.attributes.picture)
        });
        let description = meta
            .map(|m| m.attributes.description.trim())
            .filter(|s| !s.is_empty())
            .map(|s| cap_text(s, 65536));
        let track_count = meta.map(|m| m.length.max(0));
        all.push(Playlist {
            id: id.to_base62(),
            title,
            coverUrl: cover_url,
            trackCount: track_count,
            creatorId: owner.clone(),
            creatorName: owner.map(|u| cap_text(&u, 4096)),
            description,
        });
    }

    let total = i64::try_from(all.len()).ok();
    let page_items: Vec<Playlist> = all.iter().skip(offset).take(limit).cloned().collect();
    let has_more = offset.saturating_add(page_items.len()) < all.len();
    Ok((page_items, total, has_more))
}

pub async fn fetch_user_profile(
    session: &Session,
    username: &str,
) -> Result<UserProfile, ProviderError> {
    let bytes = session
        .spclient()
        .get_user_profile(username, Some(0), Some(0))
        .await
        .map_err(|e| ProviderError::network(format!("SpClient user profile: {e}")))?;
    let json: Value = serde_json::from_slice(&bytes)
        .map_err(|e| ProviderError::invalid(format!("SpClient user profile JSON: {e}")))?;

    let nickname = json
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(username);
    let avatar_url = optional_url(json.get("image_url"));
    let playlist_count = json
        .get("total_public_playlists_count")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v.max(0)).ok())
        .unwrap_or(0);
    let follows = json
        .get("following_count")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v.max(0)).ok())
        .unwrap_or(0);
    let followeds = json
        .get("followers_count")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v.max(0)).ok())
        .unwrap_or(0);

    Ok(UserProfile {
        id: username.to_string(),
        nickname: cap_text(nickname, 2048),
        avatarUrl: avatar_url,
        signature: None,
        playlistCount: playlist_count,
        follows,
        followeds,
    })
}

pub async fn fetch_collection_track_ids(
    session: &Session,
    username: &str,
) -> Result<(Vec<String>, bool), ProviderError> {
    let uri = format!("spotify:user:{username}:collection");
    let ctx = session
        .spclient()
        .get_context(&uri)
        .await
        .map_err(|e| ProviderError::network(format!("SpClient collection context: {e}")))?;

    let mut seen = HashSet::new();
    let mut ids = Vec::new();
    let mut has_next_page = false;

    for page in ctx.pages {
        if page
            .next_page_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        {
            has_next_page = true;
        }
        for track in page.tracks {
            if let Some(raw_uri) = track.uri.as_deref() {
                if let Some(id) = parse_track_id_from_uri(raw_uri) {
                    if seen.insert(id.clone()) {
                        ids.push(id);
                    }
                }
            }
        }
    }

    Ok((ids, has_next_page))
}

pub async fn fetch_radio_track_ids(
    session: &Session,
    seed_track_id: &str,
    limit: usize,
) -> Result<Vec<String>, ProviderError> {
    let sp_id = SpotifyId::from_base62(seed_track_id)
        .map_err(|_| ProviderError::invalid("Invalid Spotify track ID"))?;
    let uri = SpotifyUri::Track { id: sp_id };

    if let Ok(bytes) = session.spclient().get_radio_for_track(&uri).await {
        if let Ok(json) = serde_json::from_slice::<Value>(&bytes) {
            let ids = extract_track_ids_from_json(&json, seed_track_id, limit);
            if !ids.is_empty() {
                return Ok(ids);
            }
        }
    }

    let bytes = session
        .spclient()
        .get_apollo_station("tracks", &uri.to_uri(), Some(limit), Vec::new(), false)
        .await
        .map_err(|e| ProviderError::network(format!("SpClient radio: {e}")))?;
    let json: Value = serde_json::from_slice(&bytes)
        .map_err(|e| ProviderError::invalid(format!("SpClient radio JSON: {e}")))?;
    Ok(extract_track_ids_from_json(&json, seed_track_id, limit))
}

pub fn parse_track_id_from_uri(uri: &str) -> Option<String> {
    let rest = uri.strip_prefix("spotify:track:")?;
    let id = rest.split(['?', '#']).next()?.trim();
    SpotifyId::from_base62(id).ok().map(|sp| sp.to_base62())
}

pub fn extract_track_ids_from_json(value: &Value, exclude_id: &str, limit: usize) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    collect_track_ids_recursive(value, exclude_id, limit, &mut seen, &mut out);
    out
}

fn collect_track_ids_recursive(
    value: &Value,
    exclude_id: &str,
    limit: usize,
    seen: &mut HashSet<String>,
    out: &mut Vec<String>,
) {
    if out.len() >= limit {
        return;
    }
    match value {
        Value::String(s) => {
            if let Some(id) = parse_track_id_from_uri(s) {
                if id != exclude_id && seen.insert(id.clone()) {
                    out.push(id);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_track_ids_recursive(item, exclude_id, limit, seen, out);
                if out.len() >= limit {
                    break;
                }
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                collect_track_ids_recursive(v, exclude_id, limit, seen, out);
                if out.len() >= limit {
                    break;
                }
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_track_ids_from_radio_payloads() {
        let payload = serde_json::json!({
            "mediaItems": [
                { "uri": "spotify:track:4uLU6hMCjMI75M1A2tKUQC" },
                { "uri": "spotify:track:7qiZfU4dY1lWllzX7mPBI3" },
                { "uri": "spotify:track:7qiZfU4dY1lWllzX7mPBI3" },
                { "uri": "spotify:episode:invalidForTracks" }
            ],
            "nested": {
                "tracks": ["spotify:track:0VjIjW4GlUZAMYd2vXMi3b"]
            }
        });
        let ids = extract_track_ids_from_json(&payload, "4uLU6hMCjMI75M1A2tKUQC", 10);
        assert_eq!(
            ids,
            vec![
                "7qiZfU4dY1lWllzX7mPBI3".to_string(),
                "0VjIjW4GlUZAMYd2vXMi3b".to_string()
            ]
        );
    }
}
