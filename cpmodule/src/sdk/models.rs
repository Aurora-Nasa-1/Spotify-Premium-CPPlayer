//! CPPlayer KMP SDK v1 wire models used by the Spotify provider.
//!
//! Field order is the contract. Keep every record in the same order as
//! `docs/dev/providers/SDK_TYPES.md`; do not reorder or insert fields.
#![allow(non_snake_case)]

use super::wire::{WireError, WireReader, WireWriter};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Artist {
    pub id: Option<String>,
    pub name: String,
}

impl Artist {
    pub fn write(&self, w: &mut WireWriter) {
        w.optional(self.id.as_deref(), |w, s| w.string(s));
        w.string(&self.name);
    }

    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.optional(|r| r.string())?,
            name: r.string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Track {
    pub id: String,
    pub title: String,
    pub artists: Vec<Artist>,
    pub durationMs: i64,
    pub album: Option<String>,
    pub coverUrl: Option<String>,
}

impl Track {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.string(&self.title);
        w.list(&self.artists, |w, item| item.write(w));
        w.long(self.durationMs);
        w.optional(self.album.as_deref(), |w, s| w.string(s));
        w.optional(self.coverUrl.as_deref(), |w, s| w.string(s));
    }

    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.string()?,
            title: r.string()?,
            artists: r.list(Artist::read)?,
            durationMs: r.long()?,
            album: r.optional(|r| r.string())?,
            coverUrl: r.optional(|r| r.string())?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SearchRequest {
    pub keyword: String,
    pub limit: i32,
    pub offset: i32,
}

impl SearchRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            keyword: r.string()?,
            limit: r.int()?,
            offset: r.int()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TrackPage {
    pub items: Vec<Track>,
    pub total: Option<i64>,
    pub hasMore: Option<bool>,
}

impl TrackPage {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| item.write(w));
        w.optional(self.total.as_ref(), |w, &v| w.long(v));
        w.optional(self.hasMore.as_ref(), |w, &v| w.bool(v));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResolveRequest {
    pub id: String,
    pub quality: String,
}

impl ResolveRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.string()?,
            quality: r.string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Header {
    pub name: String,
    pub value: String,
}

impl Header {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.name);
        w.string(&self.value);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MediaResource {
    pub url: String,
    pub actualQuality: String,
    pub headers: Vec<Header>,
    pub expiresAtEpochMs: Option<i64>,
    pub format: Option<String>,
    pub bitrate: Option<i32>,
    pub sizeBytes: Option<i64>,
}

impl MediaResource {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.url);
        w.string(&self.actualQuality);
        w.list(&self.headers, |w, item| item.write(w));
        w.optional(self.expiresAtEpochMs.as_ref(), |w, &v| w.long(v));
        w.optional(self.format.as_deref(), |w, s| w.string(s));
        w.optional(self.bitrate.as_ref(), |w, &v| w.int(v));
        w.optional(self.sizeBytes.as_ref(), |w, &v| w.long(v));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Failure {
    pub category: String,
    pub message: String,
}

impl Failure {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.category);
        w.string(&self.message);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TrackOutcome {
    pub id: String,
    pub track: Option<Track>,
    pub failure: Option<Failure>,
}

impl TrackOutcome {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.optional(self.track.as_ref(), |w, item| item.write(w));
        w.optional(self.failure.as_ref(), |w, item| item.write(w));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TrackBatch {
    pub items: Vec<TrackOutcome>,
}

impl TrackBatch {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| item.write(w));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdRequest {
    pub id: String,
}

impl IdRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self { id: r.string()? })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BatchRequest {
    pub ids: Vec<String>,
}

impl BatchRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            ids: r.list(|r| r.string())?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Capabilities {
    pub supported: Vec<String>,
}

impl Capabilities {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.supported, |w, s| w.string(s));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Bytes {
    pub value: Vec<u8>,
}

impl Bytes {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self { value: r.bytes()? })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PagedIdRequest {
    pub id: String,
    pub limit: i32,
    pub offset: i32,
}

impl PagedIdRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.string()?,
            limit: r.int()?,
            offset: r.int()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AccountSession {
    pub loggedIn: bool,
    pub userId: Option<String>,
    pub nickname: Option<String>,
    pub avatarUrl: Option<String>,
}

impl AccountSession {
    pub fn write(&self, w: &mut WireWriter) {
        w.bool(self.loggedIn);
        w.optional(self.userId.as_deref(), |w, s| w.string(s));
        w.optional(self.nickname.as_deref(), |w, s| w.string(s));
        w.optional(self.avatarUrl.as_deref(), |w, s| w.string(s));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthActionRequest {
    pub action: String,
    pub email: Option<String>,
    pub phone: Option<String>,
    pub password: Option<String>,
    pub captcha: Option<String>,
    pub md5: bool,
    pub imageCaptcha: Option<String>,
    pub challengeCookie: Option<String>,
    pub key: Option<String>,
    pub sessionId: Option<String>,
    pub verifyId: Option<String>,
    pub extraJson: Option<String>,
    pub countryCode: Option<String>,
}

impl AuthActionRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        let action = r.string()?;
        let email = r.optional(|r| r.string())?;
        let phone = r.optional(|r| r.string())?;
        let password = r.optional(|r| r.string())?;
        let captcha = r.optional(|r| r.string())?;
        let md5 = r.bool()?;
        let imageCaptcha = r.optional(|r| r.string())?;
        let challengeCookie = r.optional(|r| r.string())?;
        let key = r.optional(|r| r.string())?;
        let sessionId = r.optional(|r| r.string())?;
        let verifyId = r.optional(|r| r.string())?;
        let extraJson = r.optional(|r| r.string())?;
        // NativeWireCodec keeps the v1 positional layout and merges
        // `countryCode` into `extraJson` instead of writing a 13th field.
        let countryCode = extraJson
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
            .and_then(|value| {
                value
                    .get("countryCode")
                    .or_else(|| value.get("countrycode"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned)
            });
        Ok(Self {
            action,
            email,
            phone,
            password,
            captcha,
            md5,
            imageCaptcha,
            challengeCookie,
            key,
            sessionId,
            verifyId,
            extraJson,
            countryCode,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthActionResult {
    pub success: bool,
    pub code: Option<i32>,
    pub status: Option<i32>,
    pub key: Option<String>,
    pub url: Option<String>,
    pub imageBase64: Option<String>,
    pub cookie: Option<String>,
    pub verifyUrl: Option<String>,
    pub challenge: bool,
    pub message: Option<String>,
}

impl AuthActionResult {
    pub fn write(&self, w: &mut WireWriter) {
        w.bool(self.success);
        w.optional(self.code.as_ref(), |w, &v| w.int(v));
        w.optional(self.status.as_ref(), |w, &v| w.int(v));
        w.optional(self.key.as_deref(), |w, s| w.string(s));
        w.optional(self.url.as_deref(), |w, s| w.string(s));
        w.optional(self.imageBase64.as_deref(), |w, s| w.string(s));
        w.optional(self.cookie.as_deref(), |w, s| w.string(s));
        w.optional(self.verifyUrl.as_deref(), |w, s| w.string(s));
        w.bool(self.challenge);
        w.optional(self.message.as_deref(), |w, s| w.string(s));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Lyrics {
    pub id: String,
    pub lrc: Option<String>,
    pub ttml: Option<String>,
    pub yrc: Option<String>,
    pub translation: Option<String>,
    pub romanization: Option<String>,
}

impl Lyrics {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.optional(self.lrc.as_deref(), |w, s| w.string(s));
        w.optional(self.ttml.as_deref(), |w, s| w.string(s));
        w.optional(self.yrc.as_deref(), |w, s| w.string(s));
        w.optional(self.translation.as_deref(), |w, s| w.string(s));
        w.optional(self.romanization.as_deref(), |w, s| w.string(s));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Playlist {
    pub id: String,
    pub title: String,
    pub coverUrl: Option<String>,
    pub trackCount: Option<i32>,
    pub creatorId: Option<String>,
    pub creatorName: Option<String>,
    pub description: Option<String>,
}

impl Playlist {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.string(&self.title);
        w.optional(self.coverUrl.as_deref(), |w, s| w.string(s));
        w.optional(self.trackCount.as_ref(), |w, &v| w.int(v));
        w.optional(self.creatorId.as_deref(), |w, s| w.string(s));
        w.optional(self.creatorName.as_deref(), |w, s| w.string(s));
        w.optional(self.description.as_deref(), |w, s| w.string(s));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PlaylistPage {
    pub items: Vec<Playlist>,
    pub total: Option<i64>,
    pub hasMore: Option<bool>,
}

impl PlaylistPage {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| item.write(w));
        w.optional(self.total.as_ref(), |w, &v| w.long(v));
        w.optional(self.hasMore.as_ref(), |w, &v| w.bool(v));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Album {
    pub id: String,
    pub title: String,
    pub artists: Vec<Artist>,
    pub coverUrl: Option<String>,
    pub trackCount: Option<i32>,
    pub releasedAtEpochMs: Option<i64>,
    pub company: Option<String>,
    pub description: Option<String>,
}

impl Album {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.string(&self.title);
        w.list(&self.artists, |w, item| item.write(w));
        w.optional(self.coverUrl.as_deref(), |w, s| w.string(s));
        w.optional(self.trackCount.as_ref(), |w, &v| w.int(v));
        w.optional(self.releasedAtEpochMs.as_ref(), |w, &v| w.long(v));
        w.optional(self.company.as_deref(), |w, s| w.string(s));
        w.optional(self.description.as_deref(), |w, s| w.string(s));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AlbumPage {
    pub items: Vec<Album>,
    pub total: Option<i64>,
    pub hasMore: Option<bool>,
}

impl AlbumPage {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| item.write(w));
        w.optional(self.total.as_ref(), |w, &v| w.long(v));
        w.optional(self.hasMore.as_ref(), |w, &v| w.bool(v));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AlbumDetails {
    pub album: Album,
    pub tracks: Vec<Track>,
}

impl AlbumDetails {
    pub fn write(&self, w: &mut WireWriter) {
        self.album.write(w);
        w.list(&self.tracks, |w, item| item.write(w));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CatalogArtist {
    pub id: String,
    pub name: String,
    pub avatarUrl: Option<String>,
    pub description: Option<String>,
    pub aliases: Vec<String>,
    pub albumCount: Option<i32>,
    pub trackCount: Option<i32>,
}

impl CatalogArtist {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.string(&self.name);
        w.optional(self.avatarUrl.as_deref(), |w, s| w.string(s));
        w.optional(self.description.as_deref(), |w, s| w.string(s));
        w.list(&self.aliases, |w, s| w.string(s));
        w.optional(self.albumCount.as_ref(), |w, &v| w.int(v));
        w.optional(self.trackCount.as_ref(), |w, &v| w.int(v));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ArtistPage {
    pub items: Vec<CatalogArtist>,
    pub total: Option<i64>,
    pub hasMore: Option<bool>,
}

impl ArtistPage {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| item.write(w));
        w.optional(self.total.as_ref(), |w, &v| w.long(v));
        w.optional(self.hasMore.as_ref(), |w, &v| w.bool(v));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecommendationsRequest {
    pub limit: i32,
    pub mode: String,
}

impl RecommendationsRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            limit: r.int()?,
            mode: r.string()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SimilarSongsRequest {
    pub id: String,
    pub limit: i32,
}

impl SimilarSongsRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.string()?,
            limit: r.int()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UserRequest {
    pub id: String,
}

impl UserRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self { id: r.string()? })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UserListRequest {
    pub id: String,
    pub limit: i32,
    pub offset: i32,
}

impl UserListRequest {
    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.string()?,
            limit: r.int()?,
            offset: r.int()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UserProfile {
    pub id: String,
    pub nickname: String,
    pub avatarUrl: Option<String>,
    pub signature: Option<String>,
    pub playlistCount: i32,
    pub follows: i32,
    pub followeds: i32,
}

impl UserProfile {
    pub fn write(&self, w: &mut WireWriter) {
        w.string(&self.id);
        w.string(&self.nickname);
        w.optional(self.avatarUrl.as_deref(), |w, s| w.string(s));
        w.optional(self.signature.as_deref(), |w, s| w.string(s));
        w.int(self.playlistCount);
        w.int(self.follows);
        w.int(self.followeds);
    }

    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            id: r.string()?,
            nickname: r.string()?,
            avatarUrl: r.optional(|r| r.string())?,
            signature: r.optional(|r| r.string())?,
            playlistCount: r.int()?,
            follows: r.int()?,
            followeds: r.int()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdList {
    pub items: Vec<String>,
}

impl IdList {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| w.string(item));
    }

    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            items: r.list(|r| r.string())?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdPage {
    pub items: Vec<String>,
    pub total: Option<i64>,
    pub hasMore: bool,
}

impl IdPage {
    pub fn write(&self, w: &mut WireWriter) {
        w.list(&self.items, |w, item| w.string(item));
        w.optional(self.total.as_ref(), |w, &v| w.long(v));
        w.bool(self.hasMore);
    }

    pub fn read(r: &mut WireReader) -> Result<Self, WireError> {
        Ok(Self {
            items: r.list(|r| r.string())?,
            total: r.optional(|r| r.long())?,
            hasMore: r.bool()?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sdk::wire::{MAX_BYTES, WireReader, WireWriter};

    #[test]
    fn track_round_trips_in_contract_order() {
        let track = Track {
            id: "4uLU6hMCjMI75M1A2tKUQC".to_string(),
            title: "Never Gonna Give You Up".to_string(),
            artists: vec![Artist {
                id: Some("0gxyHStUsqpMadRV0Di1Qt".to_string()),
                name: "Rick Astley".to_string(),
            }],
            durationMs: 213_573,
            album: Some("Whenever You Need Somebody".to_string()),
            coverUrl: Some("https://i.scdn.co/image/example".to_string()),
        };
        let mut writer = WireWriter::new();
        track.write(&mut writer);
        let bytes = writer.finish().unwrap();
        let mut reader = WireReader::new(&bytes).unwrap();
        assert_eq!(Track::read(&mut reader).unwrap(), track);
        reader.finish().unwrap();
    }

    #[test]
    fn auth_request_uses_v1_layout_with_country_code_in_extra_json() {
        let mut writer = WireWriter::new();
        writer.string("login.phone");
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(Some(&"13800000000"), |w, s| w.string(s));
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.bool(false);
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(None::<&str>, |w, s| w.string(s));
        writer.optional(Some(&"{\"countryCode\":\"86\"}"), |w, s| w.string(s));

        let bytes = writer.finish().unwrap();
        let mut reader = WireReader::new(&bytes).unwrap();
        let request = AuthActionRequest::read(&mut reader).unwrap();
        assert_eq!(request.action, "login.phone");
        assert_eq!(request.phone.as_deref(), Some("13800000000"));
        assert_eq!(request.countryCode.as_deref(), Some("86"));
        reader.finish().unwrap();
    }

    #[test]
    fn writer_rejects_oversized_messages_instead_of_truncating() {
        let mut writer = WireWriter::new();
        writer.bytes(&vec![0u8; MAX_BYTES + 1]);
        assert!(writer.finish().is_err());
    }

    #[test]
    fn extended_models_round_trip_in_contract_order() {
        let profile = UserProfile {
            id: "spotify-u1".to_string(),
            nickname: "Tester".to_string(),
            avatarUrl: Some("https://i.scdn.co/image/abc".to_string()),
            signature: None,
            playlistCount: 12,
            follows: 34,
            followeds: 56,
        };
        let mut w = WireWriter::new();
        profile.write(&mut w);
        let bytes = w.finish().unwrap();
        let mut r = WireReader::new(&bytes).unwrap();
        assert_eq!(UserProfile::read(&mut r).unwrap(), profile);
        r.finish().unwrap();

        let id_page = IdPage {
            items: vec!["t1".to_string(), "t2".to_string()],
            total: Some(100),
            hasMore: true,
        };
        let mut w = WireWriter::new();
        id_page.write(&mut w);
        let bytes = w.finish().unwrap();
        let mut r = WireReader::new(&bytes).unwrap();
        assert_eq!(IdPage::read(&mut r).unwrap(), id_page);
        r.finish().unwrap();
    }
}
