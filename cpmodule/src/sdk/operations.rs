//! Operation tags and capability names from CPPlayer KMP SDK v1.

pub const PROTOCOL_VERSION: i32 = 1;

pub mod tags {
    pub const CAPABILITIES: i32 = 1;
    pub const SEARCH: i32 = 2;
    pub const GET: i32 = 3;
    pub const GETMANY: i32 = 4;
    pub const RESOLVE: i32 = 5;
    pub const GETLYRICS: i32 = 10;
    pub const SEARCHPLAYLISTS: i32 = 11;
    pub const GETPLAYLIST: i32 = 12;
    pub const GETPLAYLISTTRACKS: i32 = 13;
    pub const GETUSERPLAYLISTS: i32 = 14;
    pub const SEARCHALBUMS: i32 = 15;
    pub const GETALBUM: i32 = 16;
    pub const SEARCHARTISTS: i32 = 17;
    pub const GETARTIST: i32 = 18;
    pub const GETARTISTTRACKS: i32 = 19;
    pub const GETARTISTALBUMS: i32 = 20;
    pub const GETCURRENTACCOUNT: i32 = 59;
    pub const AUTHENTICATE: i32 = 60;
}

pub mod capabilities {
    pub const SEARCH: &str = "tracks.search";
    pub const GET: &str = "tracks.get";
    pub const GETMANY: &str = "tracks.getMany";
    pub const RESOLVE: &str = "tracks.resolve";
    pub const GETLYRICS: &str = "lyrics.get";
    pub const SEARCHPLAYLISTS: &str = "playlists.search";
    pub const GETPLAYLIST: &str = "playlists.get";
    pub const GETPLAYLISTTRACKS: &str = "playlists.tracks";
    pub const GETUSERPLAYLISTS: &str = "playlists.user";
    pub const SEARCHALBUMS: &str = "albums.search";
    pub const GETALBUM: &str = "albums.get";
    pub const SEARCHARTISTS: &str = "artists.search";
    pub const GETARTIST: &str = "artists.get";
    pub const GETARTISTTRACKS: &str = "artists.tracks";
    pub const GETARTISTALBUMS: &str = "artists.albums";
    pub const GETCURRENTACCOUNT: &str = "accounts.session";
    pub const AUTHENTICATE: &str = "auth.actions";
}

pub fn supported_capabilities() -> Vec<&'static str> {
    vec![
        capabilities::SEARCH,
        capabilities::GET,
        capabilities::GETMANY,
        capabilities::RESOLVE,
        capabilities::GETLYRICS,
        capabilities::SEARCHPLAYLISTS,
        capabilities::GETPLAYLIST,
        capabilities::GETPLAYLISTTRACKS,
        capabilities::GETUSERPLAYLISTS,
        capabilities::SEARCHALBUMS,
        capabilities::GETALBUM,
        capabilities::SEARCHARTISTS,
        capabilities::GETARTIST,
        capabilities::GETARTISTTRACKS,
        capabilities::GETARTISTALBUMS,
        capabilities::GETCURRENTACCOUNT,
        capabilities::AUTHENTICATE,
    ]
}
