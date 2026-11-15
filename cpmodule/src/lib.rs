//! cp-spotify-module — Spotify native provider for CPPlayer KMP SDK v1.
//!
//! Exposes the host-standard JNI session symbols and the C ABI v1 symbols.
//! Audio is decrypted by librespot and served as a loopback WAV stream
//! (`127.0.0.1`) because Spotify CDN URLs require librespot session decryption
//! and the SDK media URL contract only accepts HTTP(S).
//!
//! Spotify Premium is required by librespot.

pub mod sdk;
pub mod stream;

#[cfg(feature = "jni")]
pub use sdk::jni;

pub use sdk::cabi;
