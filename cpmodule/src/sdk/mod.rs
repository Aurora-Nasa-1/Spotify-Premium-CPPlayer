//! CPPlayer KMP SDK v1 provider implementation.

pub mod cabi;
pub mod cache;
#[cfg(feature = "jni")]
pub mod jni;
pub mod models;
pub mod operations;
pub mod provider;
pub mod spclient_catalog;
pub mod spotify;
pub mod wire;

pub use provider::NativeSessionHandle;
