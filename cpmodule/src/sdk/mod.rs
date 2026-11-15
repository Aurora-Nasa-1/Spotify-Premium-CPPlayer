//! CPPlayer KMP SDK v1 provider implementation.

pub mod cabi;
#[cfg(feature = "jni")]
pub mod jni;
pub mod models;
pub mod operations;
pub mod provider;
pub mod spotify;
pub mod wire;

pub use provider::NativeSessionHandle;
