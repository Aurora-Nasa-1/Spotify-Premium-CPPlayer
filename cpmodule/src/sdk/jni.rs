//! JNI symbols for `cp.player.sdk.jni.NativeSession`.
#![allow(unsafe_code)]

use jni::JNIEnv;
use jni::objects::{JByteArray, JClass, JString};
use jni::sys::{jbyteArray, jint, jlong};
use std::panic::{AssertUnwindSafe, catch_unwind};

use super::provider::{cancel_session, close_session, create_session_handle, invoke_session};

#[cfg(any(target_os = "android", test))]
#[cfg_attr(test, allow(dead_code))]
fn android_cache_dir(env: &mut JNIEnv) -> Option<std::path::PathBuf> {
    use std::path::PathBuf;

    let result = (|| -> jni::errors::Result<Option<PathBuf>> {
        let activity_thread = env.find_class("android/app/ActivityThread")?;
        let application = env
            .call_static_method(
                &activity_thread,
                "currentApplication",
                "()Landroid/app/Application;",
                &[],
            )?
            .l()?;
        if application.is_null() {
            return Ok(None);
        }
        let cache_dir = env
            .call_method(&application, "getCacheDir", "()Ljava/io/File;", &[])?
            .l()?;
        if cache_dir.is_null() {
            return Ok(None);
        }
        let path = env
            .call_method(&cache_dir, "getAbsolutePath", "()Ljava/lang/String;", &[])?
            .l()?;
        if path.is_null() {
            return Ok(None);
        }
        let path = JString::from(path);
        let path: String = env.get_string(&path)?.into();
        Ok(Some(PathBuf::from(path)))
    })();

    match result {
        Ok(path) => path,
        Err(error) => {
            let _ = env.exception_clear();
            log::warn!("resolve Android cache directory failed: {error}");
            None
        }
    }
}

#[cfg(not(any(target_os = "android", test)))]
fn android_cache_dir(_env: &mut JNIEnv) -> Option<std::path::PathBuf> {
    None
}

fn read_string(env: &mut JNIEnv, value: &JString) -> Option<String> {
    if value.is_null() {
        return None;
    }
    env.get_string(value).ok().map(Into::into)
}

fn create(
    env: &mut JNIEnv,
    provider_id: JString,
    account_id: JString,
    credential: JString,
    settings: JString,
) -> jlong {
    let result = catch_unwind(AssertUnwindSafe(|| {
        create_session_handle(
            read_string(env, &provider_id).unwrap_or_else(|| "cp.provider.spotify".to_string()),
            read_string(env, &account_id).unwrap_or_else(|| "default".to_string()),
            read_string(env, &credential),
            read_string(env, &settings),
            android_cache_dir(env),
        )
    }));
    match result {
        Ok(Ok(handle)) => handle,
        Ok(Err(error)) => {
            log::warn!("create Spotify SDK session failed: {}", error.message);
            0
        }
        Err(_) => {
            log::error!("create Spotify SDK session panicked");
            0
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_cp_player_sdk_jni_NativeSession_createNative(
    env: JNIEnv,
    _class: JClass,
    provider_id: JString,
    account_id: JString,
    credential: JString,
    settings: JString,
) -> jlong {
    let mut env = env;
    create(&mut env, provider_id, account_id, credential, settings)
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_cp_player_sdk_jni_NativeSession_invokeNative(
    env: JNIEnv,
    _class: JClass,
    handle: jlong,
    operation: jint,
    request: JByteArray,
) -> jbyteArray {
    let output = catch_unwind(AssertUnwindSafe(|| {
        let input = if request.is_null() {
            Vec::new()
        } else {
            env.convert_byte_array(&request).unwrap_or_default()
        };
        invoke_session(handle, operation, &input)
    }));
    let Some(output) = output.ok().flatten() else {
        return std::ptr::null_mut();
    };
    match env.byte_array_from_slice(&output) {
        Ok(array) => array.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_cp_player_sdk_jni_NativeSession_cancelNative(
    _env: JNIEnv,
    _class: JClass,
    handle: jlong,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| cancel_session(handle)));
}

#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_cp_player_sdk_jni_NativeSession_closeNative(
    _env: JNIEnv,
    _class: JClass,
    handle: jlong,
) {
    let _ = catch_unwind(AssertUnwindSafe(|| close_session(handle)));
}
