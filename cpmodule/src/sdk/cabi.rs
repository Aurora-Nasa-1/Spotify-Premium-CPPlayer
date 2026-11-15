//! C ABI v1 symbols for GraalVM Native Image hosts.
#![allow(unsafe_code)]

use std::ffi::{CStr, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;

use super::provider::{cancel_session, close_session, create_session_handle, invoke_session};

pub const INVOKE_OK: i32 = 0;
pub const INVOKE_TOO_SMALL: i32 = 1;
pub const INVOKE_FAILED: i32 = 2;

unsafe fn cstr(value: *const c_char) -> Option<String> {
    if value.is_null() {
        return None;
    }
    unsafe { CStr::from_ptr(value) }
        .to_str()
        .ok()
        .map(str::to_owned)
}

unsafe fn write_error(err: *mut c_char, cap: i32, message: &str) {
    if err.is_null() || cap <= 0 {
        return;
    }
    let max = (cap as usize).saturating_sub(1);
    let bytes = message.as_bytes();
    let len = bytes.len().min(max);
    unsafe {
        ptr::copy_nonoverlapping(bytes.as_ptr(), err as *mut u8, len);
        *(err as *mut u8).add(len) = 0;
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn cpp_abi_version() -> i32 {
    1
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn cpp_create(
    provider_id: *const c_char,
    account_id: *const c_char,
    credential: *const c_char,
    settings: *const c_char,
    err: *mut c_char,
    err_cap: i32,
) -> i64 {
    unsafe {
        match catch_unwind(AssertUnwindSafe(|| {
            create_session_handle(
                cstr(provider_id).unwrap_or_else(|| "cp.provider.spotify".to_string()),
                cstr(account_id).unwrap_or_else(|| "default".to_string()),
                cstr(credential),
                cstr(settings),
                None,
            )
        })) {
            Ok(Ok(handle)) => handle,
            Ok(Err(error)) => {
                write_error(err, err_cap, &error.message);
                0
            }
            Err(_) => {
                write_error(err, err_cap, "native session creation panicked");
                0
            }
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn cpp_invoke(
    handle: i64,
    operation: i32,
    request: *const u8,
    request_len: i32,
    out: *mut u8,
    out_cap: i32,
    out_len: *mut i32,
) -> i32 {
    unsafe {
        if !out_len.is_null() {
            *out_len = 0;
        }
        if handle == 0 {
            return INVOKE_FAILED;
        }
        if request_len < 0 || (request.is_null() && request_len != 0) {
            return INVOKE_FAILED;
        }
        let input = if request_len == 0 {
            &[][..]
        } else {
            std::slice::from_raw_parts(request, request_len as usize)
        };
        let response = match catch_unwind(AssertUnwindSafe(|| {
            invoke_session(handle, operation, input)
        })) {
            Ok(Some(value)) => value,
            Ok(None) => return INVOKE_FAILED,
            Err(_) => return INVOKE_FAILED,
        };
        let length = response.len() as i32;
        if !out_len.is_null() {
            *out_len = length;
        }
        if length > 0 && (out.is_null() || out_cap < length) {
            return INVOKE_TOO_SMALL;
        }
        if length > 0 {
            ptr::copy_nonoverlapping(response.as_ptr(), out, response.len());
        }
        INVOKE_OK
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn cpp_cancel(handle: i64) {
    let _ = catch_unwind(AssertUnwindSafe(|| cancel_session(handle)));
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn cpp_close(handle: i64) {
    let _ = catch_unwind(AssertUnwindSafe(|| close_session(handle)));
}
