use std::ffi::{CStr, CString};

use cp_spotify::cabi::{
    INVOKE_FAILED, INVOKE_OK, INVOKE_TOO_SMALL, cpp_abi_version, cpp_close, cpp_create, cpp_invoke,
};
use cp_spotify::sdk::wire::WireReader;

fn invoke(handle: i64, operation: i32, request: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; 16 * 1024];
    let mut out_len = 0i32;
    let code = unsafe {
        cpp_invoke(
            handle,
            operation,
            request.as_ptr(),
            request.len() as i32,
            out.as_mut_ptr(),
            out.len() as i32,
            &mut out_len,
        )
    };
    assert_eq!(code, INVOKE_OK, "cpp_invoke returned {code}");
    out.truncate(out_len as usize);
    out
}

fn create_session() -> i64 {
    create_session_with_credential(None)
}

fn create_session_with_credential(credential: Option<&CStr>) -> i64 {
    let provider = CString::new("cp.provider.spotify").unwrap();
    let account = CString::new("contract-test").unwrap();
    let mut error = [0i8; 512];
    let handle = unsafe {
        cpp_create(
            provider.as_ptr(),
            account.as_ptr(),
            credential.map_or(std::ptr::null(), CStr::as_ptr),
            std::ptr::null(),
            error.as_mut_ptr(),
            error.len() as i32,
        )
    };
    assert_ne!(
        handle,
        0,
        "{}",
        unsafe { CStr::from_ptr(error.as_ptr()) }.to_string_lossy()
    );
    handle
}

#[test]
fn restored_qr_credential_exposes_account_without_profile_request() {
    // A QR login can confirm the canonical ID even when /me is unavailable.
    // Deliberately use an expired test token and omit the optional display name.
    let credential =
        CString::new(r#"{"v":1,"accessToken":"test","expiresAt":1,"userId":"spotify-user"}"#)
            .unwrap();
    let handle = create_session_with_credential(Some(credential.as_c_str()));
    let response = invoke(
        handle,
        cp_spotify::sdk::operations::tags::GETCURRENTACCOUNT,
        &[0; 4],
    );
    unsafe { cpp_close(handle) };
    assert_eq!(response.first(), Some(&0));
    let mut reader = WireReader::new(&response[1..]).unwrap();
    assert!(reader.bool().unwrap());
    assert_eq!(
        reader.optional(|r| r.string()).unwrap().as_deref(),
        Some("spotify-user")
    );
    assert_eq!(
        reader.optional(|r| r.string()).unwrap().as_deref(),
        Some("spotify-user")
    );
    assert_eq!(reader.optional(|r| r.string()).unwrap(), None);
    reader.finish().unwrap();
}

#[test]
fn exports_c_abi_version() {
    assert_eq!(cpp_abi_version(), 1);
}

#[test]
fn capabilities_round_trip_through_c_abi() {
    let handle = create_session();
    let response = invoke(handle, 1, &[0, 0, 0, 0]);
    assert_eq!(response.first(), Some(&0));

    let mut reader = WireReader::new(&response[1..]).unwrap();
    let count = reader.int().unwrap();
    assert!(count > 0);
    let mut capabilities = Vec::new();
    for _ in 0..count {
        capabilities.push(reader.string().unwrap());
    }
    reader.finish().unwrap();
    for expected in [
        "tracks.search",
        "tracks.get",
        "tracks.getMany",
        "tracks.resolve",
        "lyrics.get",
        "artists.similar",
        "recommendations.songs",
        "recommendations.personalFm",
        "recommendations.similarSongs",
        "accounts.profile",
        "accounts.follows",
        "accounts.likes",
        "accounts.likes.page",
        "accounts.albums",
        "accounts.session",
        "auth.actions",
    ] {
        assert!(capabilities.iter().any(|value| value == expected));
    }
    unsafe { cpp_close(handle) };
}

#[test]
fn business_failures_use_the_wire_envelope() {
    let handle = create_session();
    let response = invoke(handle, 999, &[0, 0, 0, 0]);
    assert_eq!(response.first(), Some(&1));

    let mut reader = WireReader::new(&response[1..]).unwrap();
    assert_eq!(reader.string().unwrap(), "Unsupported");
    assert!(!reader.string().unwrap().is_empty());
    reader.finish().unwrap();
    unsafe { cpp_close(handle) };
}

#[test]
fn invalid_handle_is_an_abi_failure() {
    let mut out = [0u8; 16];
    let mut out_len = 0i32;
    let code = unsafe {
        cpp_invoke(
            0,
            1,
            [0u8; 4].as_ptr(),
            4,
            out.as_mut_ptr(),
            out.len() as i32,
            &mut out_len,
        )
    };
    assert_eq!(code, INVOKE_FAILED);
}

#[test]
fn malformed_request_buffers_are_abi_failures() {
    let handle = create_session();
    let mut out = [0u8; 16];

    let mut out_len = -1i32;
    let code = unsafe {
        cpp_invoke(
            handle,
            1,
            std::ptr::null(),
            -1,
            out.as_mut_ptr(),
            out.len() as i32,
            &mut out_len,
        )
    };
    assert_eq!(code, INVOKE_FAILED);
    assert_eq!(out_len, 0);

    let mut out_len = -1i32;
    let code = unsafe {
        cpp_invoke(
            handle,
            1,
            std::ptr::null(),
            4,
            out.as_mut_ptr(),
            out.len() as i32,
            &mut out_len,
        )
    };
    assert_eq!(code, INVOKE_FAILED);
    assert_eq!(out_len, 0);

    unsafe { cpp_close(handle) };
}

#[test]
fn small_output_buffer_reports_required_capacity() {
    let handle = create_session();
    let request = [0u8; 4];
    let mut out = [0u8; 4];
    let mut out_len = 0i32;
    let code = unsafe {
        cpp_invoke(
            handle,
            1,
            request.as_ptr(),
            request.len() as i32,
            out.as_mut_ptr(),
            out.len() as i32,
            &mut out_len,
        )
    };
    assert_eq!(code, INVOKE_TOO_SMALL);
    assert!(out_len > out.len() as i32);

    let mut retry = vec![0u8; out_len as usize];
    let mut retry_len = 0i32;
    let code = unsafe {
        cpp_invoke(
            handle,
            1,
            request.as_ptr(),
            request.len() as i32,
            retry.as_mut_ptr(),
            retry.len() as i32,
            &mut retry_len,
        )
    };
    assert_eq!(code, INVOKE_OK);
    assert_eq!(retry_len, out_len);
    assert_eq!(retry.first(), Some(&0));
    unsafe { cpp_close(handle) };
}
