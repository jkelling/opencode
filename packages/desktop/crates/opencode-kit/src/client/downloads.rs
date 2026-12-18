//! Session exports saved to the Downloads folder, authenticated file downloads, and the shared
//! filename/path-component rules used by downloads and workspace uploads.

use std::borrow::Cow;

use serde_json::Value;

use super::Server;
use crate::wire_error::WireError;
#[cfg(target_arch = "wasm32")]
use std::time::Duration;

/// Maximum file payload downloaded to the Downloads folder (`512 MiB` native; `64 MiB` wasm32).
#[cfg(not(target_arch = "wasm32"))]
pub const MAX_DOWNLOAD_BYTES: u64 = 512 << 20;
#[cfg(target_arch = "wasm32")]
pub const MAX_DOWNLOAD_BYTES: u64 = 64 << 20;

/// One fetched file's bytes and its validated MIME type. Browser downloads keep the bounded
/// in-memory payload; native downloads stream straight to a temporary file in Downloads.
#[cfg(target_arch = "wasm32")]
#[derive(Clone, Debug)]
pub struct DownloadFile {
    pub bytes: Vec<u8>,
    pub content_type: String,
}

/// A completed native download saved atomically in the Downloads folder.
#[derive(Clone, Debug)]
pub struct DownloadOutcome {
    /// Full saved path (native) or browser download name (wasm).
    pub saved: String,
    /// Final validated filename used for the download.
    pub filename: String,
    /// Sanitized server MIME type captured with the response.
    pub content_type: String,
}

/// Why a download failed: a classified server/transport failure, local save failure, or a user
/// cancellation (native stop flag or browser abort tag).
#[derive(Clone, Debug)]
pub enum DownloadError {
    Wire(WireError),
    Io(String),
    Cancelled,
}

/// `sessionExportFilename`: the title (or slug, or id) lowercased, runs of anything but
/// letters, digits, `_` and `-` as one `-`, trimmed of `-`, plus `.json`.
pub fn export_filename(info: &Value, id: &str) -> String {
    let name = ["title", "slug"].iter().filter_map(|k| info[*k].as_str()).find(|s| !s.is_empty()).unwrap_or(id);
    // ASCII titles skip the Unicode lowercase copy: `to_ascii_lowercase` per char is identical for
    // them, and a no-op on `to_lowercase`'s output otherwise.
    let lower = if name.is_ascii() { Cow::Borrowed(name) } else { Cow::Owned(name.to_lowercase()) };
    let mut clean = String::with_capacity(lower.len().min(250));
    let mut replacing = false;
    for c in lower.chars().map(|c| c.to_ascii_lowercase()) {
        if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
            clean.push(c);
            replacing = false;
        } else if !replacing {
            clean.push('-');
            replacing = true;
        }
        if clean.len() == 250 { break; }
    }
    let clean = clean.trim_matches('-');
    [if clean.is_empty() { id } else { clean }, ".json"].concat()
}

static DOWNLOADS: std::sync::OnceLock<Option<std::path::PathBuf>> = std::sync::OnceLock::new();

/// Where ordinary file downloads go, set once at startup. Session export uses a save dialog.
pub fn set_download_dir(dir: Option<std::path::PathBuf>) {
    DOWNLOADS.set(dir).ok();
}

/// Windows reserved device stems, including the numeric device aliases (`COM0`, `LPT0`), the
/// console aliases (`CONIN$`, `CONOUT$`), and their superscript forms (`COM¹`, `LPT²`, ...).
pub fn is_reserved_windows_device_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).trim_end();
    let upper = stem.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
            | "COM0" | "COM1" | "COM2" | "COM3" | "COM4" | "COM5" | "COM6" | "COM7" | "COM8" | "COM9"
            | "COM\u{00b9}" | "COM\u{00b2}" | "COM\u{00b3}"
            | "LPT0" | "LPT1" | "LPT2" | "LPT3" | "LPT4" | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9"
            | "LPT\u{00b9}" | "LPT\u{00b2}" | "LPT\u{00b3}"
    )
}

/// Shared single path-component validation for downloads and uploads: non-empty, not `.`/`..`,
/// at most 255 UTF-8 bytes, no separators/drive colons, no controls or bidi overrides, no trailing
/// dots/spaces, and no Windows reserved device names (including `COM0`/`LPT0`, `CONIN$`/
/// `CONOUT$` and superscript aliases).
pub fn validate_path_component(part: &str) -> Result<(), &'static str> {
    if part.is_empty() || part == "." || part == ".." {
        return Err("empty or relative path component");
    }
    if part.len() > 255 {
        return Err("name longer than 255 bytes");
    }
    if part.ends_with(['.', ' '])
        || part.contains(['/', '\\', ':', '\0', '<', '>', '"', '|', '?', '*'])
        || part.chars().any(|c| {
            let n = c as u32;
            c.is_control()
                || matches!(
                    n,
                    0x7f..=0x9f
                        | 0x061c
                        | 0x200b..=0x200f
                        | 0x202a..=0x202e
                        | 0x2060
                        | 0x2066..=0x2069
                        | 0xfeff
                )
        })
    {
        return Err("unsafe filename");
    }
    if is_reserved_windows_device_name(part) {
        return Err("reserved device filename");
    }
    Ok(())
}

/// Validates that `name` is a single safe filename with no directory separators, traversal,
/// drive letters, controls/bidi, or Windows reserved device stems.
fn safe_download_filename(name: &str) -> Result<&str, String> {
    match validate_path_component(name) {
        Ok(()) => Ok(name),
        Err("reserved device filename") => Err("Refusing reserved device filename".to_owned()),
        Err(_) => Err("Refusing unsafe download filename".to_owned()),
    }
}

/// Sanitizes a MIME type for a downloaded Blob, falling back to `application/octet-stream`.
/// Active web types (HTML/XHTML, JavaScript/ECMAScript, XML including `+xml` such as SVG) are
/// neutralized so a downloaded file can never render as an active document via its Blob URL.
pub fn safe_download_mime(raw: &str) -> String {
    let essence = raw.split(';').next().unwrap_or_default().trim();
    let Some((ty, sub)) = essence.split_once('/') else {
        return "application/octet-stream".to_owned();
    };
    let valid_part = |p: &str| {
        !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'+' | b'-'))
    };
    if !valid_part(ty) || !valid_part(sub) {
        return "application/octet-stream".to_owned();
    }
    let ty_lower = ty.to_ascii_lowercase();
    let sub_lower = sub.to_ascii_lowercase();
    let active = match ty_lower.as_str() {
        "text" => matches!(
            sub_lower.as_str(),
            "html" | "htm" | "xhtml" | "xml" | "javascript" | "ecmascript" | "x-javascript" | "x-ecmascript" | "vbscript"
        ),
        "application" => {
            matches!(
                sub_lower.as_str(),
                "xhtml+xml"
                    | "xhtml"
                    | "xml"
                    | "javascript"
                    | "ecmascript"
                    | "x-javascript"
                    | "x-ecmascript"
                    | "vbscript"
                    | "x-httpd-php"
            ) || sub_lower.ends_with("+xml")
                || sub_lower.ends_with("+html")
                || sub_lower.contains("javascript")
        }
        "image" => sub_lower == "svg+xml",
        _ => false,
    };
    if active {
        "application/octet-stream".to_owned()
    } else {
        format!("{ty_lower}/{sub_lower}")
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct TempFileGuard(Option<std::path::PathBuf>);

#[cfg(not(target_arch = "wasm32"))]
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            std::fs::remove_file(path).ok();
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn replace_file(tmp: &std::path::Path, path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(not(windows))]
    {
        std::fs::rename(tmp, path)
    }
    #[cfg(windows)]
    {
        match std::fs::rename(tmp, path) {
            Ok(()) => Ok(()),
            Err(first) => {
                // Only replace an existing regular file: never move directories, symlinks, or
                // other non-regular entries aside.
                let meta = match std::fs::symlink_metadata(path) {
                    Ok(meta) => meta,
                    Err(_) => return Err(first),
                };
                if !meta.file_type().is_file() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("refusing to replace non-regular destination {}", path.display()),
                    ));
                }
                // Never remove the existing destination before its replacement is safe: move it
                // aside, move the completed temp file into place, and restore it on failure.
                static BACKUP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
                let seq = BACKUP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let backup = path.with_extension(format!("opencode-bak-{}-{seq}", std::process::id()));
                std::fs::rename(path, &backup)?;
                match std::fs::rename(tmp, path) {
                    Ok(()) => {
                        if let Err(cleanup) = std::fs::remove_file(&backup) {
                            return Err(std::io::Error::new(
                                cleanup.kind(),
                                format!(
                                    "{} was replaced, but its previous version could not be removed from {}: {cleanup}",
                                    path.display(),
                                    backup.display()
                                ),
                            ));
                        }
                        Ok(())
                    }
                    Err(err) => match std::fs::rename(&backup, path) {
                        Ok(()) => Err(err),
                        Err(restore) => Err(std::io::Error::new(
                            err.kind(),
                            format!(
                                "{err}; restoring {} from backup {} also failed: {restore}",
                                path.display(),
                                backup.display()
                            ),
                        )),
                    },
                }
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn create_download_temp(
    dir: &std::path::Path,
    path: &std::path::Path,
) -> Result<(TempFileGuard, std::fs::File), String> {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    for _ in 0..64 {
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = dir.join(format!(".opencode-download-{}-{seq}.tmp", std::process::id()));
        match opts.open(&tmp) {
            Ok(file) => return Ok((TempFileGuard(Some(tmp)), file)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(format!("{}: {e}", path.display())),
        }
    }
    Err(format!("{}: could not create a temporary download file", path.display()))
}

#[cfg(not(target_arch = "wasm32"))]
fn download_dir_path(safe_name: &str) -> Result<(std::path::PathBuf, std::path::PathBuf), String> {
    let dir = DOWNLOADS.get().and_then(Option::as_deref).ok_or("No Downloads folder")?;
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let mut comps = std::path::Path::new(safe_name).components();
    if !matches!((comps.next(), comps.next()), (Some(std::path::Component::Normal(_)), None)) {
        return Err("Refusing unsafe download filename".to_owned());
    }
    Ok((dir.to_path_buf(), dir.join(safe_name)))
}

#[cfg(not(target_arch = "wasm32"))]
fn finish_temp_replace(guard: &mut TempFileGuard, tmp: &std::path::Path, path: &std::path::Path) -> Result<String, String> {
    replace_file(tmp, path).map_err(|e| format!("{}: {e}", path.display()))?;
    guard.0 = None;
    Ok(path.display().to_string())
}

/// Writes `bytes` as `name` in the configured Downloads folder atomically, returning its path.
#[cfg(not(target_arch = "wasm32"))]
pub fn save_download_bytes(name: &str, bytes: &[u8], mime: &str) -> Result<String, String> {
    let _ = mime;
    use std::io::Write as _;
    let safe_name = safe_download_filename(name)?;
    let (dir, path) = download_dir_path(safe_name)?;
    let (mut guard, mut file) = create_download_temp(&dir, &path)?;
    let tmp = guard.0.clone().ok_or_else(|| "No download temp file".to_owned())?;
    let written = file
        .write_all(bytes)
        .and_then(|()| file.flush())
        .map_err(|e| format!("{}: {e}", path.display()));
    drop(file);
    written?;
    finish_temp_replace(&mut guard, &tmp, &path)
}

#[cfg(target_arch = "wasm32")]
mod web_revoke {
    use wasm_bindgen::prelude::wasm_bindgen;

    // Defer revocation so Safari/WebKit finishes initiating the download before the blob URL dies
    // (matches `crates/session-view/src/images/menu.rs`).
    #[wasm_bindgen(inline_js = "export function revokeObjectUrlLater(url) {\n  setTimeout(() => URL.revokeObjectURL(url), 60000);\n}\n")]
    extern "C" {
        #[wasm_bindgen(js_name = revokeObjectUrlLater)]
        pub fn revoke_object_url_later(url: &str);
    }
}

#[cfg(target_arch = "wasm32")]
fn click_download_anchor(href: &str, name: &str) -> Result<(), String> {
    use wasm_bindgen::JsCast;
    let failed = |_| "The browser refused the download".to_owned();
    let doc = web_sys::window().and_then(|w| w.document()).ok_or_else(|| "No page".to_owned())?;
    let link: web_sys::HtmlAnchorElement = doc.create_element("a").map_err(failed)?.unchecked_into();
    link.set_href(href);
    link.set_download(name);
    link.click();
    Ok(())
}

/// Triggers a direct browser download from `href` (never carrying `auth_token` credentials in the
/// URL) with `name` as the suggested filename. Called synchronously inside the click handler so
/// Safari/iOS keep the user activation gesture intact instead of blocking a post-fetch anchor.
#[cfg(target_arch = "wasm32")]
pub fn start_download_url(href: &str, name: &str) -> Result<String, String> {
    let safe_name = safe_download_filename(name)?;
    click_download_anchor(href, safe_name)?;
    Ok(safe_name.to_owned())
}

/// [`save_download_bytes`] in a browser: the page downloads it, where the browser puts downloads.
/// The anchor click happens after the async authenticated fetch, so browsers that require a live
/// user gesture for downloads (notably Safari/iOS) may block or open the Blob URL in a tab;
/// credentials are sent only in the request's `Authorization` header, never in the URL.
#[cfg(target_arch = "wasm32")]
pub fn save_download_bytes(name: &str, bytes: &[u8], mime: &str) -> Result<String, String> {
    let safe_name = safe_download_filename(name)?;
    let failed = |_| "The browser refused the download".to_owned();
    let arr = js_sys::Uint8Array::from(bytes);
    let parts = js_sys::Array::of1(&arr);
    let options = web_sys::BlobPropertyBag::new();
    options.set_type(&safe_download_mime(mime));
    let blob = web_sys::Blob::new_with_u8_array_sequence_and_options(&parts, &options).map_err(failed)?;
    let url = web_sys::Url::create_object_url_with_blob(&blob).map_err(failed)?;
    if let Err(e) = click_download_anchor(&url, safe_name) {
        web_sys::Url::revoke_object_url(&url).ok();
        return Err(e);
    }
    web_revoke::revoke_object_url_later(&url);
    Ok(safe_name.to_owned())
}

/// Writes `json` as `name` in the Downloads folder [`set_download_dir`] named; returns its path.
pub fn save_download(name: &str, json: &str) -> Result<String, String> {
    save_download_bytes(name, json.as_bytes(), "application/json")
}

#[cfg(not(target_arch = "wasm32"))]
fn cd_filename(header: &str) -> Option<String> {
    let mut plain = None;
    for part in header.split(';').map(str::trim) {
        let Some((key, value)) = part.split_once('=') else { continue };
        let value = value.trim();
        match key.trim().to_ascii_lowercase().as_str() {
            "filename*" => {
                let value = value.trim_matches('"');
                let encoded = value
                    .strip_prefix("UTF-8''")
                    .or_else(|| value.strip_prefix("utf-8''"))
                    .unwrap_or(value);
                let raw = percent_decode(encoded);
                let text = String::from_utf8_lossy(&raw).into_owned();
                if let Some(name) = sanitize_cd_name(&text) {
                    return Some(name);
                }
            }
            "filename" => {
                let value = value.trim_matches('"').replace("\\\"", "\"");
                plain = sanitize_cd_name(&value);
            }
            _ => {}
        }
    }
    plain
}

#[cfg(not(target_arch = "wasm32"))]
fn sanitize_cd_name(raw: &str) -> Option<String> {
    let base = raw.rsplit(['/', '\\']).next()?.trim();
    if base.is_empty() { return None; }
    safe_download_filename(base).ok().map(str::to_owned)
}

#[cfg(not(target_arch = "wasm32"))]
fn percent_decode(raw: &str) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = |b: u8| match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            };
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

#[cfg(not(target_arch = "wasm32"))]
fn resolve_download_name(suggested: &str, content_disposition: Option<&str>) -> Result<String, String> {
    let suggested = suggested.trim();
    if let Ok(name) = safe_download_filename(suggested) {
        return Ok(name.to_owned());
    }
    if let Some(name) = content_disposition.and_then(cd_filename)
        && let Ok(safe) = safe_download_filename(&name)
    {
        return Ok(safe.to_owned());
    }
    safe_download_filename(suggested).map(str::to_owned)
}

#[cfg(target_arch = "wasm32")]
mod wasm_impl {
    use super::*;

    impl Server {
        async fn get_download_inner(&self, path: &str, limit: u64) -> Result<DownloadFile, DownloadError> {
            let timeout = if limit >= (64 << 20) { Duration::from_secs(300) } else { Duration::from_secs(60) };
            let answer = self
                .exchange_with_limit("GET", path, None, Some(timeout), &[], limit)
                .await
                .map_err(DownloadError::Wire)?;
            let raw_ct = answer.content_type.clone();
            let bytes = answer.bytes("GET", path).map_err(DownloadError::Wire)?;
            let content_type = safe_download_mime(&raw_ct);
            Ok(DownloadFile { bytes, content_type })
        }

        /// Fetches raw file bytes and the server's sanitized content type from `path`
        /// (`/api/fs/read/...` or a machine route), using only the server's `Authorization`
        /// header and never `auth_token` in a URL. Redirects, 401/403 refusals, and 2xx HTML
        /// sign-in walls surface as classified [`DownloadError::Wire`] values.
        pub async fn get_download(&self, path: &str, limit: u64) -> Result<DownloadFile, DownloadError> {
            self.get_download_inner(path, limit).await
        }

        /// Like [`Self::get_download`], attaching `tag` so [`Self::abort_download`] cancels the
        /// underlying browser fetch immediately.
        pub async fn get_download_tagged(&self, tag: &str, path: &str, limit: u64) -> Result<DownloadFile, DownloadError> {
            let (result, aborted) = ureq_web::with_abort_tag_async(tag, self.get_download_inner(path, limit)).await;
            if aborted { Err(DownloadError::Cancelled) } else { result }
        }
    }

    impl Server {
        /// Aborts any in-flight browser download associated with `tag` immediately.
        pub fn abort_download(tag: &str) {
            let _ = ureq_web::abort_tag(tag);
        }
    }

}

#[cfg(not(target_arch = "wasm32"))]
mod native_impl {
    use std::io::Read as _;
    use std::time::Duration;

    use super::*;
    use crate::wire_error::WireKind;

    const DOWNLOAD_RESOLVE_TIMEOUT: Duration = Duration::from_secs(10);
    const DOWNLOAD_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
    const DOWNLOAD_HEADER_TIMEOUT: Duration = Duration::from_secs(30);
    const DOWNLOAD_PER_READ_TIMEOUT: Duration = Duration::from_secs(60);
    const DOWNLOAD_CHUNK_BYTES: usize = 64 * 1024;
    const ERROR_BODY_LIMIT: u64 = 64 << 10;

    impl Server {
        /// Aborts any in-flight browser download associated with `tag` (no-op natively, where
        /// cancellation is delivered through the streaming progress callback's stop flag).
        pub fn abort_download(_tag: &str) {}

        /// Streams authenticated file bytes from `path` into a temporary file in the Downloads
        /// folder with a bounded 64 KiB buffer, enforcing `limit` while streaming and replacing
        /// the destination atomically only after the complete response succeeds. `progress` sees
        /// `(sent, declared_len)` as chunks land and returns `false` to cancel.
        pub fn stream_download_to_file(
            &self,
            path: &str,
            suggested_name: &str,
            limit: u64,
            progress: &mut dyn FnMut(u64, Option<u64>) -> bool,
        ) -> Result<DownloadOutcome, DownloadError> {
            let fail = |kind| WireError::new("GET", path, kind);
            let agent = self.agent();
            let url = self.endpoint_url(path);
            let mut resp = super::super::http::call_idempotent(None, || {
                let mut req = agent
                    .get(&url)
                    .config()
                    .timeout_resolve(Some(DOWNLOAD_RESOLVE_TIMEOUT))
                    .timeout_connect(Some(DOWNLOAD_CONNECT_TIMEOUT))
                    .timeout_recv_response(Some(DOWNLOAD_HEADER_TIMEOUT))
                    .timeout_per_read(Some(DOWNLOAD_PER_READ_TIMEOUT))
                    .build()
                    .header("Accept-Encoding", "identity");
                if let Some(auth) = &self.auth {
                    req = req.header("Authorization", auth);
                }
                req
            })
            .map_err(|e| DownloadError::Wire(fail(crate::wire_error::transport(e))))?;
            let status = resp.status().as_u16();
            let header = |name: &str| resp.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_owned);
            let raw_ct = header("content-type").unwrap_or_default();
            let location = header("location");
            if status == 206 {
                return Err(DownloadError::Wire(fail(WireKind::NotOpenCode {
                    status,
                    what: "unexpected partial content (http status: 206)".to_owned(),
                })));
            }
            if (300..400).contains(&status) {
                return Err(DownloadError::Wire(fail(WireKind::Redirected { status, location })));
            }
            if !(200..300).contains(&status) {
                let mut body = Vec::new();
                resp.body_mut()
                    .as_reader()
                    .take(ERROR_BODY_LIMIT)
                    .read_to_end(&mut body)
                    .ok();
                if status >= 400 {
                    let (tag, message, _) = crate::wire_error::explanation(&raw_ct, &body);
                    return Err(DownloadError::Wire(fail(WireKind::Status { status, tag, message })));
                }
                return Err(DownloadError::Wire(fail(WireKind::NotOpenCode {
                    status,
                    what: "an informational answer".to_owned(),
                })));
            }
            let ct_essence = raw_ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
            if ct_essence.is_empty() || ct_essence == "text/html" {
                let what = if ct_essence.is_empty() {
                    "an answer with no content type".to_owned()
                } else {
                    "a web page (text/html)".to_owned()
                };
                return Err(DownloadError::Wire(fail(WireKind::NotOpenCode { status, what })));
            }
            let content_type = safe_download_mime(&raw_ct);
            let declared_len = header("content-length").and_then(|s| s.trim().parse::<u64>().ok());
            if let Some(len) = declared_len
                && len > limit
            {
                return Err(DownloadError::Wire(fail(WireKind::TooLarge { limit, length: Some(len) })));
            }
            let filename = resolve_download_name(suggested_name, header("content-disposition").as_deref())
                .map_err(DownloadError::Io)?;
            let (dir, dest) = download_dir_path(&filename).map_err(DownloadError::Io)?;
            let (mut guard, mut file) = create_download_temp(&dir, &dest).map_err(DownloadError::Io)?;
            let tmp = guard.0.clone().ok_or_else(|| DownloadError::Io("No download temp file".to_owned()))?;
            let mut reader = resp.body_mut().as_reader();
            let mut buf = vec![0u8; DOWNLOAD_CHUNK_BYTES];
            let mut total = 0u64;
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        total = total.saturating_add(n as u64);
                        if total > limit {
                            return Err(DownloadError::Wire(fail(WireKind::TooLarge { limit, length: declared_len })));
                        }
                        use std::io::Write as _;
                        file.write_all(&buf[..n])
                            .map_err(|e| DownloadError::Io(format!("{}: {e}", dest.display())))?;
                        if !progress(total, declared_len) {
                            return Err(DownloadError::Cancelled);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(DownloadError::Wire(fail(crate::wire_error::read_failure(e)))),
                }
            }
            if let Some(len) = declared_len
                && total != len
            {
                return Err(DownloadError::Wire(fail(WireKind::Dropped(format!(
                    "truncated download ({total} of {len} bytes)"
                )))));
            }
            use std::io::Write as _;
            file.flush().map_err(|e| DownloadError::Io(format!("{}: {e}", dest.display())))?;
            drop(file);
            let saved = finish_temp_replace(&mut guard, &tmp, &dest).map_err(DownloadError::Io)?;
            Ok(DownloadOutcome { saved, filename, content_type })
        }
    }
}
