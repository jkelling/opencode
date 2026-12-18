//! Client-side upload name/path validation and collision-safe auto-renaming.
//!
//! Policy (v1): the deliberate non-destructive choice is never to overwrite an existing workspace
//! entry and not to show an overwrite-confirmation UI; a colliding basename instead gets a
//! numeric suffix before its extension (`name (1).ext`, `name (2).ext`, ...), matched
//! case-insensitively so Windows/macOS cannot alias two uploaded names; every generated component
//! stays within 255 UTF-8 bytes. Shared reserved-name and character rules live in
//! `opencode_kit::client::validate_path_component` so downloads and uploads agree.

use std::collections::HashSet;

fn split_name_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(i) if i > 0 => (&name[..i], &name[i..]),
        _ => (name, ""),
    }
}

/// Folds a basename/path for case-insensitive collision checks on Windows/macOS.
pub(super) fn fold_name(name: &str) -> String {
    name.to_lowercase()
}

/// Validates a picked handle's basename. Separators are stripped to the final segment; empty,
/// `.` and `..` fall back to `file`; shared component rules reject controls/bidi, Windows-invalid
/// characters, trailing dots/spaces, over-255-byte names, and reserved device stems.
pub(super) fn safe_upload_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim_end_matches(['/', '\\']);
    let base = trimmed.rsplit(['/', '\\']).next().unwrap_or("").trim();
    let name = if base.is_empty() || base == "." || base == ".." { "file" } else { base };
    match opencode_kit::client::validate_path_component(name) {
        Ok(()) => Ok(name.to_owned()),
        Err("reserved device filename") => Err(opencode_i18n::t!("rune.files.upload.reservedFilename").to_owned()),
        Err(_) => Err(opencode_i18n::t!("rune.files.upload.unsafeFilename").to_owned()),
    }
}

pub(super) fn safe_relative_dir(raw: &str) -> Result<String, String> {
    let norm = raw.replace('\\', "/");
    if norm.starts_with('/') || norm.as_bytes().get(1) == Some(&b':') {
        return Err(opencode_i18n::t!("rune.files.upload.unsafeFolder").to_owned());
    }
    let trimmed = norm.trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let mut out = Vec::new();
    for part in trimmed.split('/') {
        match opencode_kit::client::validate_path_component(part) {
            Ok(()) => out.push(part),
            Err("reserved device filename") => {
                return Err(opencode_i18n::t!("rune.files.upload.reservedFolder").to_owned());
            }
            Err(_) => return Err(opencode_i18n::t!("rune.files.upload.unsafeFolder").to_owned()),
        }
    }
    Ok(out.join("/"))
}

fn truncate_component_to_bytes(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].trim_end_matches([' ', '.'])
}

fn suffix_candidate(stem: &str, ext: &str, n: u32) -> String {
    let suffix = if n == 0 { String::new() } else { format!(" ({n})") };
    let max = 255usize;
    let fixed = suffix.len().saturating_add(ext.len());
    if fixed > max {
        let ext_max = max.saturating_sub(suffix.len());
        let ext = truncate_component_to_bytes(ext, ext_max);
        return format!("{suffix}{ext}");
    }
    let stem = truncate_component_to_bytes(stem, max - fixed);
    format!("{stem}{suffix}{ext}")
}

/// Picks a collision-safe basename in the target folder, never exceeding 255 bytes.
/// `exists_name(candidate)` reports whether the server/local target already has that basename;
/// `reserved` holds folded basenames already claimed by pending uploads in the same folder.
pub(super) fn unique_upload_name(
    name: &str,
    exists_name: &impl Fn(&str) -> bool,
    reserved: &mut HashSet<String>,
) -> String {
    let (stem, ext) = split_name_ext(name);
    let mut n = 0u32;
    loop {
        let candidate = suffix_candidate(stem, ext, n);
        let key = fold_name(&candidate);
        if !reserved.contains(&key) && !exists_name(&candidate) {
            reserved.insert(key);
            return candidate;
        }
        n = n.saturating_add(1);
        if n == u32::MAX {
            return candidate;
        }
    }
}
