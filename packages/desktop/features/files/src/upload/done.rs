//! Applying terminal upload worker messages, including reconciling a late successful upload that
//! lands after the user already cancelled its row.

use opencode_kit::servers::fs;
use rune::Tx;

use super::{
    UploadEffect, UploadEvent, UploadFailure, UploadState, binding_matches, bump_rev,
    find_item_index, step,
};
use crate::{FilesHost, ops};

pub(super) fn apply_worker_done(
    host: &mut dyn FilesHost,
    id: u64,
    attempt: u64,
    final_target: Option<String>,
    result: Result<(), UploadFailure>,
    tx: &mut Tx,
) -> bool {
    let Some(idx) = find_item_index(host.files(), id) else {
        let pane = host.files_mut();
        if pane.uploads.active.as_ref().is_some_and(|a| a.id == id && a.attempt == attempt) {
            pane.uploads.active = None;
        }
        return true;
    };
    let (sid, target, name, server_base, workspace_dir, open_after, state_before, is_active) = {
        let item = &host.files().uploads.items[idx];
        let is_active = host.files().uploads.active.as_ref().is_some_and(|a| a.id == id && a.attempt == attempt);
        (
            item.session_id.clone(),
            item.target.clone(),
            item.name.clone(),
            item.server.base.clone(),
            item.workspace_dir.clone(),
            item.open_after,
            item.state.clone(),
            is_active,
        )
    };
    if matches!(state_before, UploadState::Cancelled | UploadState::Done { .. } | UploadState::Failed { .. }) {
        let live = binding_matches(host, &sid, &server_base, &workspace_dir);
        let reconcile = matches!(state_before, UploadState::Cancelled) && result.is_ok() && live;
        let reconciled_target = if reconcile {
            Some(final_target.filter(|t| !t.trim().is_empty()).unwrap_or_else(|| target.clone()))
        } else {
            None
        };
        {
            let pane = host.files_mut();
            if is_active {
                pane.uploads.active = None;
            }
            if let Some(item) = pane.uploads.items.get_mut(idx) {
                item.handle = None;
                if let Some(path) = &reconciled_target {
                    item.target = path.clone();
                    let _ = step(&mut item.state, UploadEvent::ReconcileDone { path: path.clone() });
                }
            }
            bump_rev(pane, &sid);
        }
        if let Some(path) = reconciled_target {
            // The server did receive the complete file after cancellation: refresh and tell the
            // user instead of leaving a "cancelled" row that silently hides a new workspace file.
            fs::invalidate_file(&server_base, &workspace_dir, &path);
            host.toast_succeed(opencode_i18n::t!("rune.files.upload.done").to_owned(), path.clone());
            refresh_and_open(host, &sid, &path, false, tx);
        }
        return true;
    }
    // A completion from a session/server/folder that is no longer live is dropped cleanly: free
    // the active slot and handle, remove the stale row, and never toast, refresh, or open.
    if !binding_matches(host, &sid, &server_base, &workspace_dir) {
        let pane = host.files_mut();
        if is_active {
            pane.uploads.active = None;
        }
        if let Some(idx) = find_item_index(pane, id) {
            let mut item = pane.uploads.items.remove(idx);
            item.handle = None;
        }
        bump_rev(pane, &sid);
        return true;
    }
    let target = final_target.filter(|t| !t.trim().is_empty()).unwrap_or(target);
    let effect = {
        let pane = host.files_mut();
        if is_active {
            pane.uploads.active = None;
        }
        let item = &mut pane.uploads.items[idx];
        item.target = target.clone();
        item.handle = None;
        let effect = match result {
            Ok(()) => step(&mut item.state, UploadEvent::Done { attempt, path: target.clone() }),
            Err(UploadFailure::Aborted) => step(&mut item.state, UploadEvent::Cancel),
            Err(e) => step(&mut item.state, UploadEvent::Failed { attempt, message: e.message(&name) }),
        };
        bump_rev(pane, &sid);
        effect
    };
    match effect {
        UploadEffect::Finished { path } => {
            host.toast_succeed(
                opencode_i18n::t!("rune.files.upload.done").to_owned(),
                path.clone(),
            );
            fs::invalidate_file(&server_base, &workspace_dir, &path);
            refresh_and_open(host, &sid, &path, open_after, tx);
        }
        UploadEffect::Failed { message } => {
            host.toast_fail(
                opencode_i18n::t!("rune.files.upload.failed").to_owned(),
                message,
            );
        }
        _ => {}
    }
    true
}

pub(super) fn refresh_and_open(host: &mut dyn FilesHost, sid: &str, path: &str, open_after: bool, tx: &mut Tx) {
    {
        let pane = host.files_mut();
        let _ = pane.insert_known_file(sid, path.to_owned());
        if let Some(ws) = pane.sessions.get_mut(sid) {
            let parts: Vec<&str> = path.split('/').collect();
            for i in 0..parts.len().saturating_sub(1) {
                ws.expanded_dirs.insert(parts[..=i].join("/"));
            }
            ws.rebuild_tree();
            ws.upload_rev = ws.upload_rev.wrapping_add(1);
        }
    }
    ops::refresh_workspace_tree(host, sid, true);
    if open_after {
        ops::open_workspace_file_for_session(host, sid, path, true, None, false, tx);
    }
}
