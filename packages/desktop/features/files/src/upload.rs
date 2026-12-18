//! Workspace uploads from `rune::FileHandle` picks: basename/path validation, collision-safe
//! auto-rename (preflighted against the server's folder listing), an explicit sequential queue
//! state machine with progress/cancel, tree refresh, and open-after-upload. Works for native
//! path/stream handles and browser/SAF handles.
//!
//! Queue policy: uploads run one at a time globally across the window (a single active upload)
//! so progress/cancel and target-name reservation stay coherent on every platform.
//! Collision policy (v1): non-destructive auto-rename with no overwrite-confirmation UI; existing
//! workspace entries are never overwritten (see [`paths`]).

mod done;
mod paths;
mod state;
mod view;
mod worker;

use done::apply_worker_done;
use paths::{fold_name, safe_relative_dir, safe_upload_name, unique_upload_name};
use worker::{WorkerJob, WorkerMsg, execute_worker};

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};

use opencode_kit::async_task::spawn_async;
use opencode_kit::client::Server;
use rune::{FileHandle, Tx, Waker};

use crate::FilesHost;

pub use state::{UploadEffect, UploadEvent, UploadFailure, UploadState, step};
pub use view::{view_strip, view_strip_narrow};

const MAX_UPLOAD_ITEMS: usize = 64;
const MAX_SETTLED_PER_SESSION: usize = 8;
const MAX_SETTLED_TOTAL: usize = 32;

#[derive(Clone, Debug)]
pub struct UploadItem {
    pub id: u64,
    pub session_id: String,
    /// Original validated basename (used for error messages and server preflight).
    pub name: String,
    /// Workspace-relative target path (including collision-safe filename).
    pub target: String,
    pub state: UploadState,
    server: Server,
    workspace_dir: String,
    target_dir: String,
    handle: Option<FileHandle>,
    size: Option<u64>,
    open_after: bool,
}

struct ActiveUpload {
    id: u64,
    attempt: u64,
    tag: String,
    stop: Arc<AtomicBool>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum PickerState {
    #[default]
    Idle,
    Picking,
}

/// Per-window workspace upload queue, owned by [`crate::FilesPane`].
pub struct Uploads {
    items: Vec<UploadItem>,
    next_id: u64,
    next_attempt: u64,
    active: Option<ActiveUpload>,
    picker: PickerState,
    narrow_expanded: bool,
    tx: Sender<WorkerMsg>,
    rx: Receiver<WorkerMsg>,
    waker: Option<Waker>,
}

impl Default for Uploads {
    fn default() -> Self {
        let (tx, rx) = channel();
        Self {
            items: Vec::new(),
            next_id: 1,
            next_attempt: 1,
            active: None,
            picker: PickerState::Idle,
            narrow_expanded: false,
            tx,
            rx,
            waker: None,
        }
    }
}

impl Uploads {
    pub(crate) fn set_waker(&mut self, waker: Waker) {
        self.waker = Some(waker);
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.active.is_some()
            || self.picker == PickerState::Picking
            || self.items.iter().any(|i| i.state.is_pending())
    }

    /// Whether the picker is open or `sid` has any queued/active upload.
    pub fn busy_for(&self, sid: &str) -> bool {
        self.picker == PickerState::Picking
            || self.items.iter().any(|i| {
                i.session_id == sid
                    && matches!(i.state, UploadState::Queued | UploadState::Reading { .. } | UploadState::Uploading { .. })
            })
    }

    pub(crate) fn narrow_expanded(&self) -> bool {
        self.narrow_expanded
    }

    pub(crate) fn items_for(&self, sid: &str) -> impl Iterator<Item = &UploadItem> {
        self.items.iter().filter(move |i| i.session_id == sid)
    }

    pub(crate) fn has_items_for(&self, sid: &str) -> bool {
        self.items.iter().any(|i| i.session_id == sid)
    }

    pub(crate) fn begin_pick(&mut self) -> bool {
        if self.picker == PickerState::Picking {
            return false;
        }
        self.picker = PickerState::Picking;
        true
    }

    pub(crate) fn end_pick(&mut self) {
        self.picker = PickerState::Idle;
    }

    /// Approximate heap bytes retained by the upload queue (rows, strings, handles metadata).
    pub fn estimated_bytes(&self) -> usize {
        let mut total = self
            .items
            .capacity()
            .saturating_mul(std::mem::size_of::<UploadItem>() + 1);
        for item in &self.items {
            total = total
                .saturating_add(item.session_id.capacity())
                .saturating_add(item.name.capacity())
                .saturating_add(item.target.capacity())
                .saturating_add(item.workspace_dir.capacity())
                .saturating_add(item.target_dir.capacity())
                .saturating_add(item.server.base.capacity());
            match &item.state {
                UploadState::Done { path } => total = total.saturating_add(path.capacity()),
                UploadState::Failed { message } => total = total.saturating_add(message.capacity()),
                _ => {}
            }
        }
        if let Some(active) = &self.active {
            total = total
                .saturating_add(std::mem::size_of::<ActiveUpload>())
                .saturating_add(active.tag.capacity());
        }
        total
    }

    /// Drops old settled (Done/Failed/Cancelled) rows, returning affected session IDs. With
    /// `drop_hidden`, rows for sessions other than `active_sid` are evicted first.
    pub(crate) fn prune_settled(
        &mut self,
        per_session: usize,
        total: usize,
        active_sid: Option<&str>,
        drop_hidden: bool,
    ) -> Vec<String> {
        let mut seen_per_session: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
        let mut settled_total = 0usize;
        let mut remove = vec![false; self.items.len()];
        for (i, item) in self.items.iter().enumerate().rev() {
            if item.state.is_pending()
                || self.active.as_ref().is_some_and(|a| a.id == item.id)
            {
                continue;
            }
            settled_total = settled_total.saturating_add(1);
            if drop_hidden && active_sid != Some(item.session_id.as_str()) {
                remove[i] = true;
                continue;
            }
            let count = seen_per_session.entry(item.session_id.as_str()).or_default();
            *count += 1;
            if *count > per_session || settled_total > total {
                remove[i] = true;
            }
        }
        if !remove.iter().any(|r| *r) {
            return Vec::new();
        }
        let mut affected: Vec<String> = Vec::new();
        let mut idx = 0usize;
        self.items.retain(|item| {
            let drop = remove.get(idx).copied().unwrap_or(false);
            idx += 1;
            if drop {
                if !affected.iter().any(|s| s == &item.session_id) {
                    affected.push(item.session_id.clone());
                }
                false
            } else {
                true
            }
        });
        affected
    }

    /// Cancels an active upload belonging to `sid` for session teardown while keeping its active
    /// slot occupied until the worker acknowledges cancellation (no overlapping worker).
    pub(crate) fn forget_session(&mut self, sid: &str) {
        let stop = self.active.as_ref().and_then(|a| {
            self.items
                .iter()
                .find(|i| i.id == a.id && i.session_id == sid)
                .map(|_| (Arc::clone(&a.stop), a.tag.clone()))
        });
        if let Some((stop, tag)) = stop {
            stop.store(true, Ordering::Relaxed);
            Server::abort_upload(&tag);
        }
        self.items.retain(|i| i.session_id != sid);
    }
}

fn binding_matches(host: &dyn FilesHost, sid: &str, server_base: &str, workspace_dir: &str) -> bool {
    host.live_server().is_some_and(|l| l.base == server_base)
        && host.session_directory(sid) == Some(workspace_dir)
}

fn active_file_path(host: &dyn FilesHost, sid: &str) -> Option<String> {
    let (opened, active) = host.session_open_file_tabs(sid);
    active
        .as_deref()
        .and_then(crate::data::file_tab_path)
        .or_else(|| opened.iter().rev().find_map(|id| crate::data::file_tab_path(id)))
}

/// Default upload destination: an explicitly selected folder in the tree, else the active/open
/// file's parent folder, else the workspace root.
pub fn default_target_dir(host: &dyn FilesHost, sid: &str) -> String {
    if let Some(ws) = host.files().sessions.get(sid)
        && let Some(sel) = ws.tree.selected().next()
    {
        let target = if ws.tree.get(sel).is_some_and(|n| n.dir) { sel } else { opencode_kit::path::parent(sel) };
        if let Ok(dir) = safe_relative_dir(target) {
            return dir;
        }
    }
    if let Some(path) = active_file_path(host, sid)
        && let Ok(dir) = safe_relative_dir(opencode_kit::path::parent(&path))
    {
        return dir;
    }
    String::new()
}

/// Opens the platform file picker (multiple files) and queues the chosen handles for upload to
/// `folder` (workspace-relative) or [`default_target_dir`]. Uses `tx.pick_files` so browser/SAF
/// handles work on mobile without assuming local paths.
pub fn pick_upload<H: FilesHost + 'static>(host: &mut H, sid: &str, folder: Option<&str>, tx: &mut Tx) {
    let Some(server) = host.live_server().cloned() else {
        host.toast_fail(
            opencode_i18n::t!("rune.files.upload.failed").to_owned(),
            opencode_i18n::t!("rune.files.upload.noServer").to_owned(),
        );
        return;
    };
    let Some(workspace_dir) = host.session_directory(sid).filter(|d| !d.is_empty()).map(str::to_owned) else {
        host.toast_fail(
            opencode_i18n::t!("rune.files.upload.failed").to_owned(),
            opencode_i18n::t!("common.requestFailed").to_owned(),
        );
        return;
    };
    if !host.files_mut().uploads.begin_pick() {
        return;
    }
    bump_rev(host.files_mut(), sid);
    tx.instant();
    let dir = match folder {
        Some(f) => safe_relative_dir(f),
        None => Ok(default_target_dir(host, sid)),
    };
    let dir = match dir {
        Ok(dir) => dir,
        Err(e) => {
            let pane = host.files_mut();
            pane.uploads.end_pick();
            bump_rev(pane, sid);
            host.toast_fail(opencode_i18n::t!("rune.files.upload.failed").to_owned(), e);
            tx.instant();
            return;
        }
    };
    let sid_owned = sid.to_owned();
    let (server2, workspace_dir2) = (server.clone(), workspace_dir.clone());
    let opts = rune::FileDialogOptions { title: opencode_i18n::t!("rune.files.upload.pickerTitle").to_owned(), ..Default::default() };
    tx.pick_files(opts, move |s: &mut H, result, tx: &mut Tx| {
        {
            let pane = s.files_mut();
            pane.uploads.end_pick();
            bump_rev(pane, &sid_owned);
        }
        match result {
            Ok(Some(handles)) if !handles.is_empty() => {
                if !binding_matches(s, &sid_owned, &server2.base, &workspace_dir2) {
                    s.toast_fail(
                        opencode_i18n::t!("rune.files.upload.failed").to_owned(),
                        opencode_i18n::t!("rune.files.upload.noServer").to_owned(),
                    );
                } else {
                    enqueue_batch(s, &sid_owned, server2, workspace_dir2, &dir, handles, tx);
                }
            }
            Ok(Some(_) | None) => {}
            Err(e) => s.toast_fail(
                opencode_i18n::t!("rune.status.filePickerFailed").to_owned(),
                format!("{}: {e}", opencode_i18n::t!("rune.files.upload.failed")),
            ),
        }
        tx.instant();
    });
}

fn join_target(dir: &str, name: &str) -> String {
    if dir.is_empty() { name.to_owned() } else { format!("{dir}/{name}") }
}

/// Queues picked handles for sequential upload into `target_dir`, bounded to
/// [`MAX_UPLOAD_ITEMS`] pending items and collision-safe against known and queued targets.
/// The final name is preflighted against the live server folder by the worker before upload.
pub fn enqueue_batch(
    host: &mut dyn FilesHost,
    sid: &str,
    server: Server,
    workspace_dir: String,
    target_dir: &str,
    handles: Vec<FileHandle>,
    tx: &mut Tx,
) {
    let total = handles.len();
    let pending = host
        .files()
        .uploads
        .items
        .iter()
        .filter(|i| i.session_id == sid && i.state.is_pending())
        .count();
    let slots = MAX_UPLOAD_ITEMS.saturating_sub(pending);
    if slots == 0 {
        host.toast_fail(
            opencode_i18n::t!("rune.files.upload.failed").to_owned(),
            opencode_i18n::t!("rune.files.upload.tooMany").to_owned(),
        );
        tx.instant();
        return;
    }
    let dropped = total.saturating_sub(slots);
    let open_after = total == 1;
    let dir = match safe_relative_dir(target_dir) {
        Ok(d) => d,
        Err(e) => {
            host.toast_fail(opencode_i18n::t!("rune.files.upload.failed").to_owned(), e);
            tx.instant();
            return;
        }
    };
    let mut reserved: HashSet<String> = host
        .files()
        .uploads
        .items
        .iter()
        .filter(|i| i.session_id == sid && i.state.is_pending() && i.target_dir == dir)
        .map(|i| fold_name(opencode_kit::path::basename(&i.target)))
        .collect();
    let mut prepared = Vec::new();
    let mut errors = Vec::new();
    {
        let ws = host.files().sessions.get(sid);
        let exists = |candidate: &str| {
            let rel = join_target(&dir, candidate);
            ws.is_some_and(|w| w.known_files.contains(&rel) || w.known_dirs.contains(&rel))
        };
        for handle in handles.into_iter().take(slots) {
            let raw_name = handle.name().to_owned();
            match safe_upload_name(&raw_name) {
                Ok(name) => {
                    let size = handle.size();
                    let unique_name = unique_upload_name(&name, &exists, &mut reserved);
                    let target = join_target(&dir, &unique_name);
                    prepared.push((name, target, handle, size));
                }
                Err(e) => errors.push((raw_name, e)),
            }
        }
    }
    {
        let pane = host.files_mut();
        if prepared.is_empty() && errors.is_empty() {
            return;
        }
        // A new batch replaces settled rows from the previous one.
        pane.uploads.items.retain(|i| i.session_id != sid || i.state.is_pending());
        for (name, target, handle, size) in prepared {
            let id = pane.uploads.next_id;
            pane.uploads.next_id = pane.uploads.next_id.wrapping_add(1).max(1);
            pane.uploads.items.push(UploadItem {
                id,
                session_id: sid.to_owned(),
                name,
                target,
                state: UploadState::Queued,
                server: server.clone(),
                workspace_dir: workspace_dir.clone(),
                target_dir: dir.clone(),
                handle: Some(handle),
                size,
                open_after,
            });
        }
        for (raw_name, message) in &errors {
            let id = pane.uploads.next_id;
            pane.uploads.next_id = pane.uploads.next_id.wrapping_add(1).max(1);
            pane.uploads.items.push(UploadItem {
                id,
                session_id: sid.to_owned(),
                name: raw_name.clone(),
                target: raw_name.clone(),
                state: UploadState::Failed { message: message.clone() },
                server: server.clone(),
                workspace_dir: workspace_dir.clone(),
                target_dir: dir.clone(),
                handle: None,
                size: None,
                open_after: false,
            });
        }
        bump_rev(pane, sid);
    }
    for (raw_name, message) in errors {
        host.toast_fail(
            opencode_i18n::t!("rune.files.upload.failed").to_owned(),
            format!("{raw_name}: {message}"),
        );
    }
    if dropped > 0 {
        host.toast_fail(
            opencode_i18n::t!("rune.files.upload.failed").to_owned(),
            opencode_i18n::t!("rune.files.upload.tooMany").to_owned(),
        );
    }
    let _ = start_next(host);
    tx.instant();
}

pub(crate) fn bump_rev(pane: &mut crate::FilesPane, sid: &str) {
    let ws = pane.sessions.entry(sid.to_owned()).or_default();
    ws.upload_rev = ws.upload_rev.wrapping_add(1);
}

fn find_item_index(pane: &crate::FilesPane, id: u64) -> Option<usize> {
    pane.uploads.items.iter().position(|i| i.id == id)
}

fn start_next(host: &mut dyn FilesHost) -> bool {
    if host.files().uploads.active.is_some() {
        return false;
    }
    let Some(idx) = host.files().uploads.items.iter().position(|i| i.state == UploadState::Queued) else {
        return false;
    };
    let attempt = {
        let pane = host.files_mut();
        pane.uploads.next_attempt = pane.uploads.next_attempt.wrapping_add(1).max(1);
        pane.uploads.next_attempt
    };
    let (sid, id, effect) = {
        let item = &mut host.files_mut().uploads.items[idx];
        (item.session_id.clone(), item.id, step(&mut item.state, UploadEvent::Start { attempt }))
    };
    if !matches!(effect, UploadEffect::Spawn { .. }) {
        return false;
    }
    let tag = format!("file-upload:{id}:{attempt}");
    let stop = Arc::new(AtomicBool::new(false));
    let (job, pane_waker, sender) = {
        let pane = host.files_mut();
        let item = &mut pane.uploads.items[idx];
        let handle = item.handle.take();
        let (server, workspace_dir, target, name, target_dir, size) = (
            item.server.clone(),
            item.workspace_dir.clone(),
            item.target.clone(),
            item.name.clone(),
            item.target_dir.clone(),
            item.size,
        );
        let reserved: Vec<String> = pane
            .uploads
            .items
            .iter()
            .filter(|other| {
                other.id != id
                    && other.session_id == sid
                    && other.state.is_pending()
                    && other.target_dir == target_dir
            })
            .map(|other| opencode_kit::path::basename(&other.target).to_owned())
            .collect();
        let sender = pane.uploads.tx.clone();
        let pane_waker = pane.waker.clone();
        pane.uploads.active = Some(ActiveUpload { id, attempt, tag: tag.clone(), stop: Arc::clone(&stop) });
        bump_rev(pane, &sid);
        let job = handle.map(|handle| WorkerJob {
            server,
            workspace_dir,
            target,
            name,
            handle,
            size,
            stop,
            tag,
            sender: sender.clone(),
            wake: pane_waker.clone(),
            id,
            attempt,
            reserved,
        });
        (job, pane_waker, sender)
    };
    let Some(job) = job else {
        let msg = WorkerMsg::Done {
            id,
            attempt,
            target: None,
            result: Err(UploadFailure::Other(
                opencode_i18n::t!("rune.files.upload.missingHandle").to_owned(),
            )),
        };
        sender.send(msg).ok();
        if let Some(w) = pane_waker { w(); }
        return true;
    };
    let spawn_fail_sender = sender.clone();
    let spawn_fail_wake = pane_waker.clone();
    let spawned = spawn_async("file-upload", async move {
        execute_worker(job).await;
    });
    if let Err(e) = spawned {
        opencode_kernel::diag_eprintln!("file upload didn't start: {e}");
        spawn_fail_sender
            .send(WorkerMsg::Done {
                id,
                attempt,
                target: None,
                result: Err(UploadFailure::Other(opencode_i18n::t!(
                    "rune.files.upload.workerStart",
                    error = e.to_string()
                ))),
            })
            .ok();
        if let Some(w) = spawn_fail_wake { w(); }
    }
    true
}

/// Applies worker progress/result messages and starts the next queued item.
pub fn poll_uploads(host: &mut dyn FilesHost, tx: &mut Tx) -> bool {
    let mut msgs = Vec::new();
    {
        while let Ok(msg) = host.files().uploads.rx.try_recv() {
            msgs.push(msg);
        }
    }
    let mut changed = false;
    for msg in msgs {
        match msg {
            WorkerMsg::Uploading { id, attempt, total } => {
                let pane = host.files_mut();
                if let Some(idx) = find_item_index(pane, id) {
                    let item = &mut pane.uploads.items[idx];
                    let before = item.state.clone();
                    let _ = step(&mut item.state, UploadEvent::Uploading { attempt, total });
                    if item.state != before {
                        let sid = item.session_id.clone();
                        bump_rev(pane, &sid);
                        changed = true;
                    }
                }
            }
            WorkerMsg::Progress { id, attempt, sent, total } => {
                let pane = host.files_mut();
                if let Some(idx) = find_item_index(pane, id) {
                    let item = &mut pane.uploads.items[idx];
                    let before = item.state.clone();
                    let _ = step(&mut item.state, UploadEvent::Progress { attempt, sent, total });
                    if item.state != before {
                        let sid = item.session_id.clone();
                        bump_rev(pane, &sid);
                        changed = true;
                    }
                }
            }
            WorkerMsg::Done { id, attempt, target, result } => {
                changed |= apply_worker_done(host, id, attempt, target, result, tx);
            }
        }
    }
    changed |= prune_settled_uploads(host);
    changed |= start_next(host);
    if changed {
        tx.instant();
    }
    changed
}

fn prune_settled_uploads(host: &mut dyn FilesHost) -> bool {
    let affected = host
        .files_mut()
        .uploads
        .prune_settled(MAX_SETTLED_PER_SESSION, MAX_SETTLED_TOTAL, None, false);
    if affected.is_empty() {
        return false;
    }
    let pane = host.files_mut();
    for sid in affected {
        bump_rev(pane, &sid);
    }
    true
}

/// Cancels one upload item (queued, reading, or uploading) and aborts its in-flight request.
/// The active slot stays occupied until the cancelled worker posts its terminal message, so a
/// following queued upload never overlaps it.
pub fn cancel_upload(host: &mut dyn FilesHost, sid: &str, id: u64, tx: &mut Tx) {
    let Some(idx) = find_item_index(host.files(), id) else { return };
    if host.files().uploads.items[idx].session_id != sid {
        return;
    }
    let effect = {
        let pane = host.files_mut();
        let item = &mut pane.uploads.items[idx];
        item.handle = None;
        let effect = step(&mut item.state, UploadEvent::Cancel);
        bump_rev(pane, sid);
        effect
    };
    if effect == UploadEffect::Abort {
        let to_stop = host
            .files()
            .uploads
            .active
            .as_ref()
            .filter(|a| a.id == id)
            .map(|a| (Arc::clone(&a.stop), a.tag.clone()));
        if let Some((stop, tag)) = to_stop {
            stop.store(true, Ordering::Relaxed);
            Server::abort_upload(&tag);
        }
    }
    let _ = start_next(host);
    tx.instant();
}

/// Flips the compact narrow-width upload strip between collapsed (active + summary) and expanded.
pub fn toggle_upload_strip(host: &mut dyn FilesHost, sid: &str, tx: &mut Tx) {
    let pane = host.files_mut();
    pane.uploads.narrow_expanded = !pane.uploads.narrow_expanded;
    bump_rev(pane, sid);
    tx.instant();
}

/// Removes settled rows for `sid` from the compact upload strip.
pub fn dismiss_uploads(host: &mut dyn FilesHost, sid: &str, tx: &mut Tx) {
    let pane = host.files_mut();
    let before = pane.uploads.items.len();
    let active_id = pane.uploads.active.as_ref().map(|a| a.id);
    pane.uploads.items.retain(|i| {
        i.session_id != sid
            || active_id == Some(i.id)
            || !matches!(i.state, UploadState::Done { .. } | UploadState::Failed { .. } | UploadState::Cancelled)
    });
    if pane.uploads.items.len() != before {
        bump_rev(pane, sid);
        tx.instant();
    }
}
