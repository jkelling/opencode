//! Authenticated file downloads for every real file kind (workspace, outside, and machine
//! files; virtual skill files keep the action hidden): an explicit state machine keyed by
//! `(session, server, path)` with duplicate prevention/progress/cancel, streaming native saves to
//! the Downloads folder with a bounded buffer, bounded browser downloads, stale-binding checks,
//! and toasts.

mod view;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

use opencode_kit::async_task::spawn_async;
use opencode_kit::client::{DownloadError as DownloadFailure, DownloadOutcome, MAX_DOWNLOAD_BYTES, Server};
#[cfg(target_arch = "wasm32")]
use opencode_kit::client::{save_download_bytes, start_download_url};
#[cfg(not(target_arch = "wasm32"))]
use rune::time::Instant;
use rune::{Tx, Waker};

use crate::{FilesHost, data};

pub use view::view_strip;

#[cfg(not(target_arch = "wasm32"))]
const PROGRESS_EVERY: Duration = Duration::from_millis(50);
const MAX_SETTLED_PER_SESSION: usize = 4;
const MAX_SETTLED_TOTAL: usize = 16;

/// Explicit lifecycle state of one download keyed by `(sid, server, path)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DownloadState {
    Idle,
    Downloading { attempt: u64, sent: u64, total: Option<u64> },
    /// Cancelled by the user; the row stays visible and busy until the worker acknowledges.
    Cancelling { attempt: u64 },
    Done { saved: String },
    Failed { message: String },
}

/// Events delivered to one download's transition function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DownloadEvent {
    Start { attempt: u64, total: Option<u64> },
    Progress { attempt: u64, sent: u64, total: Option<u64> },
    Done { attempt: u64, saved: String },
    Failed { attempt: u64, message: String },
    Cancel,
    /// The cancelled worker finished (with a cancellation or a late terminal result).
    CancelAck { attempt: u64 },
    Dismiss,
}

/// What the download runner must do after a transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DownloadEffect {
    None,
    Spawn { attempt: u64 },
    Abort,
}

/// The single download transition function. Duplicate starts while active are refused, cancellation
/// keeps a visible cancelling state until the worker acknowledges, and stale attempts or late
/// events after cancellation are ignored.
pub fn step(state: &mut DownloadState, event: DownloadEvent) -> DownloadEffect {
    match event {
        DownloadEvent::Start { attempt, total }
            if matches!(
                *state,
                DownloadState::Idle | DownloadState::Done { .. } | DownloadState::Failed { .. }
            ) =>
        {
            *state = DownloadState::Downloading { attempt, sent: 0, total };
            DownloadEffect::Spawn { attempt }
        }
        DownloadEvent::Progress { attempt, sent, total }
            if matches!(*state, DownloadState::Downloading { attempt: a, .. } if a == attempt) =>
        {
            if let DownloadState::Downloading { sent: s, total: t, .. } = state {
                *s = sent.min(total.unwrap_or(sent));
                *t = total.or(*t);
            }
            DownloadEffect::None
        }
        DownloadEvent::Done { attempt, saved }
            if matches!(*state, DownloadState::Downloading { attempt: a, .. } if a == attempt) =>
        {
            *state = DownloadState::Done { saved };
            DownloadEffect::None
        }
        DownloadEvent::Failed { attempt, message }
            if matches!(*state, DownloadState::Downloading { attempt: a, .. } if a == attempt) =>
        {
            *state = DownloadState::Failed { message };
            DownloadEffect::None
        }
        DownloadEvent::Cancel => match state {
            DownloadState::Downloading { attempt, .. } => {
                *state = DownloadState::Cancelling { attempt: *attempt };
                DownloadEffect::Abort
            }
            DownloadState::Done { .. } | DownloadState::Failed { .. } => {
                *state = DownloadState::Idle;
                DownloadEffect::None
            }
            DownloadState::Idle | DownloadState::Cancelling { .. } => DownloadEffect::None,
        },
        DownloadEvent::CancelAck { attempt }
            if matches!(
                *state,
                DownloadState::Downloading { attempt: a, .. } | DownloadState::Cancelling { attempt: a }
                    if a == attempt
            ) =>
        {
            *state = DownloadState::Idle;
            DownloadEffect::None
        }
        DownloadEvent::Dismiss => {
            if matches!(*state, DownloadState::Done { .. } | DownloadState::Failed { .. }) {
                *state = DownloadState::Idle;
            }
            DownloadEffect::None
        }
        _ => DownloadEffect::None,
    }
}

/// Identity of one downloadable file in the UI state machine.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DownloadKey {
    pub session_id: String,
    pub server_base: String,
    pub path: String,
}

#[derive(Clone, Debug)]
pub struct DownloadEntry {
    pub id: u64,
    pub key: DownloadKey,
    pub name: String,
    pub state: DownloadState,
    origin_directory: String,
    last_attempt: u64,
    tag: String,
    stop: Option<Arc<AtomicBool>>,
}

impl DownloadEntry {
    pub(crate) fn is_downloading(&self) -> bool {
        matches!(self.state, DownloadState::Downloading { .. })
    }

    pub(crate) fn is_pending(&self) -> bool {
        matches!(self.state, DownloadState::Downloading { .. } | DownloadState::Cancelling { .. })
    }
}

enum DownloadMsg {
    #[cfg(not(target_arch = "wasm32"))]
    Progress { id: u64, attempt: u64, sent: u64, total: Option<u64> },
    Done { id: u64, attempt: u64, result: Result<DownloadOutcome, DownloadFailure> },
}

#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
struct DownloadJob {
    id: u64,
    attempt: u64,
    server: Server,
    url: String,
    name: String,
    stop: Arc<AtomicBool>,
    tag: String,
    sender: Sender<DownloadMsg>,
    wake: Option<Waker>,
}

/// Per-window download state machine and worker channel, owned by [`crate::FilesPane`].
pub struct Downloads {
    entries: Vec<DownloadEntry>,
    next_id: u64,
    next_attempt: u64,
    tx: Sender<DownloadMsg>,
    rx: Receiver<DownloadMsg>,
    waker: Option<Waker>,
}

impl Default for Downloads {
    fn default() -> Self {
        let (tx, rx) = channel();
        Self {
            entries: Vec::new(),
            next_id: 1,
            next_attempt: 1,
            tx,
            rx,
            waker: None,
        }
    }
}

impl Downloads {
    pub(crate) fn set_waker(&mut self, waker: Waker) {
        self.waker = Some(waker);
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.entries.iter().any(|e| e.is_pending() || e.stop.is_some())
    }

    /// Whether `key` is downloading or still finishing a cancelled worker.
    pub(crate) fn busy(&self, sid: &str, server_base: &str, path: &str) -> bool {
        self.entries.iter().any(|e| {
            e.key.session_id == sid
                && e.key.server_base == server_base
                && e.key.path == path
                && (e.is_pending() || e.stop.is_some())
        })
    }

    pub(crate) fn items_for(&self, sid: &str) -> impl Iterator<Item = &DownloadEntry> {
        self.entries
            .iter()
            .filter(move |e| e.key.session_id == sid && !matches!(e.state, DownloadState::Idle))
    }

    pub(crate) fn has_items_for(&self, sid: &str) -> bool {
        self.items_for(sid).next().is_some()
    }

    pub fn estimated_bytes(&self) -> usize {
        let mut total = self
            .entries
            .capacity()
            .saturating_mul(std::mem::size_of::<DownloadEntry>() + 1);
        for entry in &self.entries {
            total = total
                .saturating_add(entry.key.session_id.capacity())
                .saturating_add(entry.key.server_base.capacity())
                .saturating_add(entry.key.path.capacity())
                .saturating_add(entry.name.capacity())
                .saturating_add(entry.origin_directory.capacity())
                .saturating_add(entry.tag.capacity());
            match &entry.state {
                DownloadState::Done { saved } => total = total.saturating_add(saved.capacity()),
                DownloadState::Failed { message } => total = total.saturating_add(message.capacity()),
                _ => {}
            }
        }
        total
    }

    /// Stops active downloads of a forgotten session and drops its rows.
    pub(crate) fn forget_session(&mut self, sid: &str) {
        for entry in &mut self.entries {
            if entry.key.session_id == sid
                && let Some(stop) = entry.stop.take()
            {
                stop.store(true, Ordering::Relaxed);
                Server::abort_download(&entry.tag);
            }
        }
        self.entries.retain(|e| e.key.session_id != sid);
    }

    fn prune(&mut self) -> Vec<String> {
        let mut seen: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
        let mut settled_total = 0usize;
        let mut remove = vec![false; self.entries.len()];
        for (i, entry) in self.entries.iter().enumerate().rev() {
            if matches!(entry.state, DownloadState::Idle) {
                if entry.stop.is_none() {
                    remove[i] = true;
                }
                continue;
            }
            if entry.is_pending() {
                continue;
            }
            settled_total = settled_total.saturating_add(1);
            let count = seen.entry(entry.key.session_id.as_str()).or_default();
            *count += 1;
            if *count > MAX_SETTLED_PER_SESSION || settled_total > MAX_SETTLED_TOTAL {
                remove[i] = true;
            }
        }
        if !remove.iter().any(|r| *r) {
            return Vec::new();
        }
        let mut affected: Vec<String> = Vec::new();
        let mut idx = 0usize;
        self.entries.retain(|entry| {
            let drop = remove.get(idx).copied().unwrap_or(false);
            idx += 1;
            if drop {
                if !affected.iter().any(|s| s == &entry.key.session_id) {
                    affected.push(entry.key.session_id.clone());
                }
                false
            } else {
                true
            }
        });
        affected
    }
}

fn download_name(path: &str) -> String {
    let base = opencode_kit::path::basename(path).trim();
    if base.is_empty() || base == "." || base == ".." { "download".to_owned() } else { base.to_owned() }
}

/// Whether `path` can be downloaded: real workspace/outside files and machine files have a
/// stream route; virtual skill files do not and keep the action hidden.
pub fn can_download(path: &str) -> bool {
    !data::is_virtual_skill(path)
}

fn binding_matches(host: &dyn FilesHost, sid: &str, server_base: &str, directory: &str) -> bool {
    host.live_server().is_some_and(|l| l.base == server_base)
        && host.session_directory(sid) == Some(directory)
}

/// Starts a background download of `path` in `sid`'s workspace (or an absolute/machine path).
pub fn start_download(host: &mut dyn FilesHost, sid: &str, path: &str, name: &str, tx: &mut Tx) {
    if !can_download(path) {
        return;
    }
    let Some(server) = host.live_server().cloned() else {
        host.toast_fail(
            opencode_i18n::t!("rune.files.download.failed").to_owned(),
            opencode_i18n::t!("rune.files.download.noServer").to_owned(),
        );
        return;
    };
    let Some(directory) = data::read_directory(host, sid, path).or_else(|| {
        data::is_machine_file(path).then(|| host.session_directory(sid).unwrap_or("").to_owned())
    }) else {
        host.toast_fail(
            opencode_i18n::t!("rune.files.download.failed").to_owned(),
            opencode_i18n::t!("common.requestFailed").to_owned(),
        );
        return;
    };
    let Some(url) = data::live_download_url(path, &directory) else { return };
    let display_name = if name.trim().is_empty() { download_name(path) } else { name.to_owned() };
    let key = DownloadKey { session_id: sid.to_owned(), server_base: server.base.clone(), path: path.to_owned() };
    let (attempt, tag, stop, id, sender, wake, direct) = {
        let pane = host.files_mut();
        if pane.downloads.busy(&key.session_id, &key.server_base, &key.path) {
            return;
        }
        let attempt = {
            pane.downloads.next_attempt = pane.downloads.next_attempt.wrapping_add(1).max(1);
            pane.downloads.next_attempt
        };
        let tag = format!("file-download:{}:{attempt}", pane.downloads.next_id);
        let stop = Arc::new(AtomicBool::new(false));
        let idx = pane.downloads.entries.iter().position(|e| e.key == key);
        let id = if let Some(idx) = idx {
            pane.downloads.entries[idx].id
        } else {
            let id = pane.downloads.next_id;
            pane.downloads.next_id = pane.downloads.next_id.wrapping_add(1).max(1);
            pane.downloads.entries.push(DownloadEntry {
                id,
                key: key.clone(),
                name: display_name.clone(),
                state: DownloadState::Idle,
                origin_directory: directory.clone(),
                last_attempt: 0,
                tag: String::new(),
                stop: None,
            });
            id
        };
        let idx = pane.downloads.entries.iter().position(|e| e.id == id).unwrap_or(0);
        let entry = &mut pane.downloads.entries[idx];
        entry.name = display_name.clone();
        entry.origin_directory = directory;
        entry.last_attempt = attempt;
        entry.tag = tag.clone();
        entry.stop = Some(Arc::clone(&stop));
        let effect = step(&mut entry.state, DownloadEvent::Start { attempt, total: None });
        if !matches!(effect, DownloadEffect::Spawn { .. }) {
            entry.stop = None;
            return;
        }
        let sender = pane.downloads.tx.clone();
        let wake = pane.waker.clone();
        // Unauthenticated browsers keep the user-activation gesture by clicking a direct
        // `stream_url` anchor synchronously; authenticated servers must send credentials in the
        // request header (never in a URL), so they use the bounded async fetch and Blob path.
        #[cfg(target_arch = "wasm32")]
        let direct = if let Some(href) = server.stream_url(&url) {
            let result = start_download_url(&href, &display_name);
            let entry = &mut pane.downloads.entries[idx];
            entry.stop = None;
            match &result {
                Ok(saved) => {
                    let _ = step(&mut entry.state, DownloadEvent::Done { attempt, saved: saved.clone() });
                }
                Err(message) => {
                    let _ = step(
                        &mut entry.state,
                        DownloadEvent::Failed { attempt, message: message.clone() },
                    );
                }
            }
            Some(result)
        } else {
            None
        };
        #[cfg(not(target_arch = "wasm32"))]
        let direct: Option<Result<String, String>> = None;
        crate::upload::bump_rev(pane, sid);
        (attempt, tag, stop, id, sender, wake, direct)
    };
    tx.instant();
    if let Some(result) = direct {
        match result {
            Ok(saved) => host.toast_succeed(
                opencode_i18n::t!("rune.files.download.done").to_owned(),
                opencode_i18n::t!("rune.files.download.browser", name = saved).to_owned(),
            ),
            Err(message) => host.toast_fail(
                opencode_i18n::t!("rune.files.download.failed").to_owned(),
                plain_error(&message),
            ),
        }
        return;
    }
    let job = DownloadJob {
        id,
        attempt,
        server,
        url,
        name: display_name,
        stop,
        tag,
        sender: sender.clone(),
        wake: wake.clone(),
    };
    let spawned = spawn_async("file-download", async move {
        execute_download(job).await;
    });
    if let Err(e) = spawned {
        opencode_kernel::diag_eprintln!("file download didn't start: {e}");
        sender
            .send(DownloadMsg::Done {
                id,
                attempt,
                result: Err(DownloadFailure::Io(format!("Download worker didn't start: {e}"))),
            })
            .ok();
        if let Some(w) = wake { w(); }
    }
}

async fn execute_download(job: DownloadJob) {
    let result = run_download(&job).await;
    job.sender.send(DownloadMsg::Done { id: job.id, attempt: job.attempt, result }).ok();
    if let Some(w) = &job.wake { w(); }
}

async fn run_download(job: &DownloadJob) -> Result<DownloadOutcome, DownloadFailure> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        let mut last: Option<Instant> = None;
        let mut progress = |sent: u64, total: Option<u64>| {
            if last.is_none_or(|t| t.elapsed() >= PROGRESS_EVERY) || total == Some(sent) {
                last = Some(Instant::now());
                job.sender.send(DownloadMsg::Progress { id: job.id, attempt: job.attempt, sent, total }).ok();
                if let Some(w) = &job.wake { w(); }
            }
            !job.stop.load(Ordering::Relaxed)
        };
        job.server.stream_download_to_file(&job.url, &job.name, MAX_DOWNLOAD_BYTES, &mut progress)
    }
    #[cfg(target_arch = "wasm32")]
    {
        let file = job
            .server
            .get_download_tagged(&job.tag, &job.url, MAX_DOWNLOAD_BYTES)
            .await?;
        if job.stop.load(Ordering::Relaxed) {
            return Err(DownloadFailure::Cancelled);
        }
        // Keep the server's sanitized MIME type: never let an active extension override it.
        // Browsers without a live user gesture for post-fetch downloads (Safari/iOS) may block
        // this Blob anchor for password-protected servers; credentials are never put in a URL.
        let mime = opencode_kit::client::safe_download_mime(&file.content_type);
        let saved = save_download_bytes(&job.name, &file.bytes, &mime).map_err(DownloadFailure::Io)?;
        Ok(DownloadOutcome { filename: saved.clone(), saved, content_type: mime })
    }
}

/// Applies worker progress/results on the UI thread and reports whether anything changed.
pub fn poll_downloads(host: &mut dyn FilesHost, tx: &mut Tx) -> bool {
    let mut msgs = Vec::new();
    while let Ok(msg) = host.files().downloads.rx.try_recv() {
        msgs.push(msg);
    }
    let mut changed = false;
    for msg in msgs {
        match msg {
            #[cfg(not(target_arch = "wasm32"))]
            DownloadMsg::Progress { id, attempt, sent, total } => {
                let pane = host.files_mut();
                if let Some(entry) = pane.downloads.entries.iter_mut().find(|e| e.id == id) {
                    let before = entry.state.clone();
                    let _ = step(&mut entry.state, DownloadEvent::Progress { attempt, sent, total });
                    if entry.state != before {
                        let sid = entry.key.session_id.clone();
                        crate::upload::bump_rev(pane, &sid);
                        changed = true;
                    }
                }
            }
            DownloadMsg::Done { id, attempt, result } => {
                changed |= apply_done(host, id, attempt, result);
            }
        }
    }
    let affected = host.files_mut().downloads.prune();
    if !affected.is_empty() {
        let pane = host.files_mut();
        for sid in affected {
            crate::upload::bump_rev(pane, &sid);
        }
        changed = true;
    }
    if changed {
        tx.instant();
    }
    changed
}

fn apply_done(
    host: &mut dyn FilesHost,
    id: u64,
    attempt: u64,
    result: Result<DownloadOutcome, DownloadFailure>,
) -> bool {
    let Some(idx) = host.files().downloads.entries.iter().position(|e| e.id == id) else {
        return false;
    };
    let (sid, name, server_base, directory, state_before) = {
        let entry = &host.files().downloads.entries[idx];
        (
            entry.key.session_id.clone(),
            entry.name.clone(),
            entry.key.server_base.clone(),
            entry.origin_directory.clone(),
            entry.state.clone(),
        )
    };
    // Cancelled while active: the row is in Cancelling (or already Idle); release the stop guard
    // without toasting and return to Idle once the worker acknowledges.
    if matches!(state_before, DownloadState::Idle | DownloadState::Cancelling { .. }) {
        let pane = host.files_mut();
        let entry = &mut pane.downloads.entries[idx];
        if entry.last_attempt != attempt {
            return false;
        }
        entry.stop = None;
        let _ = step(&mut entry.state, DownloadEvent::CancelAck { attempt });
        crate::upload::bump_rev(pane, &sid);
        return true;
    }
    if host.files().downloads.entries[idx].last_attempt != attempt {
        return false;
    }
    // A completion from a session/server/folder that is no longer live is dropped: no toast and
    // no stale row left on screen.
    if !binding_matches(host, &sid, &server_base, &directory) {
        let pane = host.files_mut();
        pane.downloads.entries.remove(idx);
        crate::upload::bump_rev(pane, &sid);
        return true;
    }
    let state_message = match &result {
        Ok(_) => String::new(),
        Err(DownloadFailure::Wire(err)) => err.to_string(),
        Err(DownloadFailure::Io(err)) => plain_error(err),
        Err(DownloadFailure::Cancelled) => opencode_i18n::t!("rune.files.download.cancelled").to_owned(),
    };
    {
        let pane = host.files_mut();
        let entry = &mut pane.downloads.entries[idx];
        entry.stop = None;
        let _ = match &result {
            Ok(outcome) => step(&mut entry.state, DownloadEvent::Done { attempt, saved: outcome.saved.clone() }),
            Err(DownloadFailure::Cancelled) => step(&mut entry.state, DownloadEvent::CancelAck { attempt }),
            Err(_) => step(&mut entry.state, DownloadEvent::Failed { attempt, message: state_message }),
        };
        crate::upload::bump_rev(pane, &sid);
    }
    match result {
        Ok(outcome) => {
            let what = opencode_i18n::t!("rune.files.download.done").to_owned();
            #[cfg(target_arch = "wasm32")]
            let detail = opencode_i18n::t!("rune.files.download.browser", name = outcome.filename).to_owned();
            #[cfg(not(target_arch = "wasm32"))]
            let detail = outcome.saved;
            host.toast_succeed(what, detail);
        }
        Err(DownloadFailure::Wire(err)) => {
            let title = opencode_i18n::t!("rune.files.download.failed").to_owned();
            let detail = if err.is_auth_or_redirect() {
                format!(
                    "{}: {}",
                    opencode_i18n::t!("rune.files.download.authRequired"),
                    host.format_wire_error(&name, &err)
                )
            } else {
                host.format_wire_error(&name, &err)
            };
            host.toast_fail(title, detail);
        }
        Err(DownloadFailure::Io(err)) => {
            host.toast_fail(
                opencode_i18n::t!("rune.files.download.failed").to_owned(),
                plain_error(&err),
            );
        }
        Err(DownloadFailure::Cancelled) => {}
    }
    true
}

/// Cancels one active download and aborts its in-flight request (stop flag natively, abort tag in
/// the browser), keeping the entry busy until the cancelled worker acknowledges.
pub fn cancel_download(host: &mut dyn FilesHost, sid: &str, id: u64, tx: &mut Tx) {
    let Some(idx) = host.files().downloads.entries.iter().position(|e| e.id == id) else { return };
    if host.files().downloads.entries[idx].key.session_id != sid {
        return;
    }
    let to_stop = {
        let pane = host.files_mut();
        let entry = &mut pane.downloads.entries[idx];
        let effect = step(&mut entry.state, DownloadEvent::Cancel);
        let to_stop = if effect == DownloadEffect::Abort {
            entry.stop.as_ref().map(|s| (Arc::clone(s), entry.tag.clone()))
        } else {
            None
        };
        crate::upload::bump_rev(pane, sid);
        to_stop
    };
    if let Some((stop, tag)) = to_stop {
        stop.store(true, Ordering::Relaxed);
        Server::abort_download(&tag);
    }
    tx.instant();
}

/// Dismisses settled download rows for `sid` from the compact strip.
pub fn dismiss_downloads(host: &mut dyn FilesHost, sid: &str, tx: &mut Tx) {
    let pane = host.files_mut();
    let before = pane.downloads.entries.len();
    pane.downloads.entries.retain(|entry| {
        entry.key.session_id != sid
            || !matches!(entry.state, DownloadState::Done { .. } | DownloadState::Failed { .. })
    });
    if pane.downloads.entries.len() != before {
        crate::upload::bump_rev(pane, sid);
        tx.instant();
    }
}

/// Error text as the app's toasts show it: drops OS error suffixes and names common transport
/// failures in plain words.
#[cold]
#[inline(never)]
pub(crate) fn plain_error(raw: &str) -> String {
    let e = raw.trim();
    let e = match e.rfind(" (os error ") {
        Some(i) if e.ends_with(')') => &e[..i],
        _ => e,
    };
    opencode_kit::plain_error::plain_error(e)
}
