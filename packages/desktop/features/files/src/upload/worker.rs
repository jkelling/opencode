//! Background upload worker: preflights the target folder on the server, picks the final
//! collision-safe name, reads a `FileHandle` in bounded chunks (streaming native path handles,
//! bounded `read_range` chunks on browser/SAF handles), and posts progress/result messages.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::time::Duration;

use opencode_kit::client::{Server, UploadError};
use opencode_kit::wire_error::{WireError, WireKind};
use rune::time::Instant;
use rune::{FileHandle, Waker};

use super::UploadFailure;
use super::paths::{fold_name, unique_upload_name};

const PROGRESS_EVERY: Duration = Duration::from_millis(50);
/// Browser/SAF uploads stay within this bounded in-memory cap while reading chunks.
#[cfg(target_arch = "wasm32")]
const MAX_WASM_UPLOAD_BYTES: u64 = 64 << 20;
/// Native handles whose size is unknown (or unstreamable providers) are capped at the same bound.
#[cfg(not(target_arch = "wasm32"))]
const MAX_UNKNOWN_UPLOAD_BYTES: u64 = 64 << 20;
/// Chunk size for `FileHandle::read_range`: bounded to 1–4 MiB so peak memory stays small.
const READ_CHUNK_BYTES: usize = 2 << 20;

pub(super) enum WorkerMsg {
    Uploading { id: u64, attempt: u64, total: u64 },
    Progress { id: u64, attempt: u64, sent: u64, total: u64 },
    Done { id: u64, attempt: u64, target: Option<String>, result: Result<(), UploadFailure> },
}

/// Everything one upload attempt needs, bundled so the worker signature stays small.
pub(super) struct WorkerJob {
    pub server: Server,
    pub workspace_dir: String,
    pub target: String,
    pub name: String,
    pub handle: FileHandle,
    pub size: Option<u64>,
    pub stop: Arc<AtomicBool>,
    pub tag: String,
    pub sender: Sender<WorkerMsg>,
    pub wake: Option<Waker>,
    pub id: u64,
    pub attempt: u64,
    /// Folded basenames reserved by other pending uploads in the same target folder.
    pub reserved: Vec<String>,
}

impl WorkerJob {
    fn notify(&self, msg: WorkerMsg) {
        self.sender.send(msg).ok();
        if let Some(w) = &self.wake {
            w();
        }
    }

    fn progress(&self, sent: u64, total: u64) -> bool {
        self.notify(WorkerMsg::Progress { id: self.id, attempt: self.attempt, sent, total });
        !self.stop.load(Ordering::Relaxed)
    }
}

fn wire_to_upload_error(err: WireError) -> UploadError {
    match &err.kind {
        WireKind::Status { status: status @ (401 | 403), .. } => UploadError::Unauthorized(*status),
        WireKind::Redirected { status, .. } => UploadError::Redirected(*status),
        WireKind::NotOpenCode { status, what }
            if (200..300).contains(status) && what.to_ascii_lowercase().contains("text/html") =>
        {
            UploadError::Redirected(*status)
        }
        _ => UploadError::failed(err.to_string()),
    }
}

/// Runs one upload attempt and always posts exactly one terminal [`WorkerMsg::Done`], including
/// after cancellation before the first byte, read failures, preflight failures, and spawn errors.
pub(super) async fn execute_worker(job: WorkerJob) {
    let (id, attempt) = (job.id, job.attempt);
    let result = run_worker(&job).await;
    let (target, outcome) = match result {
        Ok(target) => (Some(target), Ok(())),
        Err(UploadError::Aborted) => (None, Err(UploadFailure::Aborted)),
        Err(UploadError::Unauthorized(status)) => (None, Err(UploadFailure::Unauthorized(status))),
        Err(UploadError::Redirected(status)) => (None, Err(UploadFailure::Redirected(status))),
        Err(UploadError::Failed(e)) => (None, Err(UploadFailure::Other(*e))),
    };
    job.notify(WorkerMsg::Done { id, attempt, target, result: outcome });
}

fn target_dir_of(target: &str) -> String {
    match target.rsplit_once('/') {
        Some((dir, _)) => dir.to_owned(),
        None => String::new(),
    }
}

async fn preflight_target(job: &WorkerJob) -> Result<String, UploadError> {
    let dir = target_dir_of(&job.target);
    opencode_kit::servers::fs::invalidate_dir(&job.server.base, &job.workspace_dir, &dir);
    let entries = opencode_kit::servers::fs::list_entries(&job.server, &job.workspace_dir, &dir)
        .await
        .map_err(wire_to_upload_error)?;
    let Some(entries) = entries else {
        return Err(UploadError::failed(opencode_i18n::t!("rune.files.upload.checkFolderFailed")));
    };
    let listed: HashSet<String> = entries
        .iter()
        .map(|(path, _)| fold_name(opencode_kit::path::basename(path)))
        .collect();
    let mut reserved: HashSet<String> = job.reserved.iter().map(|name| fold_name(name)).collect();
    let exists = |candidate: &str| listed.contains(&fold_name(candidate));
    let final_name = unique_upload_name(&job.name, &exists, &mut reserved);
    Ok(if dir.is_empty() { final_name } else { format!("{dir}/{final_name}") })
}

async fn run_worker(job: &WorkerJob) -> Result<String, UploadError> {
    if job.stop.load(Ordering::Relaxed) {
        return Err(UploadError::Aborted);
    }
    let target = preflight_target(job).await?;
    if job.stop.load(Ordering::Relaxed) {
        return Err(UploadError::Aborted);
    }
    upload_body(job, &target).await?;
    Ok(target)
}

fn too_large(browser: bool) -> UploadError {
    if browser {
        UploadError::failed(opencode_i18n::t!("rune.files.upload.tooLarge"))
    } else {
        UploadError::failed(opencode_i18n::t!("rune.files.upload.tooLargeNative"))
    }
}

async fn send_upload(
    job: &WorkerJob,
    target: &str,
    body: &mut (dyn std::io::Read + Send),
    total: u64,
) -> Result<(), UploadError> {
    job.notify(WorkerMsg::Uploading { id: job.id, attempt: job.attempt, total });
    let mut last: Option<Instant> = None;
    let mut sent = |n: u64| {
        if last.is_none_or(|t| t.elapsed() >= PROGRESS_EVERY) || n >= total {
            last = Some(Instant::now());
            job.progress(n, total)
        } else {
            !job.stop.load(Ordering::Relaxed)
        }
    };
    job.server
        .upload_workspace_tagged(&job.tag, &job.workspace_dir, target, body, total, &mut sent)
        .await
        .map(|_| ())
}

/// Wraps a streaming upload body so a known-size source that reaches EOF early fails clearly
/// instead of letting the request send truncated bytes under the declared Content-Length.
#[cfg(not(target_arch = "wasm32"))]
struct CheckedReader<'a> {
    inner: &'a mut (dyn std::io::Read + Send),
    remaining: u64,
    short: Arc<AtomicBool>,
}

#[cfg(not(target_arch = "wasm32"))]
impl std::io::Read for CheckedReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let max = usize::try_from(self.remaining).unwrap_or(usize::MAX).min(buf.len());
        match self.inner.read(&mut buf[..max]) {
            Ok(0) => {
                self.short.store(true, Ordering::Relaxed);
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "upload source ended before its known size",
                ))
            }
            Ok(n) => {
                self.remaining -= n as u64;
                Ok(n)
            }
            Err(e) => Err(e),
        }
    }
}

async fn upload_body(job: &WorkerJob, target: &str) -> Result<(), UploadError> {
    if job.stop.load(Ordering::Relaxed) {
        return Err(UploadError::Aborted);
    }
    let known_size = job.size.or_else(|| job.handle.size());
    #[cfg(not(target_arch = "wasm32"))]
    {
        if let Some(known_size) = known_size {
            match job.handle.reader() {
                Ok(mut reader) => {
                    let short = Arc::new(AtomicBool::new(false));
                    let mut checked = CheckedReader {
                        inner: &mut *reader,
                        remaining: known_size,
                        short: Arc::clone(&short),
                    };
                    let result = send_upload(job, target, &mut checked, known_size).await;
                    return if short.load(Ordering::Relaxed) {
                        Err(UploadError::failed(opencode_i18n::t!("rune.files.upload.fileChanged")))
                    } else {
                        result
                    };
                }
                Err(_) => {
                    let bytes = collect_chunks(job, Some(known_size), MAX_UNKNOWN_UPLOAD_BYTES, false).await?;
                    let total = bytes.len() as u64;
                    return send_upload(job, target, &mut bytes.as_slice(), total).await;
                }
            }
        }
        let bytes = collect_chunks(job, None, MAX_UNKNOWN_UPLOAD_BYTES, false).await?;
        let total = bytes.len() as u64;
        send_upload(job, target, &mut bytes.as_slice(), total).await
    }
    #[cfg(target_arch = "wasm32")]
    {
        if known_size.is_some_and(|n| n > MAX_WASM_UPLOAD_BYTES) {
            return Err(too_large(true));
        }
        let bytes = collect_chunks(job, known_size, MAX_WASM_UPLOAD_BYTES, true).await?;
        let total = bytes.len() as u64;
        let mut cursor = std::io::Cursor::new(bytes);
        send_upload(job, target, &mut cursor, total).await
    }
}

async fn collect_chunks(
    job: &WorkerJob,
    known: Option<u64>,
    cap: u64,
    browser: bool,
) -> Result<Vec<u8>, UploadError> {
    if known.is_some_and(|n| n > cap) {
        return Err(too_large(browser));
    }
    let mut bytes = Vec::new();
    let mut offset = 0u64;
    loop {
        if job.stop.load(Ordering::Relaxed) {
            return Err(UploadError::Aborted);
        }
        let remaining = cap.saturating_add(1).saturating_sub(offset);
        if remaining == 0 {
            return Err(too_large(browser));
        }
        let chunk_len = (READ_CHUNK_BYTES as u64).min(remaining) as usize;
        let chunk = job
            .handle
            .read_range(offset, chunk_len)
            .await
            .map_err(|e| UploadError::failed(e.to_string()))?;
        if job.stop.load(Ordering::Relaxed) {
            return Err(UploadError::Aborted);
        }
        if chunk.is_empty() {
            break;
        }
        offset = offset.saturating_add(chunk.len() as u64);
        if offset > cap {
            return Err(too_large(browser));
        }
        if known.is_some_and(|n| offset > n) {
            return Err(UploadError::failed(opencode_i18n::t!("rune.files.upload.fileChanged")));
        }
        bytes.extend_from_slice(&chunk);
    }
    if let Some(n) = known
        && offset != n
    {
        return Err(UploadError::failed(opencode_i18n::t!("rune.files.upload.fileChanged")));
    }
    Ok(bytes)
}
