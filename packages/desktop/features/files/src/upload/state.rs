//! Explicit lifecycle state machine for one queued workspace upload.

/// Explicit lifecycle state of one queued workspace upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadState {
    Queued,
    Reading { attempt: u64 },
    Uploading { attempt: u64, sent: u64, total: u64 },
    Done { path: String },
    Failed { message: String },
    Cancelled,
}

impl UploadState {
    pub(crate) fn is_pending(&self) -> bool {
        matches!(self, Self::Queued | Self::Reading { .. } | Self::Uploading { .. })
    }
}

/// Events delivered to one item's transition function.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadEvent {
    Start { attempt: u64 },
    Uploading { attempt: u64, total: u64 },
    Progress { attempt: u64, sent: u64, total: u64 },
    Done { attempt: u64, path: String },
    Failed { attempt: u64, message: String },
    Cancel,
    /// A worker that finished successfully after the user cancelled reconciles the terminal row.
    ReconcileDone { path: String },
}

/// What the queue runner must do after a transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadEffect {
    None,
    Spawn { attempt: u64 },
    Abort,
    Finished { path: String },
    Failed { message: String },
}

/// The single item transition function. Stale attempts and late events after a terminal state are
/// ignored; cancellation is terminal except for a late successful completion reconciled to Done.
pub fn step(state: &mut UploadState, event: UploadEvent) -> UploadEffect {
    match event {
        UploadEvent::Start { attempt } if *state == UploadState::Queued => {
            *state = UploadState::Reading { attempt };
            UploadEffect::Spawn { attempt }
        }
        UploadEvent::Uploading { attempt, total }
            if matches!(*state, UploadState::Reading { attempt: a } if a == attempt) =>
        {
            *state = UploadState::Uploading { attempt, sent: 0, total };
            UploadEffect::None
        }
        UploadEvent::Progress { attempt, sent, total }
            if matches!(*state, UploadState::Reading { attempt: a } | UploadState::Uploading { attempt: a, .. } if a == attempt) =>
        {
            *state = UploadState::Uploading { attempt, sent: sent.min(total), total };
            UploadEffect::None
        }
        UploadEvent::Done { attempt, path }
            if matches!(*state, UploadState::Reading { attempt: a } | UploadState::Uploading { attempt: a, .. } if a == attempt) =>
        {
            *state = UploadState::Done { path: path.clone() };
            UploadEffect::Finished { path }
        }
        UploadEvent::Failed { attempt, message }
            if matches!(*state, UploadState::Reading { attempt: a } | UploadState::Uploading { attempt: a, .. } if a == attempt) =>
        {
            *state = UploadState::Failed { message: message.clone() };
            UploadEffect::Failed { message }
        }
        UploadEvent::Cancel
            if matches!(
                *state,
                UploadState::Queued | UploadState::Reading { .. } | UploadState::Uploading { .. }
            ) =>
        {
            let abort = matches!(*state, UploadState::Reading { .. } | UploadState::Uploading { .. });
            *state = UploadState::Cancelled;
            if abort { UploadEffect::Abort } else { UploadEffect::None }
        }
        UploadEvent::ReconcileDone { path } if matches!(*state, UploadState::Cancelled) => {
            *state = UploadState::Done { path };
            UploadEffect::None
        }
        other => {
            let _ = other;
            UploadEffect::None
        }
    }
}

/// Why one upload failed (auth/SSO classified distinctly).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UploadFailure {
    Aborted,
    Unauthorized(u16),
    Redirected(u16),
    Other(String),
}

impl UploadFailure {
    pub(crate) fn message(&self, name: &str) -> String {
        match self {
            Self::Aborted => opencode_i18n::t!("rune.files.upload.cancelled").to_owned(),
            Self::Unauthorized(status) => format!(
                "{} (HTTP {status})",
                opencode_i18n::t!("rune.files.upload.authRequired")
            ),
            Self::Redirected(status) => format!(
                "{} (HTTP {status})",
                opencode_i18n::t!("rune.files.upload.signInRedirect")
            ),
            Self::Other(e) => format!("{name}: {}", crate::download::plain_error(e)),
        }
    }
}
