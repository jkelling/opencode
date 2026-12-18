//! Off-thread `FilesJob` execution and UI-thread `FilesReply` application.

use opencode_kit::client::Server;
use rune::Tx;

use crate::{FilesHost, FilesJob, FilesReply, code_paths};

/// Executes a [`FilesJob`] off the UI thread against the live [`Server`].
pub async fn execute_job(server: &Server, job: FilesJob) -> FilesReply {
    match job {
        FilesJob::CheckCodePath { session_id, server_base, doc_path, code, directory, target } => {
            let exists = code_paths::execute_check_code_path(server, &directory, &target).await;
            FilesReply::CodePathChecked { session_id, server_base, directory, doc_path, code, exists }
        }
        FilesJob::ResolveCodeLink { session_id, server_base, directory, path, code, lines } => {
            let target = code_paths::execute_resolve_code_link(server, &directory, &path).await;
            FilesReply::CodeLinkResolved { session_id, server_base, directory, code, lines, target }
        }
    }
}

/// Applies a completed [`FilesReply`] back onto `host` on the UI thread.
pub fn apply_reply(host: &mut dyn FilesHost, reply: FilesReply, tx: &mut Tx) {
    match reply {
        FilesReply::CodePathChecked { session_id, server_base, directory, doc_path, code, exists } => {
            code_paths::apply_code_path_checked(host, &session_id, &server_base, &directory, &doc_path, code, exists, tx);
        }
        FilesReply::CodeLinkResolved { session_id, server_base, directory, code, lines, target } => {
            code_paths::apply_code_link_resolved(host, &session_id, &server_base, &directory, &code, lines, target, tx);
        }
    }
}
