//! Compact download progress/settled strip shared by the narrow file view and wide file area.

use opencode_ui::palette::Pal;
use opencode_ui::style::UI_SMALL;
use rune::{El, Tx, col, icon, row, text};
use rune_theme_opencode::icons as ic;

use super::{DownloadEntry, DownloadState, cancel_download, dismiss_downloads};
use crate::FilesHost;

fn state_line(entry: &DownloadEntry) -> String {
    match &entry.state {
        DownloadState::Idle => String::new(),
        DownloadState::Downloading { sent, total, .. } => match total {
            Some(total) if *total > 0 => {
                let percent = (*sent).saturating_mul(100) / *total;
                opencode_i18n::t!("rune.files.download.downloading", percent = percent).to_owned()
            }
            _ => opencode_i18n::t!("rune.files.download.downloadingUnknown").to_owned(),
        },
        DownloadState::Cancelling { .. } => opencode_i18n::t!("rune.files.download.cancelling").to_owned(),
        DownloadState::Done { .. } => opencode_i18n::t!("rune.files.download.done").to_owned(),
        DownloadState::Failed { .. } => opencode_i18n::t!("rune.files.download.failed").to_owned(),
    }
}

/// One compact strip of active/settled downloads for `sid`, with progress and cancel controls.
pub fn view_strip<H: FilesHost + 'static>(s: &H, p: &Pal, sid: &str) -> Option<El> {
    let downloads = &s.files().downloads;
    if !downloads.has_items_for(sid) {
        return None;
    }
    let all: Vec<&DownloadEntry> = downloads.items_for(sid).collect();
    let mut items: Vec<&DownloadEntry> = all
        .iter()
        .copied()
        .filter(|e| e.is_pending())
        .take(3)
        .collect();
    let settled: Vec<&DownloadEntry> = all
        .iter()
        .copied()
        .filter(|e| !e.is_pending())
        .collect();
    let skip = settled.len().saturating_sub(2);
    items.extend_from_slice(&settled[skip..]);
    let has_settled = !settled.is_empty();
    let mut rows = Vec::with_capacity(items.len() + 1);
    let mut head = row()
        .key("files-download-strip-head")
        .w_full()
        .h(32.0)
        .center_y()
        .child(
            text(opencode_i18n::t!("rune.files.download.stripTitle"))
                .font(UI_SMALL)
                .color(p.muted)
                .grow(1.0)
                .shrink()
                .min_w(0.0)
                .truncate(),
        );
    if has_settled {
        let sid = sid.to_owned();
        head = head.child(
            row()
                .key("files-download-dismiss")
                .role("button")
                .label_static(opencode_i18n::t!("rune.files.download.dismiss"))
                .size(44.0, 44.0)
                .my(-6.0)
                .center()
                .radius(4.0)
                .hover(p.hover)
                .hit()
                .on_press(move |s: &mut H, tx: &mut Tx| dismiss_downloads(s, &sid, tx))
                .child(icon(&ic::XMARK_SMALL, 14.0).color(p.muted)),
        );
    }
    rows.push(head);
    for entry in items {
        let downloading = entry.is_downloading();
        let cancelling = matches!(entry.state, DownloadState::Cancelling { .. });
        let mut r = row()
            .key(format!("files-download-{}", entry.id))
            .w_full()
            .h(32.0)
            .gap(6.0)
            .center_y()
            .child(icon(&ic::DOWNLOAD, 14.0).color(p.icon_muted))
            .child(
                text(entry.name.clone())
                    .font(UI_SMALL)
                    .color(p.text)
                    .grow(1.0)
                    .shrink()
                    .min_w(0.0)
                    .truncate(),
            )
            .child(
                text(state_line(entry))
                    .font(UI_SMALL)
                    .color(if matches!(entry.state, DownloadState::Failed { .. }) { p.danger } else { p.muted })
                    .shrink()
                    .min_w(0.0)
                    .max_w(if cancelling { 132.0 } else { 116.0 })
                    .truncate(),
            );
        if downloading {
            let (sid, id) = (sid.to_owned(), entry.id);
            r = r.child(
                row()
                    .key("files-download-cancel")
                    .role("button")
                    .label_static(opencode_i18n::t!("rune.files.download.cancel"))
                    .size(44.0, 44.0)
                    .my(-6.0)
                    .center()
                    .radius(4.0)
                    .hover(p.hover)
                    .hit()
                    .on_press(move |s: &mut H, tx: &mut Tx| cancel_download(s, &sid, id, tx))
                    .child(icon(&ic::XMARK_SMALL, 14.0).color(p.icon_muted)),
            );
        }
        rows.push(r);
    }
    Some(
        col()
            .key("files-download-strip")
            .role("status")
            .w_full()
            .px(8.0)
            .pt(4.0)
            .pb(4.0)
            .gap(2.0)
            .fill(p.layer1)
            .children(rows),
    )
}
