//! Compact upload queue strips shown inside the Files tree/sidebar and narrow Files view.

use opencode_ui::palette::Pal;
use opencode_ui::style::UI_SMALL;
use rune::{El, Tx, col, icon, row, text};
use rune_theme_opencode::icons as ic;

use super::{UploadItem, UploadState, cancel_upload, dismiss_uploads, toggle_upload_strip};
use crate::FilesHost;

fn state_line(item: &UploadItem) -> String {
    match &item.state {
        UploadState::Queued => opencode_i18n::t!("rune.files.upload.queued").to_owned(),
        UploadState::Reading { .. } => opencode_i18n::t!("rune.files.upload.reading").to_owned(),
        UploadState::Uploading { sent, total, .. } => {
            let percent = (*sent).saturating_mul(100) / (*total).max(1);
            opencode_i18n::t!("rune.files.upload.uploading", percent = percent).to_owned()
        }
        UploadState::Done { .. } => opencode_i18n::t!("rune.files.upload.done").to_owned(),
        UploadState::Failed { message } => message.clone(),
        UploadState::Cancelled => opencode_i18n::t!("rune.files.upload.cancelled").to_owned(),
    }
}

fn item_row<H: FilesHost + 'static>(p: &Pal, sid: &str, item: &UploadItem) -> El {
    let pending = item.state.is_pending();
    let detail = match &item.state {
        UploadState::Failed { message } => Some(message.clone()),
        _ => None,
    };
    let line = state_line(item);
    let mut r = row()
        .key(format!("files-upload-{}", item.id))
        .w_full()
        .h(32.0)
        .gap(6.0)
        .center_y()
        .child(icon(&ic::CLOUD_UPLOAD, 14.0).color(p.icon_muted))
        .child(
            text(item.target.clone())
                .font(UI_SMALL)
                .color(p.text)
                .grow(1.0)
                .shrink()
                .min_w(0.0)
                .truncate(),
        )
        .child(
            text(line.clone())
                .font(UI_SMALL)
                .color(if detail.is_some() { p.danger } else { p.muted })
                .shrink()
                .min_w(0.0)
                .max_w(104.0)
                .truncate(),
        );
    if let Some(message) = detail {
        r = r.help(message);
    } else if matches!(item.state, UploadState::Done { .. } | UploadState::Cancelled) {
        r = r.help_when_truncated(line);
    }
    if pending {
        let (sid, id) = (sid.to_owned(), item.id);
        r = r.child(
            row()
                .key("files-upload-cancel")
                .role("button")
                .label_static(opencode_i18n::t!("rune.files.upload.cancel"))
                .size(44.0, 44.0)
                .my(-6.0)
                .center()
                .radius(4.0)
                .hover(p.hover)
                .hit()
                .on_press(move |s: &mut H, tx: &mut Tx| cancel_upload(s, &sid, id, tx))
                .child(icon(&ic::XMARK_SMALL, 14.0).color(p.icon_muted)),
        );
    }
    r
}

/// One compact strip of queued/active/settled uploads for `sid` in the wide sidebar.
pub fn view_strip<H: FilesHost + 'static>(s: &H, p: &Pal, sid: &str) -> Option<El> {
    let uploads = &s.files().uploads;
    if !uploads.has_items_for(sid) {
        return None;
    }
    let all: Vec<&UploadItem> = uploads.items_for(sid).collect();
    let mut items: Vec<&UploadItem> = all.iter().copied().filter(|i| i.state.is_pending()).take(4).collect();
    let settled: Vec<&UploadItem> = all.iter().copied().filter(|i| !i.state.is_pending()).collect();
    let settled_skip = settled.len().saturating_sub(4);
    items.extend_from_slice(&settled[settled_skip..]);
    let rows = strip_rows::<H>(p, sid, &items, !settled.is_empty());
    Some(strip_shell(p, rows))
}

/// Narrow-width compact strip: collapsed shows the active upload and a summary; expanding shows
/// a bounded list (up to 8 rows) with clear controls, so a large queue never fills the viewport.
pub fn view_strip_narrow<H: FilesHost + 'static>(s: &H, p: &Pal, sid: &str) -> Option<El> {
    let uploads = &s.files().uploads;
    if !uploads.has_items_for(sid) {
        return None;
    }
    let expanded = uploads.narrow_expanded();
    let all: Vec<&UploadItem> = uploads.items_for(sid).collect();
    let pending: Vec<&UploadItem> = all.iter().copied().filter(|i| i.state.is_pending()).collect();
    let settled: Vec<&UploadItem> = all.iter().copied().filter(|i| !i.state.is_pending()).collect();
    let has_settled = !settled.is_empty();
    let mut head = row()
        .key("files-upload-strip-head")
        .w_full()
        .h(32.0)
        .center_y()
        .gap(6.0)
        .child(
            text(opencode_i18n::t!("rune.files.upload.summary", active = pending.len(), total = all.len())
                .to_owned())
            .font(UI_SMALL)
            .color(p.muted)
            .grow(1.0)
            .shrink()
            .min_w(0.0)
            .truncate(),
        );
    let toggle_sid = sid.to_owned();
    head = head.child(
        row()
            .key("files-upload-toggle")
            .role("button")
            .label_static(if expanded {
                opencode_i18n::t!("rune.files.upload.collapse")
            } else {
                opencode_i18n::t!("rune.files.upload.expand")
            })
            .size(44.0, 44.0)
            .my(-6.0)
            .center()
            .radius(4.0)
            .hover(p.hover)
            .hit()
            .on_press(move |s: &mut H, tx: &mut Tx| toggle_upload_strip(s, &toggle_sid, tx))
            .child(icon(&ic::CHEVRON_DOWN, 14.0).icon_rotation(if expanded { std::f32::consts::PI } else { 0.0 }).color(p.icon_muted)),
    );
    if expanded && has_settled {
        let dsid = sid.to_owned();
        head = head.child(
            row()
                .key("files-upload-dismiss")
                .role("button")
                .label_static(opencode_i18n::t!("rune.files.upload.dismiss"))
                .size(44.0, 44.0)
                .my(-6.0)
                .center()
                .radius(4.0)
                .hover(p.hover)
                .hit()
                .on_press(move |s: &mut H, tx: &mut Tx| dismiss_uploads(s, &dsid, tx))
                .child(icon(&ic::XMARK_SMALL, 14.0).color(p.muted)),
        );
    }
    let mut items: Vec<&UploadItem> = if expanded {
        let mut v: Vec<&UploadItem> = pending.iter().copied().take(4).collect();
        let skip = settled.len().saturating_sub(4);
        v.extend_from_slice(&settled[skip..]);
        v
    } else {
        pending.iter().copied().take(1).collect()
    };
    items.truncate(8);
    let mut body = Vec::with_capacity(items.len());
    for item in items {
        body.push(item_row::<H>(p, sid, item));
    }
    let mut rows = vec![head];
    rows.extend(body);
    Some(strip_shell(p, rows))
}

fn strip_rows<H: FilesHost + 'static>(
    p: &Pal,
    sid: &str,
    items: &[&UploadItem],
    has_settled: bool,
) -> Vec<El> {
    let mut rows = Vec::with_capacity(items.len() + 1);
    let mut head = row()
        .key("files-upload-strip-head")
        .w_full()
        .h(32.0)
        .center_y()
        .child(
            text(opencode_i18n::t!("rune.files.upload.title"))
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
                .key("files-upload-dismiss")
                .role("button")
                .label_static(opencode_i18n::t!("rune.files.upload.dismiss"))
                .h(44.0)
                .my(-6.0)
                .px(8.0)
                .center()
                .radius(4.0)
                .hover(p.hover)
                .hit()
                .on_press(move |s: &mut H, tx: &mut Tx| dismiss_uploads(s, &sid, tx))
                .child(text(opencode_i18n::t!("rune.files.upload.dismiss")).font(UI_SMALL).color(p.muted)),
        );
    }
    rows.push(head);
    for item in items {
        rows.push(item_row::<H>(p, sid, item));
    }
    rows
}

fn strip_shell(p: &Pal, rows: Vec<El>) -> El {
    col()
        .key("files-upload-strip")
        .role("status")
        .w_full()
        .px(8.0)
        .pt(4.0)
        .pb(4.0)
        .gap(2.0)
        .fill(p.layer1)
        .children(rows)
}
