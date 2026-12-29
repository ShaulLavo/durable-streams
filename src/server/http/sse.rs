use super::{Failure, Page, Result};
use alloc::{format, vec::Vec};
use base64::{Engine, engine::general_purpose::STANDARD};

pub(super) fn binary(mime: &str) -> bool {
    mime != "application/json" && !mime.starts_with("text/")
}

fn line(out: &mut Vec<u8>, row: &[u8]) {
    out.extend_from_slice(b"data:");
    if row.first() == Some(&b' ') {
        out.push(b' ');
    }
    out.extend_from_slice(row);
    out.push(b'\n');
}

// Split CR, LF and CRLF without allowing payload lines to become event fields.
fn text(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        i += 1;
        if !matches!(c, b'\r' | b'\n') {
            continue;
        }
        line(out, &bytes[start..i - 1]);
        if c == b'\r' && bytes.get(i) == Some(&b'\n') {
            i += 1;
        }
        start = i;
    }
    line(out, &bytes[start..]);
}

pub(super) fn events(page: &Page, cursor: u64) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if !page.data.records().is_empty() {
        out.extend_from_slice(b"event: data\n");
        let body = page.data.body();
        if binary(&page.mime) {
            line(&mut out, STANDARD.encode(body).as_bytes());
        } else {
            text(&mut out, &body);
        }
        out.push(b'\n');
    }
    let next = page.data.next_offset();
    let mut checkpoint = format!("event: control\ndata:{{\"streamNextOffset\":\"{next}\"");
    if page.data.up_to_date() {
        checkpoint.push_str(",\"upToDate\":true");
    }
    if page.data.closed() {
        checkpoint.push_str(",\"streamClosed\":true");
    } else {
        use core::fmt::Write;
        write!(&mut checkpoint, ",\"streamCursor\":\"{cursor}\"")
            .map_err(|_| Failure::Store(crate::Error::Inconsistent))?;
    }
    checkpoint.push_str("}\n\n");
    out.extend_from_slice(checkpoint.as_bytes());
    Ok(out)
}
