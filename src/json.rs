use crate::records::Records;
use crate::{Error, Format, Page};
use alloc::{string::ToString, vec::Vec};
use serde_json::value::RawValue;

/// Keep numeric precision, whitespace inside records, and key order.
pub(super) fn records(input: &[u8]) -> Result<Records<'_>, Error> {
    let first = input.iter().find(|b| !b.is_ascii_whitespace());
    if first != Some(&b'[') {
        let row: &RawValue = serde_json::from_slice(input).map_err(Error::Json)?;
        return Ok(Records::One(row.get().as_bytes()));
    }
    let rows: Vec<&RawValue> = serde_json::from_slice(input).map_err(Error::Json)?;
    if rows.is_empty() {
        return Err(Error::EmptyBatch);
    }
    Ok(Records::Batch(
        rows.into_iter().map(|row| row.get().as_bytes()).collect(),
    ))
}

pub(super) fn array(rows: &[Vec<u8>]) -> Vec<u8> {
    let bytes: usize = rows.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(bytes + rows.len().max(1) + 1);
    out.push(b'[');
    for (i, row) in rows.iter().enumerate() {
        if i != 0 {
            out.push(b',');
        }
        out.extend(row);
    }
    out.push(b']');
    out
}

impl Page {
    /// Encode JSON data and the following SSE control frame together.
    /// Pass a live-mode cursor from the host, distinct from the replay offset.
    /// Binary streams require a separate encoding.
    pub fn json_sse(&self, cursor: &str) -> Result<Vec<u8>, Error> {
        if self.format != Format::Json {
            return Err(Error::FormatMismatch);
        }
        let mut out = Vec::new();
        if !self.records().is_empty() {
            out.extend_from_slice(b"event: data\ndata: ");
            // Unescaped CR and LF in valid JSON can only be whitespace.
            out.extend(self.body().into_iter().map(single_line));
            out.extend_from_slice(b"\n\n");
        }
        let mut control = serde_json::json!({"streamNextOffset": self.next_offset().to_string()});
        if self.up_to_date() {
            control["upToDate"] = true.into();
        }
        if self.closed() {
            control["streamClosed"] = true.into();
        } else {
            control["streamCursor"] = cursor.into();
        }
        out.extend_from_slice(b"event: control\ndata: ");
        out.extend(serde_json::to_vec(&control).map_err(Error::Json)?);
        out.extend_from_slice(b"\n\n");
        Ok(out)
    }
}

fn single_line(byte: u8) -> u8 {
    if matches!(byte, b'\r' | b'\n') {
        b' '
    } else {
        byte
    }
}
