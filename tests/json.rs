//! JSON record boundaries and SSE framing.
#![cfg(feature = "json")]
use durable_streams::{Append, Error, Format, Offset, Position, Producer, Stream};

#[test]
fn batch_is_one_retry_unit_with_multiple_positions() {
    let mut s = Stream::memory(Format::Json);
    let request = Append::data(br#"[1,[2,3],{"x":9007199254740993},null]"#)
        .by(Producer::new("ui", 0, 0).unwrap());
    assert_eq!(s.append(request).unwrap().tail.index(), 4);
    assert!(s.append(request).unwrap().duplicate);
    let first = s.read(Position::Start, 2).unwrap();
    assert_eq!(first.body(), b"[1,[2,3]]");
    let second = s.read(Position::After(first.next_offset()), 2).unwrap();
    assert_eq!(second.body(), br#"[{"x":9007199254740993},null]"#);
    assert_eq!(s.read(Position::Now, 1).unwrap().body(), b"[]");
}

#[test]
fn unsuccessful_appends_never_consume_a_sequence() {
    let mut s = Stream::memory(Format::Json);
    let p = Producer::new("agent", 0, 0).unwrap();
    for bad in [
        b"".as_slice(),
        b" [] ",
        b"[true,]",
        b"true false",
        b"[1",
        b"\xff",
        b" ",
    ] {
        assert!(s.append(Append::data(bad).by(p)).is_err());
        assert_eq!(s.head().unwrap().tail, Offset::ZERO);
    }
    assert!(!s.append(Append::data(b"true").by(p)).unwrap().duplicate);
}

#[test]
fn sse_delivers_data_before_its_checkpoint_and_emits_eof() {
    let mut s = Stream::memory(Format::Json);
    s.append(Append::data(b"{\r\n\"text\":\"line\\nline\"\n}"))
        .unwrap();
    let page = s.read(Position::Start, 1).unwrap();
    let bytes = page.json_sse("a\nb").unwrap();
    let body = String::from_utf8(bytes).unwrap();
    let frames: Vec<_> = body.split_terminator("\n\n").collect();
    assert_eq!(frames.len(), 2);
    let data = frames[0].strip_prefix("event: data\ndata: ").unwrap();
    assert!(!data.contains(['\r', '\n']));
    let parsed: serde_json::Value = serde_json::from_str(data).unwrap();
    assert_eq!(parsed[0]["text"], "line\nline");
    assert!(frames[1].contains(r#""streamCursor":"a\nb""#));
    assert!(frames[1].contains(&page.next_offset().to_string()));
    s.close().unwrap();
    let end = s
        .read(Position::Now, 1)
        .unwrap()
        .json_sse("unused")
        .unwrap();
    let body = String::from_utf8(end).unwrap();
    assert!(body.starts_with("event: control\n"));
    assert!(body.contains(r#""streamClosed":true"#));
    assert!(!body.contains("streamCursor"));
    let binary = Stream::memory(Format::Binary)
        .read(Position::Now, 1)
        .unwrap();
    assert!(matches!(binary.json_sse("x"), Err(Error::FormatMismatch)));
}
