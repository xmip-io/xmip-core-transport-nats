//! The NATS protocol on the wire: one line, written CRLF-terminated and read
//! to its CRLF or bare LF as the server reads it, and a payload after PUB and
//! MSG whose length the line already said.
//!
//! Text, deliberately: the protocol is meant to be read by a person with
//! `telnet`, and this file keeps it that way. The JSON that INFO and CONNECT
//! carry is passed through as text; nothing here reads it.
//!
//! HPUB, a PUB with headers (NATS 2.2), is written and read since
//! 2026-10-04, for the one header Xmip sends: `JetStream`'s `Nats-Msg-Id`.
//! Its header block is `NATS/1.0`, then `Name: value` lines, then a blank
//! line, and its two lengths are the block's and the block's and payload's.

use std::borrow::Cow;
use std::fmt;
use std::io::{self, BufRead, Write};

use net::ceiling;
use transport::error::{Result, classify, protocol_error};

/// One protocol line, either direction. Its words and payload are borrowed
/// where it is written, so a Message is never copied to be sent, and owned
/// where it was read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Line<'a> {
    /// Server to client, first thing.
    Info(Cow<'a, str>),
    /// Client to server, in answer to INFO.
    Connect(Cow<'a, str>),
    Pub {
        subject: Cow<'a, str>,
        reply: Option<Cow<'a, str>>,
        payload: Cow<'a, [u8]>,
    },
    /// A PUB with headers, each a name and its value, in order.
    HPub {
        subject: Cow<'a, str>,
        reply: Option<Cow<'a, str>>,
        headers: Vec<Header<'a>>,
        payload: Cow<'a, [u8]>,
    },
    Sub {
        subject: Cow<'a, str>,
        queue: Option<Cow<'a, str>>,
        sid: Cow<'a, str>,
    },
    Unsub {
        sid: Cow<'a, str>,
    },
    Msg {
        subject: Cow<'a, str>,
        sid: Cow<'a, str>,
        reply: Option<Cow<'a, str>>,
        payload: Cow<'a, [u8]>,
    },
    /// A MSG with headers (NATS 2.2): what a subscriber is delivered of a
    /// message published with them, each a name and its value, in order.
    HMsg {
        subject: Cow<'a, str>,
        sid: Cow<'a, str>,
        reply: Option<Cow<'a, str>>,
        headers: Vec<Header<'a>>,
        payload: Cow<'a, [u8]>,
    },
    Ping,
    Pong,
    Ok,
    Err(Cow<'a, str>),
}

/// One header an HPUB or an HMSG carries: its name and its value.
pub type Header<'a> = (Cow<'a, str>, Cow<'a, str>);

/// A word read off the wire, owned since the line it came from is not kept.
fn owned(word: &str) -> Cow<'static, str> {
    Cow::Owned(word.to_owned())
}

/// An optional word on a line and the space after it, or nothing.
struct Word<'w>(Option<&'w str>);

impl fmt::Display for Word<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.map_or(Ok(()), |word| write!(f, "{word} "))
    }
}

/// `line` as bytes on the wire, written to `out`: its line, and the header
/// block and payload after it where it carries them.
fn encode(out: &mut impl Write, line: &Line<'_>) -> io::Result<()> {
    match line {
        Line::Info(json) => write!(out, "INFO {json}\r\n"),
        Line::Connect(json) => write!(out, "CONNECT {json}\r\n"),
        Line::Pub {
            subject,
            reply,
            payload,
        } => {
            let reply = Word(reply.as_deref());
            write!(out, "PUB {subject} {reply}{}\r\n", payload.len())?;
            carried(out, &[], payload)
        }
        Line::HPub {
            subject,
            reply,
            headers,
            payload,
        } => {
            let block = header_block(headers);
            let reply = Word(reply.as_deref());
            let (length, total) = lengths(&block, payload);
            write!(out, "HPUB {subject} {reply}{length} {total}\r\n")?;
            carried(out, &block, payload)
        }
        Line::Sub {
            subject,
            queue,
            sid,
        } => write!(out, "SUB {subject} {}{sid}\r\n", Word(queue.as_deref())),
        Line::Unsub { sid } => write!(out, "UNSUB {sid}\r\n"),
        Line::Msg {
            subject,
            sid,
            reply,
            payload,
        } => {
            let reply = Word(reply.as_deref());
            write!(out, "MSG {subject} {sid} {reply}{}\r\n", payload.len())?;
            carried(out, &[], payload)
        }
        Line::HMsg {
            subject,
            sid,
            reply,
            headers,
            payload,
        } => {
            let block = header_block(headers);
            let reply = Word(reply.as_deref());
            let (length, total) = lengths(&block, payload);
            write!(out, "HMSG {subject} {sid} {reply}{length} {total}\r\n")?;
            carried(out, &block, payload)
        }
        Line::Ping => out.write_all(b"PING\r\n"),
        Line::Pong => out.write_all(b"PONG\r\n"),
        Line::Ok => out.write_all(b"+OK\r\n"),
        Line::Err(message) => write!(out, "-ERR '{message}'\r\n"),
    }
}

/// The two lengths an HPUB or an HMSG says: its header block's, and the
/// block's and payload's together. Both are held in memory, each at most
/// `isize::MAX`, so their sum is exact and never saturates.
const fn lengths(block: &[u8], payload: &[u8]) -> (usize, usize) {
    (block.len(), block.len().saturating_add(payload.len()))
}

/// What follows a line that carries a payload: the header block, if any,
/// the payload, and the CRLF that ends it.
fn carried(out: &mut impl Write, block: &[u8], payload: &[u8]) -> io::Result<()> {
    out.write_all(block)?;
    out.write_all(payload)?;
    out.write_all(b"\r\n")
}

/// Write `line` to `writer` in one write and flush it: the one way a client
/// and a session put a line on the wire.
///
/// # Errors
/// Where the peer went away.
pub fn write(writer: &mut impl Write, line: &Line<'_>) -> Result<()> {
    let mut out = Vec::new();
    encode(&mut out, line)
        .and_then(|()| writer.write_all(&out))
        .map_err(|e| classify("writing a protocol line", &e))?;
    writer
        .flush()
        .map_err(|e| classify("flushing a protocol line", &e))
}

/// Read one line and its payload, or `None` when the peer closed between
/// lines.
///
/// # Errors
/// A connection that closes mid-line, a line over `net::read::MAX_LINE` or
/// not UTF-8, a line that is not NATS, a length over `net::MAX_BODY`, or a
/// payload shorter than its length.
pub fn read(reader: &mut impl BufRead) -> Result<Option<Line<'static>>> {
    let Some(text) = net::read::line(reader)? else {
        return Ok(None);
    };
    let (verb, rest) = text.split_once(' ').unwrap_or((text.as_str(), ""));
    let line = match verb.to_ascii_uppercase().as_str() {
        "INFO" => Line::Info(owned(rest.trim())),
        "CONNECT" => Line::Connect(owned(rest.trim())),
        "PUB" => {
            let words: Vec<&str> = rest.split_whitespace().collect();
            let (subject, reply, length) = match words.as_slice() {
                [subject, length] => (*subject, None, *length),
                [subject, reply, length] => (*subject, Some(owned(reply)), *length),
                _ => return Err(protocol_error("a PUB that is not subject [reply] length")),
            };
            Line::Pub {
                subject: owned(subject),
                reply,
                payload: Cow::Owned(payload(reader, length)?),
            }
        }
        "HPUB" => {
            let words: Vec<&str> = rest.split_whitespace().collect();
            let (subject, reply, block, total) = match words.as_slice() {
                [subject, block, total] => (*subject, None, *block, *total),
                [subject, reply, block, total] => (*subject, Some(owned(reply)), *block, *total),
                _ => {
                    return Err(protocol_error(
                        "an HPUB that is not subject [reply] header-length length",
                    ));
                }
            };
            let (headers, payload) = headed(reader, block, total)?;
            Line::HPub {
                subject: owned(subject),
                reply,
                headers,
                payload: Cow::Owned(payload),
            }
        }
        "SUB" => {
            let words: Vec<&str> = rest.split_whitespace().collect();
            let (subject, queue, sid) = match words.as_slice() {
                [subject, sid] => (*subject, None, *sid),
                [subject, queue, sid] => (*subject, Some(owned(queue)), *sid),
                _ => return Err(protocol_error("a SUB that is not subject [queue] sid")),
            };
            Line::Sub {
                subject: owned(subject),
                queue,
                sid: owned(sid),
            }
        }
        "UNSUB" => Line::Unsub {
            sid: owned(rest.split_whitespace().next().unwrap_or_default()),
        },
        "MSG" => {
            let words: Vec<&str> = rest.split_whitespace().collect();
            let (subject, sid, reply, length) = match words.as_slice() {
                [subject, sid, length] => (*subject, *sid, None, *length),
                [subject, sid, reply, length] => (*subject, *sid, Some(owned(reply)), *length),
                _ => {
                    return Err(protocol_error(
                        "a MSG that is not subject sid [reply] length",
                    ));
                }
            };
            Line::Msg {
                subject: owned(subject),
                sid: owned(sid),
                reply,
                payload: Cow::Owned(payload(reader, length)?),
            }
        }
        "HMSG" => hmsg(reader, rest)?,
        "PING" => Line::Ping,
        "PONG" => Line::Pong,
        "+OK" => Line::Ok,
        "-ERR" => Line::Err(owned(rest.trim().trim_matches('\''))),
        other => return Err(protocol_error(format!("{other:?} is not a NATS verb"))),
    };
    Ok(Some(line))
}

/// An HMSG's line after its verb, `rest`, and what follows it on `reader`.
fn hmsg(reader: &mut impl BufRead, rest: &str) -> Result<Line<'static>> {
    let words: Vec<&str> = rest.split_whitespace().collect();
    let (subject, sid, reply, block, total) = match words.as_slice() {
        [subject, sid, block, total] => (*subject, *sid, None, *block, *total),
        [subject, sid, reply, block, total] => (*subject, *sid, Some(owned(reply)), *block, *total),
        _ => {
            return Err(protocol_error(
                "an HMSG that is not subject sid [reply] header-length length",
            ));
        }
    };
    let (headers, payload) = headed(reader, block, total)?;
    Ok(Line::HMsg {
        subject: owned(subject),
        sid: owned(sid),
        reply,
        headers,
        payload: Cow::Owned(payload),
    })
}

/// Headers, each a name and its value in order, and the payload after them.
type Headed = (Vec<Header<'static>>, Vec<u8>);

/// The headers and the payload an HPUB or an HMSG carries: `total` bytes,
/// the first `block` of them the header block.
fn headed(reader: &mut impl BufRead, block: &str, total: &str) -> Result<Headed> {
    let mut payload = payload(reader, total)?;
    let (head, length) = block
        .parse::<usize>()
        .ok()
        .and_then(|length| Some((payload.get(..length)?, length)))
        .ok_or_else(|| protocol_error(format!("{block:?} is not a header length")))?;
    let headers = headers_of(head)?;
    payload.drain(..length);
    Ok((headers, payload))
}

/// The header block HPUB carries: `NATS/1.0`, each header on a line of its
/// own, and the blank line that ends them.
fn header_block(headers: &[Header<'_>]) -> Vec<u8> {
    let mut block = String::from("NATS/1.0\r\n");
    for (name, value) in headers {
        block.push_str(name);
        block.push_str(": ");
        block.push_str(value);
        block.push_str("\r\n");
    }
    block.push_str("\r\n");
    block.into_bytes()
}

/// The headers a header block carries, in order.
fn headers_of(block: &[u8]) -> Result<Vec<Header<'static>>> {
    let text = str::from_utf8(block)
        .map_err(|e| protocol_error(format!("a header block that is not UTF-8: {e}")))?;
    let mut lines = text.split("\r\n");
    if !lines
        .next()
        .is_some_and(|first| first.starts_with("NATS/1.0"))
    {
        return Err(protocol_error("a header block that does not open NATS/1.0"));
    }
    lines
        .take_while(|line| !line.is_empty())
        .map(|line| {
            line.split_once(':')
                .map(|(name, value)| (owned(name.trim()), owned(value.trim())))
                .ok_or_else(|| protocol_error(format!("{line:?} is not a header")))
        })
        .collect()
}

fn payload(reader: &mut impl BufRead, length: &str) -> Result<Vec<u8>> {
    let length: usize = length
        .parse()
        .map_err(|e| protocol_error(format!("{length:?} is not a payload length: {e}")))?;
    ceiling::within(length, net::MAX_BODY, "Xmip reads in one payload")?;
    // Held as it arrives, never to the length claimed before it.
    let bytes = net::read::exact(reader, length, "a payload")?;
    let mut end = [0u8; 2];
    reader
        .read_exact(&mut end)
        .map_err(|e| classify("reading the CRLF after a payload", &e))?;
    if end != *b"\r\n" {
        return Err(protocol_error("a payload not followed by CRLF"));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    fn round_trip(line: &Line<'_>) {
        let bytes = written(line);
        let back = read(&mut bytes.as_slice()).expect("read").expect("one");
        assert_eq!(&back, line);
    }

    /// `line` as [`write`] puts it on the wire.
    fn written(line: &Line<'_>) -> Vec<u8> {
        let mut bytes = Vec::new();
        write(&mut bytes, line).expect("written");
        bytes
    }

    #[test]
    fn every_line_round_trips() {
        round_trip(&Line::Info(r#"{"server_id":"x"}"#.into()));
        round_trip(&Line::Connect(r#"{"verbose":false}"#.into()));
        round_trip(&Line::Pub {
            subject: "orders.new".into(),
            reply: None,
            payload: Cow::Borrowed(b"hello\r\nworld"),
        });
        round_trip(&Line::Pub {
            subject: "orders.new".into(),
            reply: Some("_INBOX.1".into()),
            payload: Cow::Borrowed(&[]),
        });
        round_trip(&Line::HPub {
            subject: "orders.new".into(),
            reply: Some("_INBOX.1".into()),
            headers: vec![("Nats-Msg-Id".into(), "0b6f5a52".into())],
            payload: Cow::Borrowed(b"hello\r\nworld"),
        });
        round_trip(&Line::HPub {
            subject: "orders.new".into(),
            reply: None,
            headers: Vec::new(),
            payload: Cow::Borrowed(&[]),
        });
        round_trip(&Line::Sub {
            subject: "orders.*".into(),
            queue: Some("workers".into()),
            sid: "1".into(),
        });
        round_trip(&Line::Sub {
            subject: ">".into(),
            queue: None,
            sid: "2".into(),
        });
        round_trip(&Line::Unsub { sid: "2".into() });
        round_trip(&Line::Msg {
            subject: "orders.new".into(),
            sid: "1".into(),
            reply: Some("_INBOX.1".into()),
            payload: Cow::Borrowed(&[0, 1, 255]),
        });
        round_trip(&Line::Msg {
            subject: "orders.new".into(),
            sid: "1".into(),
            reply: None,
            payload: Cow::Borrowed(b"x"),
        });
        round_trip(&Line::Ping);
        round_trip(&Line::Pong);
        round_trip(&Line::Ok);
        round_trip(&Line::Err("Unknown Protocol Operation".into()));
    }

    #[test]
    fn what_is_not_nats_is_refused() {
        assert_matches!(read(&mut &b""[..]), Ok(None));
        assert_eq!(
            read(&mut &b"PING\n"[..]).expect("bare LF"),
            Some(Line::Ping),
            "a bare LF ends a line, as the NATS server itself reads it"
        );
        let claimed = read(&mut &b"PUB a 18446744073709551615\r\n"[..]);
        assert!(claimed.expect_err("claimed").message.contains("over the"));
        assert_matches!(read(&mut &b"PUB a 5\r\nhel\r\n"[..]), Err(_), "short");
        assert_matches!(read(&mut &b"PUB a x\r\n"[..]), Err(_), "length");
        assert_matches!(read(&mut &b"PUB a\r\n"[..]), Err(_), "no length");
        assert_matches!(read(&mut &b"HELO\r\n"[..]), Err(_), "verb");
        let wire = b"HPUB a 15 15\r\nNATS/1.0\r\nX\r\n\r\n\r\n";
        assert_matches!(
            read(&mut &wire[..]),
            Err(_),
            "a header line without a colon"
        );
        let past = b"HPUB a 9 4\r\nabcd\r\n";
        assert_matches!(read(&mut &past[..]), Err(_), "a block past the end");
        assert_matches!(read(&mut &b"PUB a 2\r\nabXX"[..]), Err(_), "no CRLF");
        let lower = read(&mut &b"ping\r\n"[..]).expect("read");
        assert_eq!(lower, Some(Line::Ping), "verbs are case-insensitive");
    }

    #[test]
    fn an_hmsg_is_delivered_with_the_headers_its_publisher_set() {
        let hmsg = Line::HMsg {
            subject: "orders".into(),
            sid: "1".into(),
            reply: None,
            headers: vec![("Sender".into(), "c1".into())],
            payload: Cow::Borrowed(b"{}"),
        };
        let wire = written(&hmsg);
        assert!(wire.starts_with(b"HMSG orders 1 "), "{wire:?}");
        assert_eq!(read(&mut wire.as_slice()).expect("read"), Some(hmsg));
    }
}
