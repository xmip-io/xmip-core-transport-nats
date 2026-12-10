//! The server's side of one connection: what a Receive Location that accepts
//! clients directly runs, and what a test puts at the far end.
//!
//! Not a server. One session serves one client and keeps no subject tree;
//! what it takes is handed up as Streams and what it is given is delivered
//! to its one client under the sid the client chose. A Location that needs
//! fan-out or `JetStream` talks to a server through [`crate::Client`].

use std::borrow::Cow;
use std::io::BufReader;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use transport::Taken;
use transport::error::{Result, protocol_error};
use transport::socket;

use crate::wire::{Line, read, write};

/// What a client did, as [`Session::next_event`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The client published; here is what it published.
    Published(Taken),
    /// The client subscribed to `subject` under `sid`.
    Subscribed { subject: String, sid: String },
}

#[derive(Debug)]
pub struct Session {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    peer: SocketAddr,
    connect: String,
    subscribed: Vec<(String, String)>,
}

impl Session {
    /// Accept one client on `listener`, send INFO and take its CONNECT.
    ///
    /// # Errors
    /// Where the connection could not be accepted or the client did not
    /// answer INFO with CONNECT.
    pub fn accept(listener: &TcpListener, timeout: Option<Duration>) -> Result<Self> {
        let (stream, peer) = socket::accept_tcp(listener, timeout)?;
        let (reader, writer) = socket::split(stream)?;
        let mut session = Self {
            reader,
            writer,
            peer,
            connect: String::new(),
            subscribed: Vec::new(),
        };
        write(
            &mut session.writer,
            &Line::Info(Cow::Borrowed(
                r#"{"server_id":"xmip","version":"0.1.0","headers":false,"max_payload":1048576}"#,
            )),
        )?;
        match read(&mut session.reader)? {
            Some(Line::Connect(connect)) => session.connect = connect.into_owned(),
            _ => {
                return Err(protocol_error(
                    "the client did not answer INFO with CONNECT",
                ));
            }
        }
        Ok(session)
    }

    /// The CONNECT the client sent, as it wrote it.
    #[must_use]
    pub fn connect(&self) -> &str {
        &self.connect
    }

    /// The subscriptions taken so far, subject and sid.
    #[must_use]
    pub fn subscribed(&self) -> &[(String, String)] {
        &self.subscribed
    }

    /// The next message the client publishes, or `None` when it closed.
    /// Subscriptions are taken on the way and pings answered.
    ///
    /// # Errors
    /// Where the connection broke, or nothing arrived before the timeout.
    pub fn next_publish(&mut self) -> Result<Option<Taken>> {
        loop {
            match self.next_event()? {
                Some(Event::Published(taken)) => return Ok(Some(taken)),
                Some(Event::Subscribed { .. }) => {}
                None => return Ok(None),
            }
        }
    }

    /// The next thing the client did, or `None` when it closed.
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or the
    /// client sent what only a server sends.
    pub fn next_event(&mut self) -> Result<Option<Event>> {
        loop {
            match read(&mut self.reader)? {
                Some(Line::Pub {
                    subject, payload, ..
                }) => {
                    let origin = format!("nats://{}/{subject}", self.peer);
                    let payload = payload.into_owned();
                    return Ok(Some(Event::Published(Taken::new(origin, payload))));
                }
                Some(Line::Sub { subject, sid, .. }) => {
                    let (subject, sid) = (subject.into_owned(), sid.into_owned());
                    // Two owners: the session keeps the subscription, the
                    // event reports it.
                    self.subscribed.push((subject.clone(), sid.clone()));
                    return Ok(Some(Event::Subscribed { subject, sid }));
                }
                Some(Line::Unsub { sid }) => self.subscribed.retain(|(_, s)| *s != sid),
                Some(Line::Ping) => write(&mut self.writer, &Line::Pong)?,
                Some(Line::Pong | Line::Connect(_)) => {}
                None => return Ok(None),
                Some(other) => return refuse(&mut self.writer, &other),
            }
        }
    }

    /// Serve the client until it asks whether the server caught up, and say
    /// it has: the PONG a client that flushes after publishing waits on,
    /// while it keeps its connection for the next.
    ///
    /// # Errors
    /// Where the connection broke, the client closed first, or nothing
    /// arrived before the timeout.
    pub fn answer_flush(&mut self) -> Result<()> {
        loop {
            match read(&mut self.reader)? {
                Some(Line::Ping) => return write(&mut self.writer, &Line::Pong),
                Some(_) => {}
                None => return Err(protocol_error("the client closed without flushing")),
            }
        }
    }

    /// Deliver `payload` on `subject` to the client, under the sid it
    /// subscribed with — or the first subscription's, or `1`.
    ///
    /// # Errors
    /// Where the client went away.
    pub fn deliver(&mut self, subject: &str, payload: &[u8]) -> Result<()> {
        let sid = self
            .subscribed
            .iter()
            .find(|(s, _)| s == subject)
            .or_else(|| self.subscribed.first())
            .map_or("1", |(_, sid)| sid.as_str());
        write(
            &mut self.writer,
            &Line::Msg {
                subject: Cow::Borrowed(subject),
                sid: Cow::Borrowed(sid),
                reply: None,
                payload: Cow::Borrowed(payload),
            },
        )
    }
}

/// Refuse `line`, which only a server sends: `-ERR` to the client, the
/// connection finished, and the error that says what came. A client
/// pipelines: what it sent after `line` is unread, and a bare drop would
/// reset the `-ERR` away.
///
/// # Errors
/// Always: the refusal, or where the client went away first.
pub fn refuse<T>(writer: &mut TcpStream, line: &Line<'_>) -> Result<T> {
    write(
        writer,
        &Line::Err(Cow::Borrowed("Unknown Protocol Operation")),
    )?;
    socket::finish(writer)?;
    Err(protocol_error(format!("{line:?} from a client")))
}
