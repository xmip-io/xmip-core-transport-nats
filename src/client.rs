//! The client's side of one connection to a server: the one NATS client in
//! the estate. `JetStream` (`xmip-core-transport-nats-jetstream`) speaks its
//! API over this one, with the lines it writes and reads.

use std::borrow::Cow;
use std::io::BufReader;
use std::net::TcpStream;
use std::time::Duration;

use transport::error::{Result, protocol_error};
use transport::pool::{Pooled, alive};
use transport::{Acknowledgement, Arrived, Headers, socket};

use crate::wire::{self, Line, read};

/// Why a core NATS message is acknowledged at most once: what every
/// arrival [`Client::next_message`] hands back says, and the README.
pub const AT_MOST_ONCE: &str = "core NATS has no acknowledgement: the server sends a message \
     once to whoever is subscribed and keeps nothing to send again";

/// One connected client: publishes, subscribes, takes what the server
/// sends. Kept between sends while the server keeps it open.
#[derive(Debug)]
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    server: String,
    info: String,
    next_sid: u64,
}

impl Client {
    /// Connect to `server`, take its INFO and answer with CONNECT, presenting
    /// `name`.
    ///
    /// # Errors
    /// Where the server could not be reached or did not open with INFO.
    pub fn connect(server: &str, name: &str, timeout: Option<Duration>) -> Result<Self> {
        Self::open(server, name, timeout, false)
    }

    /// [`Client::connect`], saying in CONNECT that this client sends and
    /// takes headers: what an HPUB needs. A client that does not say so is
    /// delivered a message without its headers.
    ///
    /// # Errors
    /// As [`Client::connect`].
    pub fn connect_with_headers(
        server: &str,
        name: &str,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        Self::open(server, name, timeout, true)
    }

    fn open(server: &str, name: &str, timeout: Option<Duration>, headers: bool) -> Result<Self> {
        let stream = socket::connect_tcp(server, timeout)?;
        let (reader, writer) = socket::split(stream)?;
        let mut client = Self {
            reader,
            writer,
            server: server.to_string(),
            info: String::new(),
            next_sid: 0,
        };
        match read(&mut client.reader)? {
            Some(Line::Info(info)) => client.info = info.into_owned(),
            _ => return Err(protocol_error("the server did not open with INFO")),
        }
        let connect = serde_json::json!({
            "verbose": false,
            "pedantic": false,
            "headers": headers,
            "name": name,
            "lang": "rust",
            "version": "0.1.0",
        });
        client.write(&Line::Connect(Cow::Owned(connect.to_string())))?;
        Ok(client)
    }

    /// The INFO the server opened with, as it wrote it.
    #[must_use]
    pub fn info(&self) -> &str {
        &self.info
    }

    /// The server this client is connected to, as it was named.
    #[must_use]
    pub fn server(&self) -> &str {
        &self.server
    }

    /// How long a read waits for the server; `None` for as long as it takes.
    #[must_use]
    pub fn read_timeout(&self) -> Option<Duration> {
        self.reader.get_ref().read_timeout().ok().flatten()
    }

    /// Publish `payload` on `subject`. Fire and forget, as NATS is.
    ///
    /// # Errors
    /// Where the server went away.
    pub fn publish(&mut self, subject: &str, payload: &[u8]) -> Result<()> {
        self.write(&Line::Pub {
            subject: Cow::Borrowed(subject),
            reply: None,
            payload: Cow::Borrowed(payload),
        })
    }

    /// Subscribe to `subject`; the sid that names the subscription.
    ///
    /// # Errors
    /// Where the server went away.
    pub fn subscribe(&mut self, subject: &str) -> Result<String> {
        self.next_sid = self.next_sid.wrapping_add(1);
        let sid = self.next_sid.to_string();
        self.write(&Line::Sub {
            subject: Cow::Borrowed(subject),
            queue: None,
            sid: Cow::Borrowed(&sid),
        })?;
        Ok(sid)
    }

    /// Wait for the server to catch up: PING, and the PONG that says so.
    ///
    /// # Errors
    /// Where the server went away or answered with an error.
    pub fn flush(&mut self) -> Result<()> {
        self.write(&Line::Ping)?;
        loop {
            match self.next_line()? {
                Some(Line::Pong) => return Ok(()),
                Some(_) => {}
                None => return Err(protocol_error("the server closed before PONG")),
            }
        }
    }

    /// The next message the server delivers, or `None` when it closed.
    /// **Acceptance is at-most-once here** ([`AT_MOST_ONCE`]): the server
    /// has already forgotten it.
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or the
    /// server reported an error.
    pub fn next_message(&mut self) -> Result<Option<Arrived>> {
        loop {
            match self.next_line()? {
                Some(Line::Msg {
                    subject,
                    sid,
                    payload,
                    ..
                }) => {
                    return Ok(Some(
                        Arrived::whole(
                            format!("nats://{}/{subject}?sid={sid}", self.server),
                            payload.into_owned(),
                            Acknowledgement::at_most_once(AT_MOST_ONCE),
                        )
                        .detected(),
                    ));
                }
                // Published with headers: who sent it is said there, where
                // the publisher says it.
                Some(Line::HMsg {
                    subject,
                    sid,
                    headers,
                    payload,
                    ..
                }) => {
                    return Ok(Some(
                        Arrived::whole(
                            format!("nats://{}/{subject}?sid={sid}", self.server),
                            payload.into_owned(),
                            Acknowledgement::at_most_once(AT_MOST_ONCE),
                        )
                        .detected()
                        .with_headers(Headers::of("nats").text(headers)),
                    ));
                }
                Some(_) => {}
                None => return Ok(None),
            }
        }
    }

    /// The next line the server sends, or `None` when it closed: its pings
    /// answered on the way, and its `-ERR` raised.
    ///
    /// # Errors
    /// Where the connection broke, nothing arrived before the timeout, or the
    /// server reported an error.
    pub fn next_line(&mut self) -> Result<Option<Line<'static>>> {
        loop {
            match read(&mut self.reader)? {
                Some(Line::Ping) => self.write(&Line::Pong)?,
                Some(Line::Err(message)) => return Err(protocol_error(message)),
                other => return Ok(other),
            }
        }
    }

    /// Write `line` to the server and flush it.
    ///
    /// # Errors
    /// Where the server went away.
    pub fn write(&mut self, line: &Line<'_>) -> Result<()> {
        wire::write(&mut self.writer, line)
    }
}

impl Pooled for Client {
    /// While the server has not closed the connection.
    fn usable(&mut self) -> bool {
        alive(&self.writer)
    }
}
