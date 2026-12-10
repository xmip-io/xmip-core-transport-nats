#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(clippy::arithmetic_side_effects, clippy::indexing_slicing)
)]

//! Streams that arrive as NATS messages. One PUB is one Stream, the subject
//! kept beside it.
//!
//! NATS is a lightweight message bus: a server in the middle, subjects with
//! wildcards, a text protocol a person can read, over TCP on port 4222. A
//! Receive Location connects to the server, subscribes to a subject and takes
//! what the server delivers; a Send Location connects and publishes.
//! [`Session`] is one client's worth of server, the far end a test stands
//! up (ADR-0051); no Location accepts clients through it.
//!
//! What is here is core NATS: at-most-once, no acknowledgement, which is
//! what the protocol is. Durable streams and consumers are `JetStream` and live
//! in `xmip-core-transport-nats-jetstream`, over this. No TLS is spoken yet:
//! this crate links no `xmip-core-library-tls` (ADR-0033; open problem 278).
//!
//! The origin URI carries what the line knew: `nats://server/subject?sid=1`.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`], the `name` `nats-jetstream` declares too among it.

#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod session;
#[cfg(feature = "default")]
pub mod wire;

#[cfg(feature = "default")]
use std::net::TcpListener;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use client::Client;
#[cfg(feature = "default")]
use declaration::DEFAULT_NAME;
#[cfg(feature = "default")]
use net::Target;
#[cfg(feature = "default")]
pub use session::{Event, Session};
#[cfg(feature = "default")]
use transport::error::{Result, protocol_error};
#[cfg(feature = "default")]
use transport::listening::{Accepting, Listening};
#[cfg(feature = "default")]
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
#[cfg(feature = "default")]
use transport::{ArrivalIdentity, destination, pool::delivered, socket};
#[cfg(feature = "default")]
use transport::{Arrived, Configured, Directions, Pool, Taken, Transport};
#[cfg(feature = "default")]
pub use wire::Line;
#[cfg(feature = "default")]
use xcore::settings::{Read, Settings};

#[cfg(feature = "default")]
#[derive(Clone, Debug)]
pub struct NatsTransport {
    server: String,
    subject: String,
    name: String,
    timeout: Option<Duration>,
    /// The clients a send publishes on, connected once per server and kept.
    clients: Pool<Client>,
    /// The client a receive takes from, connected and subscribed on the
    /// first receive and kept subscribed.
    subscriptions: Pool<Client>,
}

#[cfg(feature = "default")]
impl NatsTransport {
    /// Speak to the server at `server` about `subject`.
    #[must_use]
    pub fn new(server: impl Into<String>, subject: impl Into<String>) -> Self {
        Self {
            server: server.into(),
            subject: subject.into(),
            name: DEFAULT_NAME.to_string(),
            timeout: None,
            clients: Pool::new(),
            subscriptions: Pool::new(),
        }
    }

    /// The name this Location presents in CONNECT.
    #[must_use]
    pub fn named(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Connect to the server as a client.
    ///
    /// # Errors
    /// Where the server could not be reached or did not speak NATS.
    pub fn connect(&self) -> Result<Client> {
        Client::connect(&self.server, &self.name, self.timeout)
    }

    /// Bind as the far end clients connect to, and report the address.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        socket::bind_tcp(&self.server)
    }

    /// Accept one client on an already-bound listener.
    ///
    /// # Errors
    /// Where the connection could not be accepted or the handshake failed.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Session> {
        Session::accept(listener, self.timeout)
    }

    /// Where a target names the server and subject itself —
    /// `nats://host:4222/orders.new` — or is a subject alone on this
    /// transport's server, or empty and this transport's subject
    /// (`transport::destination::on_server`).
    fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, &'a str) {
        let named = Target::under(Self::SCHEMES, target);
        destination::on_server(target, named, (&self.server, &self.subject))
    }
}

#[cfg(feature = "default")]
impl Transport for NatsTransport {
    fn name(&self) -> &'static str {
        "nats"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Unordered("each message is its own, at-most-once")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits("the server is drained until quiet for the timeout")
    }

    /// Take what the server delivers until it is quiet for the timeout, or
    /// closes, on the subscription the first receive made and kept: what
    /// the server delivered between two receives waits in the socket.
    /// **Acceptance is at-most-once here** ([`client::AT_MOST_ONCE`]): core
    /// NATS has no acknowledgement, so nothing waits for the verdict.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        self.subscriptions.exchange(
            self.server.as_str(),
            || {
                let mut client = self.connect()?;
                client.subscribe(&self.subject)?;
                Ok(client)
            },
            |client| delivered(client, most, Client::next_message),
        )
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered(
            "one PUB carries the whole body within the server's max_payload",
        )
    }

    /// Publish on the client kept for the server, connected on the first
    /// send to it, and flush: the PONG says the server has the message.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        let bytes: &[u8] = &outgoing.gather()?;
        let (server, subject) = self.resolve(target);
        self.clients.exchange(
            server,
            || Client::connect(server, &self.name, self.timeout),
            |client| {
                client.publish(subject, bytes)?;
                client.flush()
            },
        )
    }
}

#[cfg(feature = "default")]
impl Configured for NatsTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// The subject setting: the address names only the server.
    fn own_target(_address: &str) -> &str {
        destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        Ok(Self::new(address, settings.text("subject")).named(settings.text("name")))
    }
}

#[cfg(feature = "default")]
impl NatsTransport {
    /// Both ends on this machine: an ephemeral local port, the loopback
    /// timeout, one subject called `probe`.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "probe").timing_out_after(LOOPBACK_TIMEOUT)
    }
}

#[cfg(feature = "default")]
impl Accepting for NatsTransport {
    fn take_one(self, listener: &TcpListener) -> Result<Taken> {
        let mut session = self.accept_one(listener)?;
        let arrived = session
            .next_publish()?
            .ok_or_else(|| protocol_error("the client closed without publishing"))?;
        // The client flushes with PING after PUB and waits for the PONG.
        session.answer_flush()?;
        Ok(arrived)
    }
}

#[cfg(feature = "default")]
impl Loopback for NatsTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the server delivers it: its headers say who sent it, the peer is the server",
        )
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        Ok(Box::new(Listening::new(self.clone(), self.bind()?)))
    }

    /// A fresh client to `address`, publishing on this transport's subject
    /// and flushed before it returns.
    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        Self {
            server: address.to_string(),
            ..self.clone()
        }
        .send(&format!("nats://{address}/{}", self.subject), payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;
    use transport::payload::{edge_payloads, sized_payloads};
    use xcore::settings::Applies;

    #[test]
    fn nats_declares_its_settings_and_reads_through_them() {
        use xcore::settings::Given;
        assert_eq!(NatsTransport::SETTINGS.problems(), Vec::<String>::new());
        let text = |name: &str, value: &str| (name.to_string(), Given::Text(value.to_string()));
        let given = [text("subject", "orders.*"), text("timeout", "2s")];
        let built = NatsTransport::open("bus:4222", Applies::Receive, &given).expect("built");
        assert_eq!(built.server, "bus:4222");
        assert_eq!(built.subject, "orders.*");
        assert_eq!(built.name, DEFAULT_NAME);
        assert_eq!(built.timeout, Some(secs(2)));
        let Err(refused) = NatsTransport::open("bus:4222", Applies::Send, &given[1..]) else {
            panic!("subject is required");
        };
        assert!(
            refused.message.contains("\"subject\""),
            "{}",
            refused.message
        );
    }

    #[test]
    fn a_client_publishes_to_a_session() {
        let far_end = NatsTransport::new("127.0.0.1:0", "probe").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let sender = std::thread::spawn(move || {
            let near = NatsTransport::new(address.clone(), "probe")
                .named("probe")
                .timing_out_after(secs(2));
            near.send("orders.new", b"order 1\r\nline 2")?;
            near.send(&format!("nats://{address}/orders.cancel"), b"")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert!(session.connect().contains(r#""name":"probe""#));
        let first = session.next_publish().expect("first").expect("one");
        assert_eq!(first.bytes, b"order 1\r\nline 2");
        assert!(first.origin_uri.ends_with("/orders.new"));
        // The same server, so the same client: connected once.
        let second = session.next_publish().expect("second").expect("one");
        assert!(second.origin_uri.ends_with("/orders.cancel"));
        assert_eq!(second.bytes, [] as [u8; 0]);
        assert_matches!(session.next_publish(), Ok(None), "closed");
        sender.join().expect("thread").expect("sending");
    }

    #[test]
    fn a_send_location_publishes_to_its_subject_and_a_target_naming_another_wins() {
        use xcore::settings::Given;
        let far_end = NatsTransport::new("127.0.0.1:0", "probe").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let location = format!("nats://{address}");
        let sender = std::thread::spawn(move || {
            let text = |name: &str, value: &str| (name.to_string(), Given::Text(value.to_string()));
            let given = [text("subject", "orders.new"), text("timeout", "2s")];
            let near = NatsTransport::open(&location, Applies::Send, &given)?;
            near.send(NatsTransport::own_target(&location), b"own")?;
            near.send("orders.cancel", b"other")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let own = session.next_publish().expect("own").expect("one");
        assert!(
            own.origin_uri.ends_with("/orders.new"),
            "{}",
            own.origin_uri
        );
        let other = session.next_publish().expect("other").expect("one");
        assert!(
            other.origin_uri.ends_with("/orders.cancel"),
            "{}",
            other.origin_uri
        );
        assert_matches!(session.next_publish(), Ok(None), "closed");
        sender.join().expect("thread").expect("sending");
    }

    #[test]
    fn what_only_a_server_sends_is_answered_err_over_what_the_client_sent_after() {
        // A client pipelines. The -ERR is written with megabytes it sent
        // after the INFO unread, which a bare drop resets away on Windows.
        let far_end = NatsTransport::new("127.0.0.1:0", "probe").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let serving = std::thread::spawn(move || {
            let mut session = far_end.accept_one(&listener).expect("accepting");
            session.next_event().expect_err("refused")
        });
        let head = b"CONNECT {}\r\nINFO {}\r\nPUB orders.new 4194304\r\n";
        let answer = transport::unread::answered_over_unread(&address, head, b'x', |stream| {
            let mut reader = std::io::BufReader::new(stream);
            let mut said = String::new();
            for _ in 0..2 {
                if let Err(error) = std::io::BufRead::read_line(&mut reader, &mut said) {
                    said.push_str(&error.to_string());
                }
            }
            said
        });
        assert!(
            answer.contains("\r\n-ERR 'Unknown Protocol Operation'"),
            "{answer}"
        );
        let refused = serving.join().expect("the far end");
        assert!(refused.message.contains("Info"), "{refused}");
    }

    #[test]
    fn a_thousand_publishes_connect_once_and_a_client_the_server_closed_is_replaced() {
        const SENDS: usize = 1000;
        let far_end = NatsTransport::new("127.0.0.1:0", "probe").timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = NatsTransport::new(address, "probe").timing_out_after(secs(5));
        let sending = near.clone();
        let sender = std::thread::spawn(move || {
            for n in 0..SENDS {
                sending.send("orders.new", n.to_string().as_bytes())?;
            }
            sending.send("orders.new", b"after the close")
        });
        // One CONNECT for every publish: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        for n in 0..SENDS {
            let arrived = session.next_publish().expect("publish").expect("one");
            assert_eq!(arrived.bytes, n.to_string().as_bytes());
            session.answer_flush().expect("flushed");
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new client");
        let last = again.next_publish().expect("publish").expect("one");
        assert_eq!(last.bytes, b"after the close");
        again.answer_flush().expect("flushed");
        sender.join().expect("thread").expect("sending");
        assert_eq!(near.clients.opened(), 2);
    }

    #[test]
    fn a_session_delivers_to_a_subscribed_client() {
        let far_end = NatsTransport::new("127.0.0.1:0", "probe").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let receiver = std::thread::spawn(move || {
            NatsTransport::new(address, "orders.*")
                .timing_out_after(secs(2))
                .receive()
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert_eq!(
            session.next_event().expect("subscribed"),
            Some(Event::Subscribed {
                subject: "orders.*".to_string(),
                sid: "1".to_string()
            })
        );
        session.deliver("orders.new", b"first").expect("first");
        session.deliver("orders.cancel", b"second").expect("second");
        drop(session);
        let arrived = receiver.join().expect("thread").expect("receiving");
        assert_eq!(arrived.len(), 2);
        assert!(arrived.iter().all(|one| !one.defers()), "at-most-once");
        assert!(arrived[1].origin_uri.ends_with("/orders.cancel?sid=1"));
        let first = arrived.into_iter().next().expect("first");
        assert_eq!(first.taken().expect("taken").bytes, b"first");
    }

    #[test]
    fn five_receives_subscribe_once_and_a_subscription_the_server_closed_is_replaced() {
        let far_end = NatsTransport::new("127.0.0.1:0", "probe").timing_out_after(secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = NatsTransport::new(address, "orders.*").timing_out_after(millis(100));
        let receiving = near.clone();
        let (taken, told) = std::sync::mpsc::channel();
        let receiver = std::thread::spawn(move || {
            let mut arrived = Vec::new();
            while arrived.len() < 6 {
                let now = receiving.receive()?;
                if !now.is_empty() {
                    taken.send(()).expect("told");
                }
                for one in now {
                    arrived.push(one.taken()?.bytes);
                }
            }
            Ok::<_, transport::TransportError>(arrived)
        });
        let subscribed = |session: &mut Session| {
            let event = session.next_event().expect("subscribed");
            assert_matches!(event, Some(Event::Subscribed { .. }), "{event:?}");
        };
        // One SUB for every receive: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        subscribed(&mut session);
        for round in 0..5u8 {
            session.deliver("orders.new", &[round]).expect("delivered");
            told.recv().expect("taken");
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new client");
        subscribed(&mut again);
        again.deliver("orders.new", &[5]).expect("delivered");
        let arrived = receiver.join().expect("thread").expect("receiving");
        assert_eq!(arrived, (0..6u8).map(|n| vec![n]).collect::<Vec<_>>());
        assert_eq!(near.subscriptions.opened(), 2);
    }

    #[test]
    fn a_server_that_does_not_speak_nats_is_a_permanent_error() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            std::io::Write::write_all(&mut stream, b"220 mail.example ESMTP\r\n").expect("write");
        });
        let error = NatsTransport::new(address, "t")
            .timing_out_after(secs(2))
            .connect()
            .expect_err("refused");
        assert!(!error.retryable);
        assert!(NatsTransport::new("127.0.0.1:0", "t").claims().is_none());
    }

    #[test]
    fn the_loopback_round_returns_the_payload_and_its_origin() {
        let loopback = NatsTransport::loopback();
        let arrived = loopback.round(b"pub\r\nlished").expect("round");
        assert_eq!(arrived.bytes, b"pub\r\nlished");
        assert!(arrived.origin_uri.starts_with("nats://127.0.0.1:"));
        assert!(arrived.origin_uri.ends_with("/probe"));
        assert_matches!(loopback.ceiling(), None);
        assert_matches!(loopback.refuses(b"anything"), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let loopback = NatsTransport::loopback();
        for (name, payload) in [edge_payloads(), sized_payloads()].concat() {
            let arrived = loopback.round(&payload).expect(name);
            assert!(arrived.bytes == payload, "{name} came back changed");
        }
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn millis(n: u64) -> Duration {
        Duration::from_millis(n)
    }
}
