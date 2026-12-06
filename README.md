# xmip-core-transport-nats

NATS transport: a server in the middle, subjects with wildcards, and a text protocol a person can read, over TCP (Transmission Control Protocol) on port 4222. One PUB is one Stream, the subject beside it: `nats://server/subject?sid=1`. A Receive Location subscribes to a subject through a server and takes what it delivers; a Send Location publishes. `Session`, one client's worth of server, is the far end the tests and the System Tests stand up; no Location accepts clients itself. This is core NATS, at-most-once; durable streams and consumers are [xmip-core-transport-nats-jetstream](https://github.com/xmip-io/xmip-core-transport-nats-jetstream)'s, over this crate's `Client`. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

## Publishing and subscribing

A Send Location publishes to the subject its `subject` setting names, on the
server its address names: it sends to the empty target
(`Configured::own_target`, `transport::destination::OWN`), which
`transport::destination::on_server` reads as that subject. A target naming
another still wins, `orders.cancel` or `nats://host:4222/orders.cancel`
(ADR-0064, amendment 2026-11-10). It publishes on a client connected once per
server and kept (`transport::Pool`), and flushes: the PONG says the server has
the message. `Client` is the one NATS client in the estate, its CONNECT
written as JSON (JavaScript Object Notation) by `serde_json`.

A Receive Location's first receive connects and subscribes, and keeps the
subscription attached between receives: a message the server delivers in
between waits in the socket. Each receive takes what came until the server is
quiet for the timeout (`transport::pool::delivered`), and a subscription the
server closed is replaced.

## Acknowledgement

**Acceptance is at-most-once here.** Core NATS has no acknowledgement: the server sends a message once to whoever is subscribed and keeps nothing to send again, so a message is gone from the server as it arrives, and a crash before the runtime has it durably loses it. Every arrival says so (`Acknowledgement::at_most_once`, `client::AT_MOST_ONCE`) and nothing waits for the receive cycle's verdict. A Location that needs at-least-once uses nats-jetstream.

## The deduplication key

Core NATS has no identifier a server deduplicates by, and a send here carries no key (the key `Transport::send_from` is handed, `Outgoing::key`, goes nowhere). What nats-jetstream needs for its `Nats-Msg-Id` is here: `wire::Line::HPub`, a PUB with headers, written and read, and `Client::connect_with_headers`, which says `headers` in CONNECT; `Client::connect` does not, so a subscriber is delivered messages without them.

## Security

- **The wire.** Clear on receive and on send: the crate links no TLS
  (Transport Layer Security).
- **What it presents.** Nothing: CONNECT names no user, token or key, only
  the Location's `name`, so a NATS Location naming a secret is refused as its
  node starts.
- **Not spoken yet.** TLS, and a token, a user's password or an NKey in
  CONNECT: a server that demands one refuses Xmip (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme `nats`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). `name` is `declaration::NAME`, which nats-jetstream declares from too, and its default, `declaration::DEFAULT_NAME`, is what a client presents unless told otherwise.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `subject` | both | required | the subject subscribed to; a send's when its target names none |
| `name` | both | `xmip` | the name presented to the server in CONNECT |
| `timeout` | both | optional | the wait on a peer stopped mid-line, and on a quiet server |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
