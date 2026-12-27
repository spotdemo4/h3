# h3 (fork)

[![upstream](https://img.shields.io/endpoint?url=https%3A%2F%2Ftrev.zip%2Fforks%2F.profile%2Fraw%2Fbranch%2Fstatus%2Fh3.json)](https://trev.zip/forks/.profile/src/branch/status/h3.md)
[![CI](https://github.com/spotdemo4/h3/actions/workflows/CI.yml/badge.svg?branch=master)](https://github.com/spotdemo4/h3/actions/workflows/CI.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![trev-h3](https://img.shields.io/crates/v/trev-h3.svg?label=trev-h3)](https://crates.io/crates/trev-h3)
[![trev-h3-quinn](https://img.shields.io/crates/v/trev-h3-quinn.svg?label=trev-h3-quinn)](https://crates.io/crates/trev-h3-quinn)
[![trev-h3-webtransport](https://img.shields.io/crates/v/trev-h3-webtransport.svg?label=trev-h3-webtransport)](https://crates.io/crates/trev-h3-webtransport)

[![Chrome](https://img.shields.io/github/check-runs/spotdemo4/h3/master?nameFilter=Chrome&label=Chrome&logo=googlechrome)](https://github.com/spotdemo4/h3/actions/workflows/webtransport-interop.yml)
[![Firefox](https://img.shields.io/github/check-runs/spotdemo4/h3/master?nameFilter=Firefox&label=Firefox&logo=firefoxbrowser)](https://github.com/spotdemo4/h3/actions/workflows/webtransport-interop.yml)
[![Safari](https://trev.zip/forks/h3/actions/workflows/safari.yml/badge.svg?branch=master&label=Safari&logo=safari)](https://trev.zip/forks/h3/actions?workflow=safari.yml)

[![draft-02](https://img.shields.io/badge/draft--02-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-02)
[![draft-03](https://img.shields.io/badge/draft--03-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-03)
[![draft-04](https://img.shields.io/badge/draft--04-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-04)
[![draft-05](https://img.shields.io/badge/draft--05-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-05)
[![draft-06](https://img.shields.io/badge/draft--06-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-06)
[![draft-07](https://img.shields.io/badge/draft--07-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-07)
[![draft-08](https://img.shields.io/badge/draft--08-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-08)
[![draft-09](https://img.shields.io/badge/draft--09-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-09)
[![draft-10](https://img.shields.io/badge/draft--10-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-10)
[![draft-11](https://img.shields.io/badge/draft--11-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-11)
[![draft-13](https://img.shields.io/badge/draft--13-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-13)
[![draft-14](https://img.shields.io/badge/draft--14-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-14)
[![draft-15](https://img.shields.io/badge/draft--15-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-15)
[![draft-16](https://img.shields.io/badge/draft--16-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16)
[![draft-17](https://img.shields.io/badge/draft--17-2ea44f)](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-17)

> [!NOTE]
> This is a fork of [hyperium/h3](https://github.com/hyperium/h3) that makes `h3-webtransport` work with the WebTransport implementations in Chrome, Firefox and Safari, and with clients of newer drafts of [WebTransport over HTTP/3](https://datatracker.ietf.org/doc/draft-ietf-webtrans-http3/). Upstream's own README follows below the line.

## Changes

The changes are meant to go upstream. They address [hyperium/h3#347](https://github.com/hyperium/h3/issues/347) (Safari cannot establish a session), [hyperium/h3#349](https://github.com/hyperium/h3/issues/349) (no API to close a session), [hyperium/h3#350](https://github.com/hyperium/h3/issues/350) (no way to notice STOP_SENDING without writing), [hyperium/h3#352](https://github.com/hyperium/h3/issues/352) (no way to notice RESET_STREAM without reading), [hyperium/h3#353](https://github.com/hyperium/h3/issues/353) (`AsyncWrite` reports every stream error as `io::ErrorKind::Other`), [hyperium/h3#354](https://github.com/hyperium/h3/issues/354) (an invalid CONNECT gets a 400 but still returns a session), [hyperium/h3#355](https://github.com/hyperium/h3/issues/355) (`max_webtransport_sessions` is advertised but not enforced), and [hyperium/h3#376](https://github.com/hyperium/h3/issues/376) (a unidirectional stream is not accepted until more data follows its header).

- **Draft negotiation.** A server advertises every supported draft and uses the latest one the client also supports. Choose the drafts with `Builder::webtransport_drafts`; `WebTransportSession::draft()` returns the one in use.
- **Session close and drain.** `WebTransportSession::close(code, reason)`, `drain()`, `closed()` and `draining()` send and receive the `WT_CLOSE_SESSION` and `WT_DRAIN_SESSION` capsules. When a session ends, its streams are reset with `WT_SESSION_GONE`.
- **WebTransport client.** `h3_webtransport::client::WebTransportSession::connect` takes over an `h3::client` connection, waits for the server's SETTINGS, negotiates the latest common draft and sends the CONNECT request with the matching upgrade token. It has the same streams, datagrams, close and drain as the server session, and `response()` returns the server's response, for example to read `wt-protocol`. A response other than `2xx` comes back as `Connected::Rejected` with the connection.
- **Response headers.** `WebTransportSession::accept` takes a `HeaderMap` to add to the response, such as `wt-protocol` to pick one of the protocols the client offered in `wt-available-protocols` ([hyperium/h3#375](https://github.com/hyperium/h3/pull/375)).
- **STOP_SENDING notification.** `RequestStream::stopped()` on the client and server, and `stopped()` on WebTransport send and bidirectional streams, resolve when the peer sends STOP_SENDING. No write needs to be pending, so a server can `select!` on it while it waits to produce a response and cancel the work as soon as the client loses interest. QUIC backends implement the new `quic::SendStream::poll_stopped`; `h3-quinn` does ([hyperium/h3#404](https://github.com/hyperium/h3/pull/404)).
- **RESET_STREAM notification.** `RequestStream::received_reset()` on the client and server, and `received_reset()` on WebTransport receive and bidirectional streams, resolve when the peer resets the stream. No read needs to be pending, so a server that stops reading a request body because the application is not ready for more can `select!` on it and cancel the work as soon as the client abandons the request. QUIC backends implement the new `quic::RecvStream::poll_received_reset`; `h3-quinn` does. With `h3-quinn`, it stays pending while Quinn holds data for the stream that has not been read yet, even if the peer resets it: Quinn 0.11.12's own `received_reset` leaves a stale waker behind when the stream has arrived in full, so `h3-quinn` avoids it until a release includes the fix ([quinn-rs/quinn@cdd7940](https://github.com/quinn-rs/quinn/commit/cdd79406522da30fbf01fdbbe305451dd6741cf0)). A reset discards the unread data, so the next read fails with it at once; `select!` on `received_reset()` together with whatever lets the application read again.
- **Reliable stream resets.** With the [trev-quinn](https://trev.zip/forks/quinn) backend, resetting a WebTransport stream uses `RESET_STREAM_AT`, as the drafts require, so the peer always gets the header that assigns the stream to its session. `quic::SendStream::reset_at` also delivers as much of the application's data as you choose. QUIC backends implement the new method; the default falls back to `reset`, and so does `h3-quinn` if the peer or Quinn doesn't support the extension.
- **Two versions of Quinn.** `h3-quinn` supports upstream's Quinn and the trev-quinn fork, see [Choosing a Quinn](#choosing-a-quinn).
- **Fixes:**
  - `WebTransportSession::accept` waits for the client's SETTINGS instead of failing when the CONNECT request arrives first.
  - `WebTransportSession::accept` returns `Accepted::Session` or, for a request that does not ask for a session, `Accepted::NotWebTransport` with the request, its stream and the connection, so the caller can respond and keep serving the connection. It used to send `400 Bad Request` and return a session anyway. `server::is_webtransport_request` checks a request beforehand.
  - A connection carries one WebTransport session, as the drafts require without WebTransport flow control. The server always advertises a limit of 1, and `BiStreamResolver::resolve` resets a request for another session with `H3_REQUEST_REJECTED`. `Builder::max_webtransport_sessions` used to advertise any value without enforcing it, and the default advertised 0 to draft 02 clients; it is now deprecated and has no effect.
  - A session's ID is its CONNECT stream's ID; it used to be wrong on any stream other than 0.
  - A SETTINGS frame can hold every setting a browser sends, and encoding the largest one no longer panics.
  - A unidirectional stream is accepted as soon as its header arrives. If the session ID or push ID came in the same read as the stream type, `accept_uni` used to wait for more data, and a stream with only a header and FIN was dropped.
  - `AsyncRead` and `AsyncWrite` on streams report a reset or stopped stream as `ConnectionReset`, a timeout as `TimedOut`, and a closed connection as `ConnectionAborted`, instead of every error as `Other`. The `StreamErrorIncoming` with the error code is still the inner error.
- **Browser interop tests** ([`ci/webtransport-interop`](ci/webtransport-interop)) run `examples/webtransport_server.rs` against Chrome and Firefox on GitHub's Linux runners, and against Safari 27 on a self-hosted macOS runner of the [trev.zip/forks/h3](https://trev.zip/forks/h3) mirror. They cover streams in both directions, datagrams, drain, and closing from either side.

The browser badges at the top show the latest results of these tests, which run on every push to `master`. The draft badges list the drafts a server built on this fork can negotiate.

## Using it

The fork is published to crates.io as [`trev-h3`](https://crates.io/crates/trev-h3), [`trev-h3-quinn`](https://crates.io/crates/trev-h3-quinn), [`trev-h3-webtransport`](https://crates.io/crates/trev-h3-webtransport) and [`trev-h3-datagram`](https://crates.io/crates/trev-h3-datagram). Their library names are unchanged, so code keeps using `h3::`, `h3_quinn::` and so on, and renaming the dependencies keeps feature names like `h3/tracing` working too:

```toml
[dependencies]
h3 = { package = "trev-h3", version = "0.4" }
h3-quinn = { package = "trev-h3-quinn", version = "0.4", features = ["datagram"] }
h3-webtransport = { package = "trev-h3-webtransport", version = "0.4" }
```

All four crates share one version, and h3's API is still 0.x, so a minor version can break the API. To use the latest `master` instead, replace `version = "0.4"` with `git = "https://github.com/spotdemo4/h3"`.

### Choosing a Quinn

`h3-quinn` has a feature for each version of Quinn it supports. Both can be enabled at the same time.

| Feature | Quinn | Use | Rust | `RESET_STREAM_AT` |
|---|---|---|---|---|
| `quinn` (default) | [`quinn`](https://crates.io/crates/quinn) 0.11 | `h3_quinn::Connection` | 1.74.1 | no |
| `trev-quinn` | [`trev-quinn`](https://crates.io/crates/trev-quinn) 0.1 | `h3_quinn::trev_quinn::Connection` | 1.88 | yes |

The `trev_quinn` module has the same contents as the root of the crate, so to switch, change the dependencies and import the module as `h3_quinn`:

```toml
h3-quinn = { package = "trev-h3-quinn", version = "0.4", default-features = false, features = ["datagram", "trev-quinn"] }
```

```rust
use ::h3_quinn::trev_quinn::{self as h3_quinn, quinn};
```

See [`examples/webtransport_server.rs`](examples/webtransport_server.rs) for a complete server. [`examples/webtransport_client.rs`](examples/webtransport_client.rs) is a client for it; [`examples/readme.md`](examples/readme.md#webtransport) shows how to run them together.

## WebTransport drafts

The drafts fall into groups that share a SETTINGS codepoint and a wire format:

| Drafts | Negotiated with | `WebTransportDraft` | Clients |
|---|---|---|---|
| 02–06 | `SETTINGS_ENABLE_WEBTRANSPORT` (`0x2b603742`) | `Draft02` | Chrome, Firefox |
| 07–11 | `SETTINGS_WEBTRANSPORT_MAX_SESSIONS` (`0xc671706a`) | `Draft07` | Safari 26 |
| 13–14 | `SETTINGS_WT_MAX_SESSIONS` (`0x14e9cd29`) | `Draft13` | Safari 26 |
| 15–16 | `SETTINGS_WT_ENABLED` (`0x2c7cf000`), upgrade token `webtransport-h3` | `Draft15` | none of these browsers yet |
| 17 | `SETTINGS_WT_ENABLED` (`0x20b8933b`), upgrade token `webtransport-h3` | `Draft17` | none of these browsers yet |

Not supported:

- Drafts 00 and 01, which no current client speaks.
- Draft 12, which reuses draft 07's codepoint but requires flow control.
- WebTransport flow control in general, so a connection carries one session.
- The `reset_stream_at` QUIC extension with upstream's Quinn, which doesn't implement it yet ([quinn-rs/quinn#2676](https://github.com/quinn-rs/quinn/issues/2676)). Drafts 10 and later require it of the QUIC layer, so use the `trev-quinn` feature for them. A session is also established if the peer lacks the extension, and resets are then plain ones.

Safari 26 offers drafts 07 and 13 but only connects if the server advertises draft 07, so keep `Draft07` enabled for Safari.

## Browser notes

- The network process in Safari 26 and 27 (last checked with 27.0) crashes when a frame of an unknown type follows `WT_CLOSE_SESSION`, so `h3-webtransport` sends no grease frame on the CONNECT stream. It is reported as [WebKit bug 327834](https://bugs.webkit.org/show_bug.cgi?id=327834), which Apple believes is fixed in macOS 27.2; the tag [`webkit-wt-close-crash`](https://github.com/spotdemo4/h3/tree/webkit-wt-close-crash) reproduces it.
- Chrome has no `WebTransport.draining`, and Firefox ignores `WT_DRAIN_SESSION`, so only Safari tells the page about a drain.
- Firefox closes the QUIC connection right after a session closes. Await `WebTransportSession::closed()` to learn how the session ended.

## Maintenance

- `master` is upstream's `master` with the fork's commits on top. It is rebased onto upstream when upstream moves.
- A release is a `v<version>` tag, whose version must be the one in the workspace `Cargo.toml`, which all four crates share. The tag's workflow ([`.github/workflows/publish.yml`](.github/workflows/publish.yml)) publishes the crates to crates.io.

---

# h3

An async HTTP/3 implementation.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![CI](https://github.com/hyperium/h3/workflows/CI/badge.svg)](https://github.com/hyperium/h3/actions?query=workflow%3ACI)
[![Discord chat](https://img.shields.io/discord/500028886025895936.svg?logo=discord)](https://discord.gg/q5mVhMD)

This crate provides an [HTTP/3][spec] implementation that is generic over a provided QUIC transport. This allows the project to focus on just HTTP/3, while letting users pick their QUIC implementation based on their specific needs. It includes client and server APIs. Check the original [design][] for more details.

[spec]: https://www.rfc-editor.org/rfc/rfc9114
[design]: docs/PROPOSAL.md

## Status

The `h3` crate is still very experimental. While the client and servers do work, there may still be bugs. And the API could change as we continue to explore. That said, we eagerly welcome contributions, trying it out in test environments, and using at your own risk.

The eventual goal is to use `h3` as an internal dependency of [hyper][].

[hyper]: https://hyper.rs

### Duvet
This crate uses the [duvet crate][] to check compliance of the [spec][].  
The generated [report][] displays the current status of the requirements of the spec.  

Get more information about this tool in the [contributing][] document.

[duvet crate]: https://crates.io/crates/duvet
[spec]: https://www.rfc-editor.org/rfc/rfc9114
[report]: https://hyper.rs/h3/ci/compliance/report.html#/
[contributing]: CONTRIBUTING.md

## Features

* HTTP/3 client and server implementation
* Async only API
* QUIC transport abstraction via traits in the [`quic`](./h3/src/quic.rs) module
* Runtime independent (h3 does not spawn tasks and works with any runtime)
* Supported QUIC implementations to date are
  [Quinn](https://github.com/quinn-rs/quinn) ([h3-quinn](./h3-quinn/))
  , [s2n-quic](https://github.com/aws/s2n-quic)
  ([s2n-quic-h3](https://github.com/aws/s2n-quic/tree/main/quic/s2n-quic-h3))
  and [MsQuic](https://github.com/microsoft/msquic)
  ([h3-msquic-async](https://github.com/masa-koz/msquic-async-rs/tree/main/h3-msquic-async))

## Overview

* **h3** HTTP/3 implementation
* **h3-quinn** QUIC transport implementation based on [Quinn](https://github.com/quinn-rs/quinn/)

## Getting Started

The [examples](./examples) directory can help get started in two ways:

- There are ready-to-use `client` and `server` binaries to interact with _other_ HTTP/3 peers. Check the README in that directory.
- The source code of those examples can help teach how to use `h3` as either a client or a server.

### Server

You can find a full server example in [`examples/server.rs`](./examples/server.rs)

### Client

You can find a full client example in [`examples/client.rs`](./examples/client.rs)

## QUIC Generic

As mentioned, the goal of this library is to be generic over a QUIC implementation. To that effect, integrations with QUIC libraries exist:

- [`h3-quinn`](./h3-quinn/): in this same repository.
- [`s2n-quic-h3`](https://github.com/aws/s2n-quic/tree/main/quic/s2n-quic-h3)
- [`h3-msquic-async`](https://github.com/masa-koz/msquic-async-rs/tree/main/h3-msquic-async)

## Interoperability

This crate as well as the quic implementations are tested ([quinn](https://github.com/quinn-rs/quinn-interop), [s2n-quic](https://github.com/aws/s2n-quic/tree/main/scripts/interop), [MsQuic](https://github.com/microsoft/msquic/tree/main/src/tools/interop)) for interoperability and performance in the [quic-interop-runner](https://github.com/marten-seemann/quic-interop-runner).
You can see the results at (https://interop.seemann.io/).

## License

h3 is provided under the MIT license. See [LICENSE](LICENSE).
