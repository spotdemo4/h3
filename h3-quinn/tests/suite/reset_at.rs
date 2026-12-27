//! `SendStream::reset_at` delivers the start of the stream if Quinn supports it, and otherwise
//! resets the stream like `SendStream::reset`.

use std::{future::poll_fn, time::Duration};

use super::connection;
use crate::{h3_quinn, quinn, SUPPORTS_RESET_AT};
use bytes::Bytes;
use h3::quic::{OpenStreams as _, SendStream as _, SendStreamUnframed as _};
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(5);

/// Writes `data` on a stream, resets it and returns what the peer reads before the reset, and the
/// error code of the reset.
///
/// The connection sends nothing before the reset, since it only gets to run at an `await`.
async fn read_after(
    data: &'static [u8],
    reset: impl FnOnce(&mut h3_quinn::SendStream<Bytes>),
) -> (Vec<u8>, u64) {
    let (client, server, _endpoint) = connection().await;
    let mut conn = h3_quinn::Connection::new(client);
    let mut stream: h3_quinn::SendStream<Bytes> =
        poll_fn(|cx| conn.poll_open_send(cx)).await.unwrap();
    let mut buf = data;
    while !buf.is_empty() {
        poll_fn(|cx| stream.poll_send(cx, &mut buf)).await.unwrap();
    }
    reset(&mut stream);

    timeout(TIMEOUT, async {
        let mut recv = server.accept_uni().await.unwrap();
        let mut received = Vec::new();
        loop {
            match recv.read_chunk(usize::MAX, true).await {
                Ok(Some(chunk)) => received.extend_from_slice(&chunk.bytes),
                Ok(None) => panic!("the stream was finished"),
                Err(error) => return (received, reset_code(error)),
            }
        }
    })
    .await
    .unwrap()
}

/// The variant for a reset differs between the versions of Quinn, but not its message
fn reset_code(error: quinn::ReadError) -> u64 {
    let message = error.to_string();
    let code = message.strip_prefix("stream reset by peer: error ");
    code.and_then(|code| code.parse().ok()).expect(&message)
}

fn expected(data: &[u8]) -> Vec<u8> {
    if SUPPORTS_RESET_AT { data } else { b"" }.to_vec()
}

#[tokio::test]
async fn delivers_the_reliable_size() {
    let read = read_after(b"header, payload", |stream| stream.reset_at(7, 6)).await;
    assert_eq!(read, (expected(b"header"), 7));
}

#[tokio::test]
async fn delivers_what_was_written_if_the_reliable_size_is_larger() {
    let read = read_after(b"head", |stream| stream.reset_at(7, 6)).await;
    assert_eq!(read, (expected(b"head"), 7));
}

#[tokio::test]
async fn a_second_reset_can_lower_but_not_raise_the_reliable_size() {
    let read = read_after(b"header, payload", |stream| {
        stream.reset_at(7, 6);
        stream.reset_at(7, 10);
        // The code of the first reset stays
        stream.reset_at(8, 6);
    })
    .await;
    assert_eq!(read, (expected(b"header"), 7));

    let read = read_after(b"header, payload", |stream| {
        stream.reset_at(7, 6);
        stream.reset_at(7, 4);
    })
    .await;
    assert_eq!(read, (expected(b"head"), 7));
}

#[tokio::test]
async fn reset_delivers_nothing() {
    let read = read_after(b"header, payload", |stream| stream.reset(7)).await;
    assert_eq!(read, (Vec::new(), 7));
}
