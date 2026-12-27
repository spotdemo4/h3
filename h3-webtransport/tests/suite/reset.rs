//! Resetting a WebTransport stream still delivers its header, which assigns it to the session, if
//! Quinn supports `RESET_STREAM_AT`. Otherwise the peer never learns of a stream that is reset
//! before its header arrives.
//!
//! The streams are reset before anything was sent, since the connection only gets to run at an
//! `await` that has to wait.

use std::time::Duration;

use super::client::{connect, Pair};
use crate::SUPPORTS_RESET_AT;
use h3::quic::{BidiStream as _, RecvStream, SendStream as _, StreamErrorIncoming};
use h3_webtransport::{server::AcceptedBi, WT_SESSION_GONE};
use tokio::{io::AsyncWriteExt, time::timeout};

const TIMEOUT: Duration = Duration::from_secs(5);
/// How long to wait for a stream that is not expected to arrive
const LOST: Duration = Duration::from_millis(200);

/// What a stream delivers before it is reset, and the error code of the reset
async fn read_to_reset(mut stream: impl RecvStream) -> (Vec<u8>, u64) {
    use bytes::Buf;
    let mut received = Vec::new();
    loop {
        let data = timeout(TIMEOUT, std::future::poll_fn(|cx| stream.poll_data(cx))).await;
        match data.unwrap() {
            Ok(Some(mut data)) => {
                received.extend_from_slice(&data.copy_to_bytes(data.remaining()));
            }
            Ok(None) => panic!("the stream was finished"),
            Err(StreamErrorIncoming::StreamTerminated { error_code }) => {
                return (received, error_code)
            }
            Err(error) => panic!("{error:?}"),
        }
    }
}

/// Checks the next unidirectional stream that the server accepts
async fn expect_uni(pair: &Pair, data: &[u8], code: u64) {
    if SUPPORTS_RESET_AT {
        let accepted = timeout(TIMEOUT, pair.server.accept_uni()).await;
        let (id, stream) = accepted.unwrap().unwrap().unwrap();
        assert_eq!(id, pair.server.session_id());
        assert_eq!(read_to_reset(stream).await, (data.to_vec(), code));
    } else {
        assert!(timeout(LOST, pair.server.accept_uni()).await.is_err());
    }
}

#[tokio::test]
async fn reset_uni_stream_reaches_the_session() {
    let pair = connect().await;
    let session_id = pair.client.session_id();
    let mut stream = pair.client.open_uni(session_id).await.unwrap();
    stream.write_all(b"payload").await.unwrap();
    stream.reset(42);
    expect_uni(&pair, b"", 42).await;
}

#[tokio::test]
async fn reset_at_does_not_count_the_header() {
    let pair = connect().await;
    let session_id = pair.client.session_id();
    let mut stream = pair.client.open_uni(session_id).await.unwrap();
    stream.write_all(b"payload").await.unwrap();
    stream.reset_at(42, 3);
    expect_uni(&pair, b"pay", 42).await;
}

#[tokio::test]
async fn split_bidi_stream_keeps_the_header_length() {
    let pair = connect().await;
    let session_id = pair.client.session_id();
    let stream = pair.client.open_bi(session_id).await.unwrap();
    let (mut send, _recv) = stream.split();
    send.write_all(b"payload").await.unwrap();
    send.reset_at(42, 3);

    if !SUPPORTS_RESET_AT {
        return;
    }
    let resolver = timeout(TIMEOUT, pair.server.accept_bi()).await;
    let resolver = resolver.unwrap().unwrap().unwrap();
    let AcceptedBi::BidiStream(id, stream) = resolver.resolve().await.unwrap() else {
        panic!("expected a WebTransport stream");
    };
    assert_eq!(id, session_id);
    assert_eq!(read_to_reset(stream).await, (b"pay".to_vec(), 42));
}

/// The accepting side sends no header, so nothing is added to its reliable size
#[tokio::test]
async fn accepted_bidi_stream_has_no_header() {
    let pair = connect().await;
    let session_id = pair.client.session_id();
    let client_stream = pair.client.open_bi(session_id).await.unwrap();
    let resolver = timeout(TIMEOUT, pair.server.accept_bi()).await;
    let resolver = resolver.unwrap().unwrap().unwrap();
    let AcceptedBi::BidiStream(_, mut stream) = resolver.resolve().await.unwrap() else {
        panic!("expected a WebTransport stream");
    };
    stream.write_all(b"payload").await.unwrap();
    stream.reset_at(42, 3);

    let expected: &[u8] = if SUPPORTS_RESET_AT { b"pay" } else { b"" };
    assert_eq!(read_to_reset(client_stream).await, (expected.to_vec(), 42));
}

#[tokio::test]
async fn streams_of_a_closed_session_deliver_their_header() {
    let pair = connect().await;
    let session_id = pair.client.session_id();
    let mut stream = pair.client.open_uni(session_id).await.unwrap();
    stream.write_all(b"payload").await.unwrap();
    pair.client.close(0, "").await.unwrap();
    drop(stream);
    expect_uni(&pair, b"", WT_SESSION_GONE).await;
}
