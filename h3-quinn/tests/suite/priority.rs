//! Stream priorities reach the Quinn stream.

use super::connection;
use crate::h3_quinn;
use bytes::Bytes;
use h3::quic::{BidiStream as _, OpenStreams as _, SendStream as _};

#[tokio::test]
async fn set_priority_reaches_the_quinn_stream() {
    let (client, _server, _endpoint) = connection().await;
    let mut conn = h3_quinn::Connection::new(client);
    let mut stream: h3_quinn::BidiStream<Bytes> =
        std::future::poll_fn(|cx| conn.poll_open_bidi(cx))
            .await
            .unwrap();
    stream.set_priority(3);
    let (mut send, _recv) = stream.split();
    assert_eq!(send.priority(), Some(3));
    send.set_priority(-7);
    assert_eq!(send.priority(), Some(-7));
}
