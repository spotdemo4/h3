//! Stream priorities set on WebTransport streams and on requests that reach the session reach
//! the QUIC stream, and read back.

mod common;

use std::time::Duration;

use bytes::BytesMut;
use common::{setup, write_var};
use h3::quic::{BidiStream as _, SendStream as _};
use h3_webtransport::server::AcceptedBi;
use http::{Method, Request};
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn webtransport_streams_take_their_priority() {
    let setup = setup().await;
    let (mut send, _recv) = setup.conn.open_bi().await.unwrap();
    let mut header = BytesMut::new();
    write_var(&mut header, 0x41);
    write_var(&mut header, setup.stream.id().into_inner());
    send.write_all(&header).await.unwrap();

    let resolver = setup.session.accept_bi().await.unwrap().unwrap();
    let AcceptedBi::BidiStream(_, mut stream) =
        timeout(TIMEOUT, resolver.resolve()).await.unwrap().unwrap()
    else {
        panic!("expected a WebTransport stream");
    };
    assert_eq!(stream.priority(), Some(0));
    stream.set_priority(5);
    assert_eq!(stream.priority(), Some(5));
    let (mut send, _recv) = stream.split();
    send.set_priority(-3);
    assert_eq!(send.priority(), Some(-3));
}

#[tokio::test]
async fn request_streams_take_their_priority() {
    let mut setup = setup().await;
    let request = Request::builder()
        .method(Method::GET)
        .uri("https://localhost/other")
        .body(())
        .unwrap();
    let _client = setup.send_request.send_request(request).await.unwrap();
    let resolver = setup.session.accept_bi().await.unwrap().unwrap();
    let AcceptedBi::Request(_, stream) =
        timeout(TIMEOUT, resolver.resolve()).await.unwrap().unwrap()
    else {
        panic!("expected a request");
    };
    let (mut send, _recv) = stream.split();
    assert_eq!(send.priority(), Some(0));
    send.set_priority(7);
    assert_eq!(send.priority(), Some(7));
}
