//! A WebTransport session between an h3-webtransport client and an h3-webtransport server.

use crate::{h3_quinn, quinn};
use std::{sync::Arc, time::Duration};

use super::common::{endpoints, server_h3, write_var};
use bytes::{Bytes, BytesMut};
use h3::{
    error::StreamError,
    ext::{Protocol, WebTransportDraft},
};
use h3_webtransport::{
    client::{self, Connected},
    server::{self, Accepted, AcceptedBi, CloseInfo},
};
use http::{HeaderMap, HeaderValue, Response, StatusCode};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(5);

type ServerSession = server::WebTransportSession<h3_quinn::Connection, Bytes>;
type ClientSession = client::WebTransportSession<h3_quinn::Connection, Bytes>;
type ClientConnected = Connected<h3_quinn::Connection, Bytes>;

pub struct Pair {
    pub server: Arc<ServerSession>,
    /// The CONNECT request as the server received it
    request: http::Request<()>,
    pub client: Arc<ClientSession>,
    /// The server's QUIC connection, to open streams that h3-webtransport would not
    server_conn: quinn::Connection,
    // Keep the client alive
    _client: quinn::Endpoint,
}

fn info(code: u32, reason: &str) -> CloseInfo {
    CloseInfo {
        code,
        reason: reason.into(),
    }
}

/// Builds the client's HTTP/3 connection with WebTransport enabled
async fn client_h3(
    conn: quinn::Connection,
    drafts: &[WebTransportDraft],
) -> (
    h3::client::Connection<h3_quinn::Connection, Bytes>,
    h3::client::SendRequest<h3_quinn::OpenStreams, Bytes>,
) {
    h3::client::builder()
        .enable_webtransport(true)
        .enable_datagram(true)
        .webtransport_drafts(drafts.iter().copied())
        .build::<_, _, Bytes>(h3_quinn::Connection::new(conn))
        .await
        .unwrap()
}

/// Connects a client to a server that responds to the CONNECT request with `respond`
async fn connect_to<F, Fut>(
    client_drafts: &[WebTransportDraft],
    request_headers: HeaderMap,
    respond: F,
) -> (Result<ClientConnected, StreamError>, quinn::Endpoint)
where
    F: FnOnce(quinn::Connection) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (server, client) = endpoints();
    let addr = server.local_addr().unwrap();
    tokio::spawn(async move {
        let conn = server.accept().await.unwrap().await.unwrap();
        respond(conn).await;
    });

    let conn = client.connect(addr, "localhost").unwrap().await.unwrap();
    let (conn, send_request) = client_h3(conn, client_drafts).await;
    let uri = format!("https://localhost:{}/path", addr.port())
        .parse()
        .unwrap();
    let connected =
        client::WebTransportSession::connect(conn, send_request, uri, request_headers).await;
    (connected, client)
}

async fn connect_with(
    server_drafts: &[WebTransportDraft],
    client_drafts: &[WebTransportDraft],
    request_headers: HeaderMap,
    response_headers: HeaderMap,
) -> Pair {
    let server_drafts = server_drafts.to_vec();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (connected, endpoint) = connect_to(client_drafts, request_headers, |conn| async move {
        let quic_conn = conn.clone();
        let mut conn = server_h3(conn, server_drafts).await;
        let (request, stream) = conn
            .accept()
            .await
            .unwrap()
            .unwrap()
            .resolve_request()
            .await
            .unwrap();
        let Accepted::Session(session) =
            server::WebTransportSession::accept(request.clone(), stream, conn, response_headers)
                .await
                .unwrap()
        else {
            panic!("not a WebTransport request");
        };
        let _ = tx.send((session, request, quic_conn));
    })
    .await;

    let Connected::Session(client) = connected.unwrap() else {
        panic!("the server rejected the session");
    };
    let (server, request, server_conn) = timeout(TIMEOUT, rx).await.unwrap().unwrap();
    Pair {
        server: Arc::new(server),
        request,
        client: Arc::new(client),
        server_conn,
        _client: endpoint,
    }
}

pub async fn connect() -> Pair {
    connect_with(
        &WebTransportDraft::ALL,
        &WebTransportDraft::ALL,
        HeaderMap::new(),
        HeaderMap::new(),
    )
    .await
}

#[tokio::test]
async fn negotiates_the_latest_common_draft() {
    let pair = connect().await;
    assert_eq!(pair.client.draft(), WebTransportDraft::Draft17);
    assert_eq!(pair.server.draft(), WebTransportDraft::Draft17);
    assert_eq!(pair.client.session_id(), pair.server.session_id());
    assert_eq!(pair.client.response().status(), StatusCode::OK);
}

#[tokio::test]
async fn connects_with_each_draft() {
    for draft in WebTransportDraft::ALL {
        let pair = connect_with(&[draft], &[draft], HeaderMap::new(), HeaderMap::new()).await;
        assert_eq!(pair.client.draft(), draft);
        assert_eq!(pair.server.draft(), draft);

        let protocol = pair.request.extensions().get::<Protocol>().copied();
        let expected = if draft >= WebTransportDraft::Draft15 {
            Protocol::WEB_TRANSPORT_H3
        } else {
            Protocol::WEB_TRANSPORT
        };
        assert_eq!(protocol, Some(expected), "{draft:?}");

        let draft02 = pair.request.headers().get("sec-webtransport-http3-draft02");
        if draft == WebTransportDraft::Draft02 {
            assert_eq!(draft02.unwrap(), "1");
            assert_eq!(
                pair.client
                    .response()
                    .headers()
                    .get("sec-webtransport-http3-draft")
                    .unwrap(),
                "draft02"
            );
        } else {
            assert!(draft02.is_none(), "{draft:?}");
        }
    }
}

#[tokio::test]
async fn exchanges_headers() {
    let mut request_headers = HeaderMap::new();
    request_headers.insert(
        "wt-available-protocols",
        HeaderValue::from_static("\"a\", \"b\""),
    );
    // Follows the negotiated draft instead
    request_headers.insert(
        "sec-webtransport-http3-draft02",
        HeaderValue::from_static("1"),
    );
    let mut response_headers = HeaderMap::new();
    response_headers.insert("wt-protocol", HeaderValue::from_static("\"b\""));

    let pair = connect_with(
        &WebTransportDraft::ALL,
        &WebTransportDraft::ALL,
        request_headers,
        response_headers,
    )
    .await;
    let headers = pair.request.headers();
    assert_eq!(
        headers.get("wt-available-protocols").unwrap(),
        "\"a\", \"b\""
    );
    assert!(headers.get("sec-webtransport-http3-draft02").is_none());
    assert_eq!(
        pair.client.response().headers().get("wt-protocol").unwrap(),
        "\"b\""
    );
}

#[tokio::test]
async fn streams_from_the_client() {
    let pair = connect().await;
    let session_id = pair.client.session_id();

    let mut bi = pair.client.open_bi(session_id).await.unwrap();
    bi.write_all(b"ping").await.unwrap();
    bi.shutdown().await.unwrap();

    let resolver = timeout(TIMEOUT, pair.server.accept_bi())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let AcceptedBi::BidiStream(id, mut server_bi) = resolver.resolve().await.unwrap() else {
        panic!("not a WebTransport stream");
    };
    assert_eq!(id, session_id);
    let mut data = Vec::new();
    server_bi.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"ping");
    server_bi.write_all(b"pong").await.unwrap();
    server_bi.shutdown().await.unwrap();

    let mut data = Vec::new();
    timeout(TIMEOUT, bi.read_to_end(&mut data))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, b"pong");

    let mut uni = pair.client.open_uni(session_id).await.unwrap();
    uni.write_all(b"one way").await.unwrap();
    uni.shutdown().await.unwrap();

    let (id, mut server_uni) = timeout(TIMEOUT, pair.server.accept_uni())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(id, session_id);
    let mut data = Vec::new();
    server_uni.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"one way");
}

#[tokio::test]
async fn streams_from_the_server() {
    let pair = connect().await;
    let session_id = pair.server.session_id();

    let mut bi = pair.server.open_bi(session_id).await.unwrap();
    bi.write_all(b"ping").await.unwrap();
    bi.shutdown().await.unwrap();

    let (id, mut client_bi) = timeout(TIMEOUT, pair.client.accept_bi())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(id, session_id);
    let mut data = Vec::new();
    client_bi.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"ping");
    client_bi.write_all(b"pong").await.unwrap();
    client_bi.shutdown().await.unwrap();

    let mut data = Vec::new();
    timeout(TIMEOUT, bi.read_to_end(&mut data))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data, b"pong");

    let mut uni = pair.server.open_uni(session_id).await.unwrap();
    uni.write_all(b"one way").await.unwrap();
    uni.shutdown().await.unwrap();

    let (id, mut client_uni) = timeout(TIMEOUT, pair.client.accept_uni())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(id, session_id);
    let mut data = Vec::new();
    client_uni.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"one way");
}

#[tokio::test]
async fn datagrams() {
    let pair = connect().await;

    pair.client
        .datagram_sender()
        .send_datagram(Bytes::from_static(b"to server"))
        .unwrap();
    let datagram = timeout(TIMEOUT, pair.server.datagram_reader().read_datagram())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(datagram.into_payload(), "to server");

    pair.server
        .datagram_sender()
        .send_datagram(Bytes::from_static(b"to client"))
        .unwrap();
    let datagram = timeout(TIMEOUT, pair.client.datagram_reader().read_datagram())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(datagram.into_payload(), "to client");
}

#[tokio::test]
async fn client_closes() {
    let pair = connect().await;
    let server = pair.server.clone();
    let server_closed = tokio::spawn(async move { server.closed().await });

    pair.client.close(5, "bye").await.unwrap();
    let outcome = timeout(TIMEOUT, server_closed).await.unwrap().unwrap();
    assert_eq!(outcome.unwrap(), info(5, "bye"));
    let outcome = timeout(TIMEOUT, pair.client.closed()).await.unwrap();
    assert_eq!(outcome.unwrap(), info(5, "bye"));

    let session_id = pair.client.session_id();
    assert!(pair.client.open_bi(session_id).await.is_err());
    assert!(pair.client.open_uni(session_id).await.is_err());
}

#[tokio::test]
async fn server_closes() {
    let pair = connect().await;
    let client = pair.client.clone();
    let client_closed = tokio::spawn(async move { client.closed().await });

    pair.server.close(6, "done").await.unwrap();
    let outcome = timeout(TIMEOUT, client_closed).await.unwrap().unwrap();
    assert_eq!(outcome.unwrap(), info(6, "done"));
    let outcome = timeout(TIMEOUT, pair.server.closed()).await.unwrap();
    assert_eq!(outcome.unwrap(), info(6, "done"));
}

#[tokio::test]
async fn both_drain() {
    let pair = connect().await;

    pair.server.drain().await.unwrap();
    timeout(TIMEOUT, pair.client.draining()).await.unwrap();

    pair.client.drain().await.unwrap();
    timeout(TIMEOUT, pair.server.draining()).await.unwrap();

    // The session stays open
    assert!(timeout(Duration::from_millis(100), pair.client.closed())
        .await
        .is_err());
}

#[tokio::test]
async fn rejected() {
    let (connected, _endpoint) = connect_to(&WebTransportDraft::ALL, HeaderMap::new(), |conn| {
        async move {
            let mut conn = server_h3(conn, WebTransportDraft::ALL.to_vec()).await;
            let (_, mut stream) = conn
                .accept()
                .await
                .unwrap()
                .unwrap()
                .resolve_request()
                .await
                .unwrap();
            stream
                .send_response(
                    Response::builder()
                        .status(StatusCode::NOT_FOUND)
                        .body(())
                        .unwrap(),
                )
                .await
                .unwrap();
            stream.finish().await.unwrap();
            // Keep the connection open until the client is done
            let _ = conn.accept().await;
        }
    })
    .await;

    let Connected::Rejected {
        response,
        mut stream,
        ..
    } = connected.unwrap()
    else {
        panic!("the session was established");
    };
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(stream.recv_data().await.unwrap().is_none());
}

#[tokio::test]
async fn server_without_webtransport() {
    let (connected, _endpoint) = connect_to(
        &WebTransportDraft::ALL,
        HeaderMap::new(),
        |conn| async move {
            let mut conn = h3::server::builder()
                .build::<_, Bytes>(h3_quinn::Connection::new(conn))
                .await
                .unwrap();
            let _ = conn.accept().await;
        },
    )
    .await;

    let err = connected.err().expect("connecting should fail");
    assert!(matches!(err, StreamError::ConnectionError(_)), "{err:?}");
}

#[tokio::test]
async fn no_common_draft() {
    let (connected, _endpoint) = connect_to(
        &[WebTransportDraft::Draft02],
        HeaderMap::new(),
        |conn| async move {
            let mut conn = server_h3(conn, vec![WebTransportDraft::Draft17]).await;
            let _ = conn.accept().await;
        },
    )
    .await;

    let err = connected.err().expect("connecting should fail");
    assert!(err.to_string().contains("no webtransport draft"), "{err:?}");
}

/// Opens a WebTransport bidirectional stream from the server with raw QUIC, sending only the first
/// `sent` bytes of its header.
async fn open_raw_bi(pair: &Pair, sent: usize) -> (quinn::SendStream, Bytes) {
    let mut header = BytesMut::new();
    // WEBTRANSPORT_STREAM, then the session ID
    write_var(&mut header, 0x41);
    write_var(&mut header, u64::from(pair.client_session_id()));
    let header = header.freeze();
    let (mut send, _recv) = pair.server_conn.open_bi().await.unwrap();
    send.write_all(&header[..sent]).await.unwrap();
    (send, header.slice(sent..))
}

impl Pair {
    fn client_session_id(&self) -> u32 {
        // The session is on the first bidirectional stream the client opened.
        0
    }
}

#[tokio::test]
async fn accept_bi_is_cancel_safe() {
    let pair = connect().await;
    // The stream reaches the client, but its header is incomplete.
    let (mut send, rest) = open_raw_bi(&pair, 1).await;
    assert!(
        timeout(Duration::from_millis(200), pair.client.accept_bi())
            .await
            .is_err(),
        "the header is incomplete"
    );

    // Cancelling accept_bi above must not lose the stream.
    send.write_all(&rest).await.unwrap();
    send.write_all(b"after cancel").await.unwrap();
    send.finish().unwrap();
    let (_, mut stream) = timeout(TIMEOUT, pair.client.accept_bi())
        .await
        .expect("the stream was lost")
        .unwrap()
        .unwrap();
    let mut data = Vec::new();
    stream.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"after cancel");
}

#[tokio::test]
async fn slow_stream_does_not_hold_up_others() {
    let pair = connect().await;
    let (_slow, _) = open_raw_bi(&pair, 1).await;
    let client = pair.client.clone();
    let accept = tokio::spawn(async move { client.accept_bi().await });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let session_id = pair.server.session_id();
    let mut fast = pair.server.open_bi(session_id).await.unwrap();
    fast.write_all(b"fast").await.unwrap();
    fast.shutdown().await.unwrap();

    let (_, mut stream) = timeout(TIMEOUT, accept)
        .await
        .expect("held up by the slow stream")
        .unwrap()
        .unwrap()
        .unwrap();
    let mut data = Vec::new();
    stream.read_to_end(&mut data).await.unwrap();
    assert_eq!(data, b"fast");
}

#[tokio::test]
async fn client_accept_uni_while_another_task_accepts_bi() {
    let pair = connect().await;
    let client = pair.client.clone();
    let uni = tokio::spawn(async move { client.accept_uni().await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Polled last, so h3-quinn's waker for incoming streams is this task's.
    let client = pair.client.clone();
    let _bi = tokio::spawn(async move { client.accept_bi().await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut send = pair
        .server
        .open_uni(pair.server.session_id())
        .await
        .unwrap();
    send.write_all(b"one way").await.unwrap();
    send.shutdown().await.unwrap();
    timeout(TIMEOUT, uni)
        .await
        .expect("accept_uni was never woken")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn server_accept_uni_while_another_task_accepts_bi() {
    let pair = connect().await;
    let server = pair.server.clone();
    let uni = tokio::spawn(async move { server.accept_uni().await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let server = pair.server.clone();
    let _bi = tokio::spawn(async move { server.accept_bi().await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut send = pair
        .client
        .open_uni(pair.client.session_id())
        .await
        .unwrap();
    send.write_all(b"one way").await.unwrap();
    send.shutdown().await.unwrap();
    timeout(TIMEOUT, uni)
        .await
        .expect("accept_uni was never woken")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn uni_streams_are_accepted_in_order() {
    let pair = connect().await;
    let session_id = pair.server.session_id();
    for message in [b"first", b"secnd"] {
        let mut send = pair.server.open_uni(session_id).await.unwrap();
        send.write_all(message).await.unwrap();
        send.shutdown().await.unwrap();
    }
    // Let both arrive and be buffered before accepting either.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let client = pair.client.clone();
    let bi = tokio::spawn(async move { client.accept_bi().await.map(|_| ()) });
    tokio::time::sleep(Duration::from_millis(200)).await;
    bi.abort();

    for expected in [b"first", b"secnd"] {
        let (_, mut recv) = timeout(TIMEOUT, pair.client.accept_uni())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let mut data = Vec::new();
        recv.read_to_end(&mut data).await.unwrap();
        assert_eq!(&data, expected);
    }
}
