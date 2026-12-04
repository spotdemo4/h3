//! Stream priorities reach the Quinn stream.

use std::{net::Ipv6Addr, sync::Arc};

use bytes::Bytes;
use h3::quic::{BidiStream as _, OpenStreams as _, SendStream as _};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// A connected client and server Quinn connection.
async fn connection() -> (quinn::Connection, quinn::Connection, quinn::Endpoint) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let key = PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into());
    let cert = CertificateDer::from(cert.cert);
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_crypto = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    let server = quinn::Endpoint::server(
        quinn::ServerConfig::with_crypto(Arc::new(
            QuicServerConfig::try_from(server_crypto).unwrap(),
        )),
        (Ipv6Addr::LOCALHOST, 0).into(),
    )
    .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let client_crypto = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut client = quinn::Endpoint::client((Ipv6Addr::UNSPECIFIED, 0).into()).unwrap();
    client.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(client_crypto).unwrap(),
    )));
    let addr = server.local_addr().unwrap();
    let accepted = tokio::spawn(async move { server.accept().await.unwrap().await.unwrap() });
    let client_conn = client.connect(addr, "localhost").unwrap().await.unwrap();
    (client_conn, accepted.await.unwrap(), client)
}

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
