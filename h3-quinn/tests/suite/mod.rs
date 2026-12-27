//! The tests, which run with each version of Quinn that h3-quinn supports.
//!
//! The root of each test crate chooses the version, by importing `h3_quinn` and `quinn`.

mod priority;
mod reset_at;

// Both versions export the same names
#[cfg(feature = "datagram")]
#[allow(unused_imports)]
use crate::h3_quinn::datagram::{RecvDatagramHandler, SendDatagramHandler};
#[allow(unused_imports)]
use crate::h3_quinn::{
    AcceptBi, AcceptUni, BidiStream, Connection, Endpoint, OpenBi, OpenStreams, OpenUni,
    RecvStream, SendStream, VarInt,
};

use std::{net::Ipv6Addr, sync::Arc};

use crate::quinn::{
    self,
    crypto::rustls::{QuicClientConfig, QuicServerConfig},
};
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
    #[allow(unused_mut)] // Upstream's Quinn needs it
    let mut client = quinn::Endpoint::client((Ipv6Addr::UNSPECIFIED, 0).into()).unwrap();
    client.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(client_crypto).unwrap(),
    )));
    let addr = server.local_addr().unwrap();
    let accepted = tokio::spawn(async move { server.accept().await.unwrap().await.unwrap() });
    let client_conn = client.connect(addr, "localhost").unwrap().await.unwrap();
    (client_conn, accepted.await.unwrap(), client)
}
