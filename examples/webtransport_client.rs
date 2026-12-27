//! A WebTransport client for `examples/webtransport_server.rs`.
//!
//! It establishes a session, then exercises each feature against the server, which echoes what
//! it receives:
//! - answers the bidirectional stream the server opens right after the session is established
//! - sends a datagram and waits for the echo
//! - sends a message on a bidirectional stream and reads the echo
//! - sends a message on a unidirectional stream and reads the echo on the one the server opens
//! - closes the session and waits for the server to close its side
use std::{path::PathBuf, sync::Arc, time::Duration};

use anyhow::{bail, Context, Result};
use bytes::Bytes;
use h3::ext::WebTransportDraft;
use h3_webtransport::client::{Connected, WebTransportSession};
use http::{HeaderMap, Uri};
use rustls::pki_types::{pem::PemObject, CertificateDer};
use structopt::StructOpt;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::timeout,
};
use tracing::{error, info};

// The trev-quinn fork, because WebTransport uses RESET_STREAM_AT, which upstream's Quinn lacks. With
// upstream's Quinn, use `h3_quinn` itself instead.
use ::h3_quinn::trev_quinn::{self as h3_quinn, quinn};

type Session = WebTransportSession<h3_quinn::Connection, Bytes>;

/// How long to wait for each reply from the server
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(StructOpt, Debug)]
#[structopt(name = "webtransport_client")]
struct Opt {
    #[structopt(
        long,
        help = "Certificate (PEM or DER) of a CA to trust in addition to the system's, such as \
                the ca.pem that ci/webtransport-interop/gen-certs.sh generates"
    )]
    pub ca: Option<PathBuf>,

    #[structopt(
        long,
        use_delimiter = true,
        default_value = "02,07,13,15,17",
        parse(try_from_str = parse_draft),
        help = "WebTransport drafts to advertise: 02, 07, 13, 15 and/or 17"
    )]
    pub drafts: Vec<WebTransportDraft>,

    #[structopt(default_value = "https://localhost:4433/")]
    pub uri: Uri,
}

fn parse_draft(s: &str) -> Result<WebTransportDraft, String> {
    Ok(match s {
        "02" => WebTransportDraft::Draft02,
        "07" => WebTransportDraft::Draft07,
        "13" => WebTransportDraft::Draft13,
        "15" => WebTransportDraft::Draft15,
        "17" => WebTransportDraft::Draft17,
        _ => return Err(format!("unknown WebTransport draft {s}")),
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();

    let opt = Opt::from_args();

    // 1. Look up the server and open a QUIC connection

    if opt.uri.scheme() != Some(&http::uri::Scheme::HTTPS) {
        bail!("uri scheme must be 'https'");
    }
    let auth = opt.uri.authority().context("uri must have a host")?.clone();
    // An IPv6 host comes in brackets, which the lookup and the TLS server name don't take.
    let host = auth.host().trim_start_matches('[').trim_end_matches(']');
    let addr = tokio::net::lookup_host((host, auth.port_u16().unwrap_or(443)))
        .await?
        .next()
        .context("dns found no addresses")?;
    info!("DNS lookup for {}: {addr}", opt.uri);

    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    for cert in native.certs {
        if let Err(err) = roots.add(cert) {
            error!("failed to parse trust anchor: {err}");
        }
    }
    for err in native.errors {
        error!("couldn't load default trust roots: {err}");
    }
    if let Some(ca) = &opt.ca {
        let bytes = std::fs::read(ca).with_context(|| format!("reading {}", ca.display()))?;
        let cert =
            CertificateDer::from_pem_slice(&bytes).unwrap_or_else(|_| CertificateDer::from(bytes));
        roots.add(cert).context("failed to parse --ca")?;
    }

    // rustls deprecated its ring provider for lacking post-quantum key exchange, but
    // the examples keep using ring like the rest of the workspace.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls_config.alpn_protocols = vec![b"h3".to_vec()];

    let mut endpoint = quinn::Endpoint::client("[::]:0".parse().unwrap())?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls_config)?,
    )));
    let conn = endpoint.connect(addr, host)?.await?;
    info!("QUIC connection established");

    // 2. Build an HTTP/3 connection that supports WebTransport, and establish a session on it.
    //    The session takes over the connection, so nothing else needs to drive it.

    let (conn, send_request) = h3::client::builder()
        .enable_webtransport(true)
        .enable_datagram(true)
        .webtransport_drafts(opt.drafts)
        .build::<_, _, Bytes>(h3_quinn::Connection::new(conn))
        .await?;

    let session =
        match WebTransportSession::connect(conn, send_request, opt.uri.clone(), HeaderMap::new())
            .await?
        {
            Connected::Session(session) => Arc::new(session),
            Connected::Rejected { response, .. } => {
                bail!("the server rejected the session: {}", response.status())
            }
        };
    info!(
        "Established a session using {:?}, response: {:?}",
        session.draft(),
        session.response()
    );

    // 3. Answer the streams the server opens, for as long as the session lasts. Accepting
    //    bidirectional streams also reads the connection's control stream.

    let accept = tokio::spawn({
        let session = session.clone();
        async move {
            loop {
                match session.accept_bi().await {
                    Ok(Some((_, stream))) => {
                        tokio::spawn(async move {
                            if let Err(err) = answer_server_stream(stream).await {
                                error!("server-initiated stream failed: {err:?}");
                            }
                        });
                    }
                    Ok(None) => break,
                    Err(err) => {
                        info!("Stopped accepting streams: {err}");
                        break;
                    }
                }
            }
        }
    });

    // 4. Exercise the session; then close it either way

    let result = exercise(&session).await;
    if let Err(err) = &result {
        error!("{err:?}");
    }

    let (code, reason) = match &result {
        Ok(()) => (0, "done"),
        Err(_) => (1, "failed"),
    };
    info!("Closing the session");
    session.close(code, reason).await?;
    // Closing the connection right away could lose the close, so wait for the server to respond.
    match timeout(TIMEOUT, session.closed()).await {
        Ok(outcome) => info!("Session closed: {outcome:?}"),
        Err(_) => error!("The server didn't close its side of the session"),
    }

    accept.abort();
    let _ = accept.await;
    drop(session);
    endpoint.wait_idle().await;

    result
}

async fn exercise(session: &Session) -> Result<()> {
    let session_id = session.session_id();

    // Datagrams can be lost, so this only waits a while for the echo.
    session
        .datagram_sender()
        .send_datagram(Bytes::from_static(b"hello datagram"))?;
    match timeout(TIMEOUT, session.datagram_reader().read_datagram()).await {
        Ok(datagram) => info!("Datagram echoed: {:?}", datagram?.into_payload()),
        Err(_) => error!("No datagram echo; it may have been lost"),
    }

    let stream = session.open_bi(session_id).await?;
    let echo = timeout(TIMEOUT, send_and_read(stream, b"hello bidi"))
        .await
        .context("waiting for the bidirectional echo")??;
    info!("Bidirectional stream echoed: {:?}", Bytes::from(echo));

    let mut send = session.open_uni(session_id).await?;
    send.write_all(b"hello uni").await?;
    send.shutdown().await?;
    let (_, mut recv) = timeout(TIMEOUT, session.accept_uni())
        .await
        .context("waiting for the unidirectional echo")??
        .context("no unidirectional echo")?;
    let mut echo = Vec::new();
    timeout(TIMEOUT, recv.read_to_end(&mut echo))
        .await
        .context("reading the unidirectional echo")??;
    info!("Unidirectional stream echoed: {:?}", Bytes::from(echo));

    Ok(())
}

/// Sends `message`, finishes the sending side and reads the reply to its end.
async fn send_and_read<S>(mut stream: S, message: &[u8]) -> Result<Vec<u8>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    stream.write_all(message).await?;
    stream.shutdown().await?;
    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).await?;
    Ok(reply)
}

/// Reads what the server sends on a stream it opened, and replies.
async fn answer_server_stream<S>(mut stream: S) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut message = Vec::new();
    stream.read_to_end(&mut message).await?;
    info!(
        "Server opened a stream: {:?}",
        String::from_utf8_lossy(&message)
    );
    stream.write_all(b"Hello from the client").await?;
    stream.shutdown().await?;
    Ok(())
}
