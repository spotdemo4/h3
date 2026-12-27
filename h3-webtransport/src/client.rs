//! Provides the client side WebTransport session

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use bytes::{Buf, Bytes};
use futures_util::{future::poll_fn, Future};
use h3::{
    client::{Connection, RequestStream, SendRequest},
    error::{internal_error::InternalConnectionError, Code, ConnectionError, StreamError},
    ext::{Protocol, WebTransportDraft},
    frame::{FrameStream, FrameStreamError},
    proto::frame::Frame,
    quic::{self, OpenStreams, StreamErrorIncoming, StreamId},
    stream::BufRecvStream,
    webtransport::SessionId,
    ConnectionState, SharedState,
};
use h3_datagram::{
    datagram_handler::{DatagramReader, DatagramSender, HandleDatagramsExt},
    quic_traits,
};
use http::{HeaderMap, HeaderValue, Method, Request, Response, Uri};

use crate::{
    session::{self, Acceptors, ConnectStream},
    state::SessionState,
    stream::{BidiStream, RecvStream},
};

pub use crate::session::{OpenBi, OpenUni};
pub use crate::state::{CloseInfo, SessionError};

/// The outcome of [`WebTransportSession::connect`]
#[allow(clippy::large_enum_variant)]
pub enum Connected<C, B>
where
    C: quic::Connection<B> + quic_traits::DatagramConnectionExt<B>,
    C::BidiStream: quic::BidiStream<B>,
    Connection<C, B>: HandleDatagramsExt<C, B>,
    B: Buf,
{
    /// The server responded with a `2xx` status, which established the session.
    Session(WebTransportSession<C, B>),
    /// The server responded with another status, which rejected the session.
    ///
    /// The response, the stream of the request and the connection are handed back, so the
    /// caller can read the rest of the response and keep using the connection.
    Rejected {
        /// The server's response
        response: Response<()>,
        /// The stream of the CONNECT request
        stream: RequestStream<C::BidiStream, B>,
        /// The HTTP/3 connection
        conn: Connection<C, B>,
        /// The sender of the HTTP/3 connection
        send_request: SendRequest<C::OpenStreams, B>,
    },
}

/// A bidirectional stream that the server opened, and the session it belongs to
type AcceptedBi<C, B> = Option<(SessionId, BidiStream<<C as OpenStreams<B>>::BidiStream, B>)>;

type ConnectSendStream<C, B> =
    RequestStream<<<C as OpenStreams<B>>::BidiStream as quic::BidiStream<B>>::SendStream, B>;
type ConnectRecvStream<C, B> =
    RequestStream<<<C as OpenStreams<B>>::BidiStream as quic::BidiStream<B>>::RecvStream, B>;

/// WebTransport session driver for a client.
///
/// Maintains the session using the underlying HTTP/3 connection, which it takes over: it reads
/// the connection's control stream and accepts the streams the server opens.
///
/// Similar to [`h3::client::Connection`](https://docs.rs/trev-h3/latest/h3/client/struct.Connection.html) it is generic over the QUIC implementation and Buffer.
pub struct WebTransportSession<C, B>
where
    C: quic::Connection<B> + quic_traits::DatagramConnectionExt<B>,
    C::BidiStream: quic::BidiStream<B>,
    Connection<C, B>: HandleDatagramsExt<C, B>,
    B: Buf,
{
    // See: https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3/#section-2-3
    session_id: SessionId,
    /// The underlying HTTP/3 connection
    conn: Mutex<Connection<C, B>>,
    /// Dropping the last sender closes the connection, so the session keeps one.
    _send_request: Mutex<SendRequest<C::OpenStreams, B>>,
    connect_stream_id: StreamId,
    connect: ConnectStream<ConnectSendStream<C, B>, ConnectRecvStream<C, B>>,
    /// Tasks accepting streams from the server
    acceptors: Acceptors,
    /// Bidirectional streams from the server whose header has not arrived yet
    pending_bi: Mutex<Vec<FrameStream<C::BidiStream, B>>>,
    opener: Mutex<C::OpenStreams>,
    /// The server's response to the CONNECT request
    response: Response<()>,
    /// The negotiated wire format
    draft: WebTransportDraft,
    /// Shared State
    ///
    /// Shared state is already in conn, but with this it is not necessary to lock the mutex
    shared: Arc<SharedState>,
}

impl<C, B> ConnectionState for WebTransportSession<C, B>
where
    C: quic::Connection<B> + quic_traits::DatagramConnectionExt<B>,
    C::BidiStream: quic::BidiStream<B>,
    Connection<C, B>: HandleDatagramsExt<C, B>,
    B: Buf,
{
    fn shared_state(&self) -> &SharedState {
        &self.shared
    }
}

impl<C, B> WebTransportSession<C, B>
where
    Connection<C, B>: HandleDatagramsExt<C, B>,
    C: quic::Connection<B> + quic_traits::DatagramConnectionExt<B>,
    C::BidiStream: quic::BidiStream<B>,
    B: Buf,
{
    /// Sends a *CONNECT* request to `uri` to establish a WebTransport session.
    ///
    /// `uri` must be absolute, such as `https://example.com/path`. `headers` are added to the
    /// request, for example `origin`, or `wt-available-protocols` to offer protocols the server
    /// can pick from with `wt-protocol`; see [`Self::response`]. They cannot set
    /// `sec-webtransport-http3-draft02`, which follows the negotiated draft.
    ///
    /// Waits for the server's SETTINGS and uses the latest WebTransport draft that both
    /// endpoints support. Build the connection with WebTransport and datagrams enabled:
    ///
    /// ```rust
    /// # use h3::quic;
    /// # async fn doc<C: quic::Connection<bytes::Bytes>>(quic: C) {
    /// let (conn, send_request) = h3::client::builder()
    ///     .enable_webtransport(true)
    ///     .enable_datagram(true)
    ///     .build::<_, _, bytes::Bytes>(quic)
    ///     .await
    ///     .unwrap();
    /// # }
    /// ```
    ///
    /// A response other than `2xx` is handed back as [`Connected::Rejected`].
    ///
    /// Fails if the server's settings do not allow a session, which also closes the connection.
    pub async fn connect(
        mut conn: Connection<C, B>,
        mut send_request: SendRequest<C::OpenStreams, B>,
        uri: Uri,
        headers: HeaderMap,
    ) -> Result<Connected<C, B>, StreamError> {
        let shared = conn.inner.shared.clone();

        //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-3.1
        //# Clients MUST NOT attempt to establish WebTransport sessions with the
        //# "webtransport-h3" token until they have received the setting
        //# indicating WebTransport support from the server.
        poll_fn(|cx| conn.poll_peer_settings(cx))
            .await
            .map_err(StreamError::ConnectionError)?;

        let config = shared.settings();

        let Some(draft) = conn
            .inner
            .config
            .settings
            .negotiate_webtransport_draft(&config)
        else {
            return Err(StreamError::ConnectionError(
                conn.inner
                    .handle_connection_error(InternalConnectionError::new(
                        Code::H3_NO_ERROR,
                        format!(
                            "no webtransport draft is supported by both server ({:?}) and client ({:?})",
                            config.webtransport_drafts().collect::<Vec<_>>(),
                            conn.inner.config.settings.webtransport_drafts().collect::<Vec<_>>(),
                        ),
                    )),
            ));
        };
        tracing::debug!("Using WebTransport {draft:?}");

        //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-3.1
        //# In summary, servers supporting WebTransport over HTTP/3 send:
        //#
        //# *  A SETTINGS_WT_ENABLED setting with a value of "1"
        //#
        //# *  A SETTINGS_ENABLE_CONNECT_PROTOCOL setting with a value of "1"
        //#
        //# *  A SETTINGS_H3_DATAGRAM setting with a value of 1
        for (enabled, what) in [
            (config.enable_extended_connect(), "extended CONNECT"),
            (config.enable_datagram(), "datagrams"),
        ] {
            if !enabled {
                return Err(StreamError::ConnectionError(
                    conn.inner
                        .handle_connection_error(InternalConnectionError::new(
                            Code::H3_SETTINGS_ERROR,
                            format!("server supports webtransport but not {what}"),
                        )),
                ));
            }
        }

        // The server is responsible for validating our side of the webtransport support.
        //
        // However, it is still advantageous to show a log on the client as (attempting) to
        // establish a WebTransportSession without the proper h3 config is usually a mistake.
        if !conn.inner.config.settings.enable_webtransport() {
            tracing::warn!("Client does not support webtransport");
        }

        if !conn.inner.config.settings.enable_datagram() {
            tracing::warn!("Client does not support datagrams");
        }

        //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3/#section-3.2
        let mut request = Request::new(());
        *request.method_mut() = Method::CONNECT;
        *request.uri_mut() = uri;
        request
            .extensions_mut()
            .insert(if draft >= WebTransportDraft::Draft15 {
                Protocol::WEB_TRANSPORT_H3
            } else {
                Protocol::WEB_TRANSPORT
            });
        let request_headers = request.headers_mut();
        request_headers.extend(headers);
        request_headers.remove("sec-webtransport-http3-draft02");
        if draft == WebTransportDraft::Draft02 {
            //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-02#section-6
            //# The header corresponding to the
            //# version described in this draft is Sec-Webtransport-Http3-Draft02;
            //# its value SHALL be 1.
            request_headers.insert(
                "sec-webtransport-http3-draft02",
                HeaderValue::from_static("1"),
            );
        }

        let mut stream = send_request.send_request(request).await?;
        // Some peers mishandle a frame of an unknown type, such as the grease frame h3 sends when
        // finishing a stream, after a WT_CLOSE_SESSION capsule.
        stream.disable_grease();
        let response = stream.recv_response().await?;

        if !response.status().is_success() {
            return Ok(Connected::Rejected {
                response,
                stream,
                conn,
                send_request,
            });
        }

        let connect_stream_id = stream.id();
        let session_id = connect_stream_id.into();
        let opener = Mutex::new(conn.inner.conn.opener());
        let (send, recv) = stream.split();

        Ok(Connected::Session(Self {
            session_id,
            opener,
            conn: Mutex::new(conn),
            _send_request: Mutex::new(send_request),
            connect_stream_id,
            connect: ConnectStream::new(send, recv),
            acceptors: Acceptors::default(),
            pending_bi: Mutex::default(),
            response,
            draft,
            shared,
        }))
    }

    /// Receive a datagram from the server
    pub fn datagram_reader(&self) -> DatagramReader<C::RecvDatagramHandler> {
        self.conn.lock().unwrap().get_datagram_reader()
    }

    /// Sends a datagram
    pub fn datagram_sender(&self) -> DatagramSender<C::SendDatagramHandler, B> {
        self.conn
            .lock()
            .unwrap()
            .get_datagram_sender(self.connect_stream_id)
    }

    /// Accept an incoming unidirectional stream from the server, it reads the stream until EOF.
    pub fn accept_uni(&self) -> AcceptUni<'_, C, B> {
        AcceptUni {
            conn: &self.conn,
            session: self.connect.state(),
            acceptors: &self.acceptors,
        }
    }

    /// Accepts an incoming bidirectional stream from the server.
    ///
    /// This also reads the connection's control stream, which handles a GOAWAY from the server.
    /// It can run in a task of its own next to [`Self::accept_uni`].
    ///
    /// It is cancel-safe: a stream whose header has not arrived yet is kept for the next call,
    /// and does not hold up streams opened after it.
    ///
    /// Fails if the server opens a bidirectional stream that is not a WebTransport stream, which
    /// also closes the connection.
    pub async fn accept_bi(
        &self,
    ) -> Result<Option<(SessionId, BidiStream<C::BidiStream, B>)>, ConnectionError> {
        poll_fn(|cx| self.poll_accept_bi(cx)).await
    }

    fn poll_accept_bi(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<AcceptedBi<C, B>, ConnectionError>> {
        let waker = self.acceptors.waker(cx.waker());
        let mut cx = Context::from_waker(&waker);
        let mut conn = self.conn.lock().unwrap();
        let mut pending = self.pending_bi.lock().unwrap();

        while let Poll::Ready(stream) = conn.poll_accept_bidi(&mut cx) {
            pending.push(FrameStream::new(BufRecvStream::new(stream?)));
        }

        // Read the header of each stream that has not been resolved yet
        let mut i = 0;
        while i < pending.len() {
            let error = match pending[i].poll_next(&mut cx) {
                Poll::Pending => {
                    i += 1;
                    continue;
                }
                Poll::Ready(Ok(Some(Frame::WebTransportStream(session_id)))) => {
                    let stream = pending.remove(i).into_inner();
                    return Poll::Ready(Ok(Some((
                        session_id,
                        BidiStream::with_session(stream, self.connect.state().clone(), 0),
                    ))));
                }
                // The stream ended or was reset before its header arrived.
                Poll::Ready(Ok(None))
                | Poll::Ready(Err(FrameStreamError::Quic(
                    StreamErrorIncoming::StreamTerminated { .. },
                ))) => {
                    pending.remove(i);
                    continue;
                }
                Poll::Ready(Err(FrameStreamError::Quic(StreamErrorIncoming::Unknown(error)))) => {
                    tracing::debug!("Dropping a stream from the server that failed: {error}");
                    pending.remove(i);
                    continue;
                }
                Poll::Ready(Err(FrameStreamError::Quic(
                    StreamErrorIncoming::ConnectionErrorIncoming { connection_error },
                ))) => {
                    return Poll::Ready(Err(conn.inner.handle_connection_error(connection_error)))
                }
                Poll::Ready(Err(FrameStreamError::Proto(error))) => {
                    InternalConnectionError::got_frame_error(error)
                }
                Poll::Ready(Err(FrameStreamError::UnexpectedEnd)) => InternalConnectionError::new(
                    Code::H3_FRAME_ERROR,
                    "received incomplete frame".to_string(),
                ),
                //= https://www.rfc-editor.org/rfc/rfc9114#section-6.1
                //# Clients MUST treat
                //# receipt of a server-initiated bidirectional stream as a connection
                //# error of type H3_STREAM_CREATION_ERROR unless such an extension has
                //# been negotiated.
                Poll::Ready(Ok(Some(frame))) => InternalConnectionError::new(
                    Code::H3_STREAM_CREATION_ERROR,
                    format!("server-initiated bidirectional stream starts with {frame:?}"),
                ),
            };
            return Poll::Ready(Err(conn.inner.handle_connection_error(error)));
        }
        Poll::Pending
    }

    /// Open a new bidirectional stream
    pub fn open_bi(&self, session_id: SessionId) -> OpenBi<'_, C, B> {
        OpenBi::new(
            &self.opener,
            session_id,
            self.connect.state(),
            self.shared.clone(),
        )
    }

    /// Open a new unidirectional stream
    pub fn open_uni(&self, session_id: SessionId) -> OpenUni<'_, C, B> {
        OpenUni::new(
            &self.opener,
            session_id,
            self.connect.state(),
            self.shared.clone(),
        )
    }

    /// Returns the session id
    pub fn session_id(&self) -> SessionId {
        self.session_id
    }

    /// Returns the WebTransport draft used by this session
    pub fn draft(&self) -> WebTransportDraft {
        self.draft
    }

    /// Returns the server's response to the CONNECT request, for example to read the
    /// `wt-protocol` header
    pub fn response(&self) -> &Response<()> {
        &self.response
    }

    /// Closes the session with an application error code and message.
    ///
    /// The message is truncated to 1024 bytes. Streams of the session are reset with
    /// [`WT_SESSION_GONE`](crate::WT_SESSION_GONE) and no new streams can be opened. Does nothing
    /// if the session has already terminated.
    ///
    /// Await [`Self::closed`] before dropping the session: dropping it closes the connection,
    /// which can lose the close.
    pub async fn close(&self, code: u32, reason: &str) -> Result<(), StreamError>
    where
        B: From<Bytes>,
    {
        self.connect.close(code, reason).await
    }

    /// Asks the server to close the session gracefully.
    ///
    /// The session stays usable.
    pub async fn drain(&self) -> Result<(), StreamError>
    where
        B: From<Bytes>,
    {
        self.connect.drain().await
    }

    /// Waits for the session to terminate and returns how it ended.
    ///
    /// The session terminates when either endpoint closes it, or when the CONNECT stream ends:
    /// a clean end without a close counts as a close with code 0 and an empty message.
    ///
    /// This returns once both sides of the CONNECT stream are closed. After [`Self::close`], that
    /// means waiting for the server to close its side, which it does on receiving the close. Until
    /// then, closing the QUIC connection could lose the close, so wait for this first. If the
    /// server might not respond, wait with a timeout.
    ///
    /// Closes from the server are only noticed while this or [`Self::draining`] is being polled.
    pub async fn closed(&self) -> Result<CloseInfo, SessionError> {
        self.connect.closed().await
    }

    /// Waits until the server asks to close the session gracefully, or the session terminates.
    pub async fn draining(&self) {
        self.connect.draining().await
    }
}

impl<C, B> Drop for WebTransportSession<C, B>
where
    C: quic::Connection<B> + quic_traits::DatagramConnectionExt<B>,
    C::BidiStream: quic::BidiStream<B>,
    Connection<C, B>: HandleDatagramsExt<C, B>,
    B: Buf,
{
    fn drop(&mut self) {
        self.connect.terminate_on_drop();
    }
}

/// Future for [`WebTransportSession::accept_uni`]
pub struct AcceptUni<'a, C, B>
where
    C: quic::Connection<B>,
    B: Buf,
{
    conn: &'a Mutex<Connection<C, B>>,
    session: &'a Arc<SessionState>,
    acceptors: &'a Acceptors,
}

impl<'a, C, B> Future for AcceptUni<'a, C, B>
where
    C: quic::Connection<B>,
    B: Buf,
{
    type Output = Result<Option<(SessionId, RecvStream<C::RecvStream, B>)>, ConnectionError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let waker = self.acceptors.waker(cx.waker());
        let mut conn = self.conn.lock().unwrap();
        session::poll_accept_uni(
            &mut conn.inner,
            self.session,
            &mut Context::from_waker(&waker),
        )
    }
}
