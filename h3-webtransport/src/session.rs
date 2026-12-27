//! Parts of a WebTransport session shared by the client and the server

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

use bytes::{Buf, Bytes};
use futures_util::{future::poll_fn, lock::Mutex as AsyncMutex, ready, Future};
use h3::{
    connection::{ConnectionInner, RequestStream},
    error::{connection_error_creators::CloseStream, Code, ConnectionError, StreamError},
    quic::{self, OpenStreams, SendStreamUnframed, WriteBuf},
    stream::{BidiStreamHeader, BufRecvStream, UniStreamHeader},
    webtransport::SessionId,
    ConnectionState, SharedState,
};
use pin_project_lite::pin_project;

use crate::{
    capsule::{self, Capsule, CapsuleReader},
    state::{CloseInfo, SessionError, SessionState, WakerSet},
    stream::{BidiStream, RecvStream, SendStream},
};

/// One half of a CONNECT stream, as the client or the server holds it
pub(crate) trait ConnectHalf {
    type Stream;
    type Buf: Buf;

    fn stream(&mut self) -> &mut RequestStream<Self::Stream, Self::Buf>;
}

impl<S, B: Buf> ConnectHalf for h3::server::RequestStream<S, B> {
    type Stream = S;
    type Buf = B;

    fn stream(&mut self) -> &mut RequestStream<S, B> {
        self.inner_mut()
    }
}

impl<S, B: Buf> ConnectHalf for h3::client::RequestStream<S, B> {
    type Stream = S;
    type Buf = B;

    fn stream(&mut self) -> &mut RequestStream<S, B> {
        self.inner_mut()
    }
}

/// The sending side of the CONNECT stream
struct ConnectSend<S> {
    stream: S,
    /// The stream was finished or reset
    closed: bool,
}

/// The receiving side of the CONNECT stream
struct ConnectRecv<R> {
    stream: R,
    capsules: CapsuleReader,
    /// The peer finished or reset its side of the CONNECT stream, or we stopped reading it
    ended: bool,
}

/// The CONNECT stream of a session, which carries the capsules that drain and close it
pub(crate) struct ConnectStream<S, R> {
    // Sending can wait for flow control, so it uses an async mutex. Receiving is driven from
    // poll functions that never hold the lock across a suspension.
    send: AsyncMutex<ConnectSend<S>>,
    recv: Mutex<ConnectRecv<R>>,
    /// Shared with the session's streams
    state: Arc<SessionState>,
}

impl<S, R> ConnectStream<S, R>
where
    S: ConnectHalf,
    S::Stream: quic::SendStream<S::Buf>,
    R: ConnectHalf,
    R::Stream: quic::RecvStream,
{
    pub(crate) fn new(send: S, recv: R) -> Self {
        Self {
            send: AsyncMutex::new(ConnectSend {
                stream: send,
                closed: false,
            }),
            recv: Mutex::new(ConnectRecv {
                stream: recv,
                capsules: CapsuleReader::default(),
                ended: false,
            }),
            state: Arc::default(),
        }
    }

    pub(crate) fn state(&self) -> &Arc<SessionState> {
        &self.state
    }

    /// Marks the session terminated when it is dropped
    pub(crate) fn terminate_on_drop(&self) {
        // Dropping the CONNECT stream finishes it, which ends the session like a close with code 0.
        self.state.terminate(Ok(CloseInfo {
            code: 0,
            reason: String::new(),
        }));
    }

    pub(crate) async fn close(&self, code: u32, reason: &str) -> Result<(), StreamError>
    where
        S::Buf: From<Bytes>,
    {
        let reason = capsule::truncate(reason, capsule::MAX_CLOSE_MESSAGE_LEN);
        if !self.state.terminate(Ok(CloseInfo {
            code,
            reason: reason.to_owned(),
        })) {
            return Ok(());
        }

        let mut send = self.send.lock().await;
        if send.closed {
            return Ok(());
        }
        send.closed = true;
        let stream = send.stream.stream();
        stream
            .send_data(capsule::encode_close_session(code, reason).into())
            .await?;
        //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-6
        //# An endpoint that sends a WT_CLOSE_SESSION capsule MUST immediately
        //# send a FIN on the CONNECT Stream.
        stream.finish().await
    }

    pub(crate) async fn drain(&self) -> Result<(), StreamError>
    where
        S::Buf: From<Bytes>,
    {
        let mut send = self.send.lock().await;
        if send.closed || self.state.is_terminated() {
            return Ok(());
        }
        send.stream
            .stream()
            .send_data(capsule::encode_drain_session().into())
            .await
    }

    pub(crate) async fn closed(&self) -> Result<CloseInfo, SessionError> {
        poll_fn(|cx| self.poll_connect_stream(cx, SessionState::is_terminated)).await;
        let outcome = self
            .state
            .outcome()
            .expect("session has terminated")
            .clone();

        // After a close from us, wait for the peer to close its side of the CONNECT stream. After
        // a close from the peer, we have stopped reading it.
        //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-6
        //# To avoid this, the endpoint SHOULD wait until all CONNECT streams have
        //# been closed by the peer before sending the CONNECTION_CLOSE
        poll_fn(|cx| self.poll_connect_stream_end(cx)).await;

        // Then close our side in response, unless we closed the session.
        let mut send = self.send.lock().await;
        if !send.closed {
            send.closed = true;
            match outcome {
                Err(SessionError::MalformedCapsule(_)) => {
                    send.stream.stream().stop_stream(Code::H3_MESSAGE_ERROR);
                }
                _ => {
                    //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-6
                    //# The recipient MUST either
                    //# close or reset the stream in response.
                    let _ = send.stream.stream().finish().await;
                }
            }
        }

        outcome
    }

    /// Discards data on the CONNECT stream until the peer finishes or resets it.
    fn poll_connect_stream_end(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.state.register(cx.waker());
        let waker = self.state.waker();
        let mut stream_cx = Context::from_waker(&waker);

        let mut recv = self.recv.lock().unwrap();
        while !recv.ended {
            match ready!(recv.stream.stream().poll_recv_data(&mut stream_cx)) {
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => recv.ended = true,
            }
        }
        Poll::Ready(())
    }

    pub(crate) async fn draining(&self) {
        poll_fn(|cx| {
            self.poll_connect_stream(cx, |state| state.is_draining() || state.is_terminated())
        })
        .await
    }

    /// Reads capsules from the CONNECT stream until `done` returns true.
    fn poll_connect_stream(
        &self,
        cx: &mut Context<'_>,
        done: impl Fn(&SessionState) -> bool,
    ) -> Poll<()> {
        // Every task waiting on the session is woken when the CONNECT stream has data, not only
        // the one polling it.
        self.state.register(cx.waker());
        let waker = self.state.waker();
        let mut stream_cx = Context::from_waker(&waker);

        let mut guard = self.recv.lock().unwrap();
        let recv = &mut *guard;
        loop {
            if done(&self.state) {
                return Poll::Ready(());
            }
            if self.state.is_terminated() {
                // The session ended before `done` became true.
                return Poll::Ready(());
            }

            let outcome = match ready!(recv.stream.stream().poll_recv_data(&mut stream_cx)) {
                Ok(Some(data)) => {
                    recv.capsules.push(data);
                    match self.read_capsules(&mut recv.capsules) {
                        Some(outcome) => outcome,
                        None => continue,
                    }
                }
                Ok(None) if recv.capsules.is_empty() => {
                    recv.ended = true;
                    //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-6
                    //# Cleanly terminating a CONNECT stream without a WT_CLOSE_SESSION
                    //# capsule SHALL be semantically equivalent to terminating it with a
                    //# WT_CLOSE_SESSION capsule that has an error code of 0 and an empty
                    //# error string.
                    Ok(CloseInfo {
                        code: 0,
                        reason: String::new(),
                    })
                }
                Ok(None) => {
                    recv.ended = true;
                    Err(SessionError::MalformedCapsule(
                        "CONNECT stream ended within a capsule",
                    ))
                }
                Err(err) => {
                    recv.ended = true;
                    Err(SessionError::Stream(Arc::new(err)))
                }
            };

            match &outcome {
                Ok(_) if !recv.ended => {
                    //= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-6
                    //# After receiving the WT_CLOSE_SESSION capsule, the receiver MAY send a
                    //# STOP_SENDING with error code WT_SESSION_GONE.
                    recv.stream
                        .stream()
                        .stop_sending(Code::from(crate::WT_SESSION_GONE));
                    recv.ended = true;
                }
                Err(SessionError::MalformedCapsule(_)) if !recv.ended => {
                    recv.stream.stream().stop_sending(Code::H3_MESSAGE_ERROR);
                    recv.ended = true;
                }
                _ => {}
            }
            self.state.terminate(outcome);
        }
    }

    /// Handles the complete capsules received so far. Returns the outcome if the session ended.
    fn read_capsules(
        &self,
        capsules: &mut CapsuleReader,
    ) -> Option<Result<CloseInfo, SessionError>> {
        loop {
            match capsules.next() {
                Ok(Some(Capsule::CloseSession { code, reason })) => {
                    return Some(Ok(CloseInfo { code, reason }))
                }
                Ok(Some(Capsule::DrainSession)) => self.state.drain(),
                Ok(None) => return None,
                Err(capsule::MalformedCapsule(reason)) => {
                    return Some(Err(SessionError::MalformedCapsule(reason)))
                }
            }
        }
    }
}

/// Wakes every task that accepts streams from the peer whenever the connection has news.
///
/// h3-quinn keeps a single waker for incoming streams, and both accepting unidirectional and
/// bidirectional streams poll for them, so with a waker per task only the last task to poll would
/// be woken. A stream it buffers for another task would then wait until something else woke that
/// task. Instead, the connection is always polled with a waker that wakes them all.
#[derive(Default)]
pub(crate) struct Acceptors(Arc<WakerSet>);

impl Acceptors {
    /// Registers `waker` and returns the waker to poll the connection with
    pub(crate) fn waker(&self, waker: &Waker) -> Waker {
        self.0.register(waker);
        Waker::from(self.0.clone())
    }
}

/// A unidirectional stream that the peer opened, and the session it belongs to
pub(crate) type AcceptedUni<C, B> = Option<(
    SessionId,
    RecvStream<<C as quic::Connection<B>>::RecvStream, B>,
)>;

/// Accepts a unidirectional stream that the peer opened for a WebTransport session.
///
/// Poll it with the waker from [`Acceptors::waker`].
pub(crate) fn poll_accept_uni<C, B>(
    conn: &mut ConnectionInner<C, B>,
    session: &Arc<SessionState>,
    cx: &mut Context<'_>,
) -> Poll<Result<AcceptedUni<C, B>, ConnectionError>>
where
    C: quic::Connection<B>,
    B: Buf,
{
    conn.poll_accept_recv(cx)?;

    // Hand out the oldest buffered stream first
    let streams = &mut conn.accepted_streams_mut().wt_uni_streams;
    if streams.is_empty() {
        return Poll::Pending;
    }
    let (id, stream) = streams.remove(0);
    Poll::Ready(Ok(Some((
        id,
        RecvStream::with_session(stream, session.clone()),
    ))))
}

/// Streams are opened, but the initial webtransport header has not been sent
type PendingStreams<C, B> = (
    BidiStream<<C as quic::OpenStreams<B>>::BidiStream, B>,
    WriteBuf<&'static [u8]>,
);

/// Streams are opened, but the initial webtransport header has not been sent
type PendingUniStreams<C, B> = (
    SendStream<<C as quic::OpenStreams<B>>::SendStream, B>,
    WriteBuf<&'static [u8]>,
);

pin_project! {
    /// Future for opening a bidi stream
    pub struct OpenBi<'a, C:quic::Connection<B>, B:Buf> {
        opener: &'a Mutex<C::OpenStreams>,
        stream: Option<PendingStreams<C,B>>,
        session_id: SessionId,
        session: &'a Arc<SessionState>,
        stream_handler: WTransportStreamHandler,
    }
}

impl<'a, C: quic::Connection<B>, B: Buf> OpenBi<'a, C, B> {
    pub(crate) fn new(
        opener: &'a Mutex<C::OpenStreams>,
        session_id: SessionId,
        session: &'a Arc<SessionState>,
        shared: Arc<SharedState>,
    ) -> Self {
        Self {
            opener,
            stream: None,
            session_id,
            session,
            stream_handler: WTransportStreamHandler { shared },
        }
    }
}

struct WTransportStreamHandler {
    shared: Arc<SharedState>,
}

impl ConnectionState for WTransportStreamHandler {
    fn shared_state(&self) -> &SharedState {
        &self.shared
    }
}

impl CloseStream for WTransportStreamHandler {}

impl<'a, B, C> Future for OpenBi<'a, C, B>
where
    C: quic::Connection<B>,
    B: Buf,
    C::BidiStream: SendStreamUnframed<B>,
{
    type Output = Result<BidiStream<C::BidiStream, B>, StreamError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut p = self.project();
        loop {
            match &mut p.stream {
                Some((stream, buf)) => {
                    while buf.has_remaining() {
                        ready!(stream.poll_send(cx, buf))
                            .map_err(|err| p.stream_handler.handle_quic_stream_error(err))?;
                    }

                    let (stream, _) = p.stream.take().unwrap();
                    return Poll::Ready(Ok(stream));
                }
                None => {
                    if p.session.is_terminated() {
                        return Poll::Ready(Err(session_terminated()));
                    }
                    let mut opener = (*p.opener).lock().unwrap();
                    // Open the stream first
                    let res = ready!(opener.poll_open_bidi(cx))
                        .map_err(|err| p.stream_handler.handle_quic_stream_error(err))?;
                    let buf = WriteBuf::from(BidiStreamHeader::WebTransportBidi(*p.session_id));
                    let stream = BidiStream::with_session(
                        BufRecvStream::new(res),
                        (*p.session).clone(),
                        buf.remaining() as u64,
                    );
                    *p.stream = Some((stream, buf));
                }
            }
        }
    }
}

pin_project! {
    /// Opens a unidirectional stream
    pub struct OpenUni<'a, C: quic::Connection<B>, B:Buf> {
        opener: &'a Mutex<C::OpenStreams>,
        stream: Option<PendingUniStreams<C, B>>,
        // Future for opening a uni stream
        session_id: SessionId,
        session: &'a Arc<SessionState>,
        stream_handler: WTransportStreamHandler
    }
}

impl<'a, C: quic::Connection<B>, B: Buf> OpenUni<'a, C, B> {
    pub(crate) fn new(
        opener: &'a Mutex<C::OpenStreams>,
        session_id: SessionId,
        session: &'a Arc<SessionState>,
        shared: Arc<SharedState>,
    ) -> Self {
        Self {
            opener,
            stream: None,
            session_id,
            session,
            stream_handler: WTransportStreamHandler { shared },
        }
    }
}

impl<'a, C, B> Future for OpenUni<'a, C, B>
where
    C: quic::Connection<B>,
    B: Buf,
    C::SendStream: SendStreamUnframed<B>,
{
    type Output = Result<SendStream<C::SendStream, B>, StreamError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut p = self.project();
        loop {
            match &mut p.stream {
                Some((send, buf)) => {
                    while buf.has_remaining() {
                        ready!(send.poll_send(cx, buf))
                            .map_err(|err| p.stream_handler.handle_quic_stream_error(err))?;
                    }
                    let (send, buf) = p.stream.take().unwrap();
                    assert!(!buf.has_remaining());
                    return Poll::Ready(Ok(send));
                }
                None => {
                    if p.session.is_terminated() {
                        return Poll::Ready(Err(session_terminated()));
                    }
                    let mut opener = (*p.opener).lock().unwrap();
                    let send = ready!(opener.poll_open_send(cx))
                        .map_err(|err| p.stream_handler.handle_quic_stream_error(err))?;
                    let send = BufRecvStream::new(send);
                    let buf = WriteBuf::from(UniStreamHeader::WebTransportUni(*p.session_id));
                    let send = SendStream::with_session(
                        send,
                        (*p.session).clone(),
                        buf.remaining() as u64,
                    );
                    *p.stream = Some((send, buf));
                }
            }
        }
    }
}

//= https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16#section-6
//# it MUST NOT send any new datagrams or open any new streams.
fn session_terminated() -> StreamError {
    StreamError::StreamError {
        code: Code::from(crate::WT_SESSION_GONE),
        reason: "WebTransport session terminated".to_string(),
    }
}
