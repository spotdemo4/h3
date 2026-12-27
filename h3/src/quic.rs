//! QUIC Transport traits
//!
//! This module includes traits and types meant to allow being generic over any
//! QUIC implementation.

use std::fmt::{Debug, Display};
use std::sync::Arc;
use std::task::{self, Poll};

use bytes::Buf;

use crate::error::Code;
pub use crate::proto::stream::{InvalidStreamId, StreamId};
pub use crate::stream::WriteBuf;

/// QUIC transport close code indicating graceful shutdown.
pub const QUIC_NO_ERROR: u64 = 0;

/// Error type to communicate that the quic connection was closed
///
/// This is used by to implement the quic abstraction traits
#[derive(Clone)]
pub enum ConnectionErrorIncoming {
    /// Error from the http3 layer
    ApplicationClose {
        /// http3 error code
        error_code: u64,
    },
    /// QUIC connection was closed by peer
    ConnectionClosed {
        /// QUIC transport error code
        error_code: u64,
    },
    /// Quic connection timeout
    Timeout,
    /// This variant can be used to signal, that an internal error occurred within the trait implementations
    /// h3 will close the connection with H3_INTERNAL_ERROR
    InternalError(String),
    /// A unknown error occurred (not relevant to h3)
    ///
    /// For example when the quic implementation errors because of a protocol violation
    Undefined(Arc<dyn std::error::Error + Send + Sync>),
}

// Manual Debug implementation to display the right h3 error string for the error code like H3_NO_ERROR instead of a number
impl Debug for ConnectionErrorIncoming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ApplicationClose { error_code } => {
                let error_code = Code::from(*error_code);
                write!(f, "ApplicationClose({})", error_code)
            }
            Self::ConnectionClosed { error_code } => {
                write!(f, "ConnectionClosed({:#x})", error_code)
            }
            Self::Timeout => write!(f, "Timeout"),
            Self::InternalError(arg0) => f.debug_tuple("InternalError").field(arg0).finish(),
            Self::Undefined(arg0) => f.debug_tuple("Undefined").field(arg0).finish(),
        }
    }
}

/// Error type to communicate that the stream was closed
///
/// This is used by to implement the quic abstraction traits
/// When an error within the quic trait implementation occurs, use ConnectionErrorIncoming variant with InternalError
#[derive(Debug)]
pub enum StreamErrorIncoming {
    /// Stream is closed because the whole connection is closed
    ConnectionErrorIncoming {
        /// Connection error
        connection_error: ConnectionErrorIncoming,
    },
    /// Stream side was closed by the peer
    ///
    /// This can mean a reset for peers sending side or a stop_sending for peers receiving side
    StreamTerminated {
        /// Error code sent by the peer
        error_code: u64,
    },
    /// A unknown error occurred (not relevant to h3)
    ///
    /// H3 will handle this exactly like a StreamTerminated
    /// like closing the connection with an error if http3 forbids a stream end for example with the control stream
    Unknown(Box<dyn std::error::Error + Send + Sync>),
}

impl std::error::Error for StreamErrorIncoming {}

/// Converts the error for the `AsyncRead` and `AsyncWrite` implementations of streams.
///
/// The [`std::io::ErrorKind`] tells a stream that was terminated apart from a connection that
/// was lost:
///
/// | Error | Kind |
/// |---|---|
/// | [`StreamErrorIncoming::StreamTerminated`] | [`ConnectionReset`](std::io::ErrorKind::ConnectionReset) |
/// | [`ConnectionErrorIncoming::Timeout`] | [`TimedOut`](std::io::ErrorKind::TimedOut) |
/// | [`ConnectionErrorIncoming::ApplicationClose`], [`ConnectionErrorIncoming::ConnectionClosed`] | [`ConnectionAborted`](std::io::ErrorKind::ConnectionAborted) |
/// | Other [`StreamErrorIncoming::ConnectionErrorIncoming`] | [`NotConnected`](std::io::ErrorKind::NotConnected) |
/// | [`StreamErrorIncoming::Unknown`] | [`Other`](std::io::ErrorKind::Other) |
///
/// The [`StreamErrorIncoming`] is kept as the inner error, so error codes can be recovered:
///
/// ```
/// # use h3::quic::StreamErrorIncoming;
/// let error = std::io::Error::from(StreamErrorIncoming::StreamTerminated { error_code: 42 });
/// assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
/// let inner = error.get_ref().and_then(|e| e.downcast_ref::<StreamErrorIncoming>());
/// assert!(matches!(inner, Some(StreamErrorIncoming::StreamTerminated { error_code: 42 })));
/// ```
impl From<StreamErrorIncoming> for std::io::Error {
    fn from(error: StreamErrorIncoming) -> Self {
        use std::io::ErrorKind;
        let kind = match &error {
            StreamErrorIncoming::StreamTerminated { .. } => ErrorKind::ConnectionReset,
            StreamErrorIncoming::ConnectionErrorIncoming { connection_error } => {
                match connection_error {
                    ConnectionErrorIncoming::Timeout => ErrorKind::TimedOut,
                    ConnectionErrorIncoming::ApplicationClose { .. }
                    | ConnectionErrorIncoming::ConnectionClosed { .. } => {
                        ErrorKind::ConnectionAborted
                    }
                    ConnectionErrorIncoming::InternalError(_)
                    | ConnectionErrorIncoming::Undefined(_) => ErrorKind::NotConnected,
                }
            }
            StreamErrorIncoming::Unknown(_) => ErrorKind::Other,
        };
        Self::new(kind, error)
    }
}

impl Display for StreamErrorIncoming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // display enum with fields
        match self {
            StreamErrorIncoming::ConnectionErrorIncoming { connection_error } => {
                write!(f, "ConnectionError: {}", connection_error)
            }
            StreamErrorIncoming::StreamTerminated { error_code } => {
                let error_code = Code::from(*error_code);
                write!(f, "StreamClosed: {}", error_code)
            }
            StreamErrorIncoming::Unknown(error) => write!(f, "Error undefined by h3: {}", error),
        }
    }
}

impl Display for ConnectionErrorIncoming {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // display enum with fields
        match self {
            ConnectionErrorIncoming::ApplicationClose { error_code } => {
                let error_code = Code::from(*error_code);
                write!(f, "ApplicationClose: {}", error_code)
            }
            ConnectionErrorIncoming::ConnectionClosed { error_code } => {
                write!(f, "ConnectionClosed: {:#x}", error_code)
            }
            ConnectionErrorIncoming::Timeout => write!(f, "Timeout"),
            ConnectionErrorIncoming::InternalError(error) => {
                write!(
                    f,
                    "InternalError in the quic trait implementation: {}",
                    error
                )
            }
            ConnectionErrorIncoming::Undefined(error) => {
                write!(f, "Error undefined by h3: {}", error)
            }
        }
    }
}

impl std::error::Error for ConnectionErrorIncoming {}

/// Trait representing a QUIC connection.
pub trait Connection<B: Buf>: OpenStreams<B> {
    /// The type produced by `poll_accept_recv()`
    type RecvStream: RecvStream;
    /// A producer of outgoing Unidirectional and Bidirectional streams.
    type OpenStreams: OpenStreams<B, SendStream = Self::SendStream, BidiStream = Self::BidiStream>;

    /// Accept an incoming unidirectional stream
    ///
    /// Returning `None` implies the connection is closing or closed.
    fn poll_accept_recv(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Self::RecvStream, ConnectionErrorIncoming>>;

    /// Accept an incoming bidirectional stream
    ///
    /// Returning `None` implies the connection is closing or closed.
    fn poll_accept_bidi(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Self::BidiStream, ConnectionErrorIncoming>>;

    /// Get an object to open outgoing streams.
    fn opener(&self) -> Self::OpenStreams;
}

/// Trait for opening outgoing streams
pub trait OpenStreams<B: Buf> {
    /// The type produced by `poll_open_bidi()`
    type BidiStream: SendStream<B> + RecvStream;
    /// The type produced by `poll_open_send()`
    type SendStream: SendStream<B>;

    /// Poll the connection to create a new bidirectional stream.
    fn poll_open_bidi(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Self::BidiStream, StreamErrorIncoming>>;

    /// Poll the connection to create a new unidirectional stream.
    fn poll_open_send(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Self::SendStream, StreamErrorIncoming>>;

    /// Close the connection immediately
    fn close(&mut self, code: crate::error::Code, reason: &[u8]);
}

/// A trait describing the "send" actions of a QUIC stream.
pub trait SendStream<B: Buf> {
    /// Polls if the stream can send more data.
    fn poll_ready(&mut self, cx: &mut task::Context<'_>) -> Poll<Result<(), StreamErrorIncoming>>;

    /// Send more data on the stream.
    fn send_data<T: Into<WriteBuf<B>>>(&mut self, data: T) -> Result<(), StreamErrorIncoming>;

    /// Poll to finish the sending side of the stream.
    fn poll_finish(&mut self, cx: &mut task::Context<'_>) -> Poll<Result<(), StreamErrorIncoming>>;

    /// Send a QUIC reset code.
    fn reset(&mut self, reset_code: u64);

    /// Resets the stream like [`SendStream::reset`], but still delivers its first
    /// `reliable_size` bytes, with a [`RESET_STREAM_AT`] frame.
    ///
    /// WebTransport needs this, so that the peer always receives the header which tells the
    /// session that a stream belongs to.
    ///
    /// If less than `reliable_size` has been written, everything written so far is delivered.
    /// Data passed to [`SendStream::send_data`] is written once [`SendStream::poll_ready`]
    /// completes. Resetting the stream again with the same code can only lower the reliable
    /// size.
    ///
    /// Without support for `RESET_STREAM_AT` by both the implementation and the peer, this is the
    /// same as [`SendStream::reset`], which the default does.
    ///
    /// [`RESET_STREAM_AT`]: https://datatracker.ietf.org/doc/draft-ietf-quic-reliable-stream-reset/
    fn reset_at(&mut self, reset_code: u64, reliable_size: u64) {
        let _ = reliable_size;
        self.reset(reset_code);
    }

    /// Poll for the peer stopping the stream with a `STOP_SENDING` frame.
    ///
    /// This does not need a write to be pending, so it can be polled while waiting for the
    /// application to produce data, to learn that the peer no longer wants it.
    ///
    /// Resolves to `Ok(Some(error_code))` with the error code of the peer's `STOP_SENDING`
    /// frame, or to `Ok(None)` once the sending side is closed and the peer can no longer stop
    /// it, for example after the stream was finished and the peer acknowledged all its data.
    /// Resolves to an error if the connection is lost.
    fn poll_stopped(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Option<u64>, StreamErrorIncoming>>;

    /// Get QUIC send stream id
    fn send_id(&self) -> StreamId;

    /// Sets the priority of the stream's data relative to the connection's other streams, as
    /// [`quinn::SendStream::set_priority`] does: streams with a higher priority send first, and
    /// streams start at 0. It applies to data not yet sent.
    ///
    /// Implementations without stream priorities ignore it, which the default does.
    ///
    /// [`quinn::SendStream::set_priority`]: https://docs.rs/quinn/latest/quinn/struct.SendStream.html#method.set_priority
    fn set_priority(&mut self, priority: i32) {
        let _ = priority;
    }

    /// The stream's priority, which [`SendStream::set_priority`] sets, or `None` when the
    /// implementation has no stream priorities or the stream has ended, which the default
    /// reports.
    fn priority(&self) -> Option<i32> {
        None
    }
}

/// Allows sending unframed pure bytes to a stream. Similar to [`AsyncWrite`](https://docs.rs/tokio/latest/tokio/io/trait.AsyncWrite.html)
pub trait SendStreamUnframed<B: Buf>: SendStream<B> {
    /// Attempts to write data into the stream.
    ///
    /// Returns the number of bytes written.
    ///
    /// `buf` is advanced by the number of bytes written.
    fn poll_send<D: Buf>(
        &mut self,
        cx: &mut task::Context<'_>,
        buf: &mut D,
    ) -> Poll<Result<usize, StreamErrorIncoming>>;
}

/// A trait describing the "receive" actions of a QUIC stream.
pub trait RecvStream {
    /// The type of `Buf` for data received on this stream.
    type Buf: Buf;

    /// Poll the stream for more data.
    ///
    /// When the receiving side will no longer receive more data (such as because
    /// the peer closed their sending side), this should return `None`.
    fn poll_data(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Option<Self::Buf>, StreamErrorIncoming>>;

    /// Send a `STOP_SENDING` QUIC code.
    fn stop_sending(&mut self, error_code: u64);

    /// Poll for the peer resetting the stream with a `RESET_STREAM` frame.
    ///
    /// This does not read from the stream, so it can be polled while the application is not
    /// ready for more data, to learn that the peer abandoned the stream.
    ///
    /// Resolves to `Ok(Some(error_code))` with the error code of the peer's `RESET_STREAM`
    /// frame, or to `Ok(None)` once the receiving side is closed and the peer can no longer
    /// reset it, for example after all the data was read or after [`RecvStream::stop_sending`].
    /// Resolves to an error if the connection is lost.
    ///
    /// While received data is waiting to be read, implementations may stay pending without being
    /// woken by a later reset. The reset then fails the next [`RecvStream::poll_data`] instead, so
    /// callers that pause reading should poll this together with whatever lets them read again.
    ///
    /// Once this resolved to `Ok(Some(error_code))`, implementations must make
    /// [`RecvStream::poll_data`] fail with [`StreamErrorIncoming::StreamTerminated`] and the
    /// same error code.
    fn poll_received_reset(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Result<Option<u64>, StreamErrorIncoming>>;

    /// Get QUIC send stream id
    fn recv_id(&self) -> StreamId;
}

/// Optional trait to allow "splitting" a bidirectional stream into two sides.
pub trait BidiStream<B: Buf>: SendStream<B> + RecvStream {
    /// The type for the send half.
    type SendStream: SendStream<B>;
    /// The type for the receive half.
    type RecvStream: RecvStream;

    /// Split this stream into two halves.
    fn split(self) -> (Self::SendStream, Self::RecvStream);
}

/// Trait for QUIC streams that support 0-RTT detection.
///
/// This allows detection of streams opened during the 0-RTT phase of a QUIC connection.
/// 0-RTT data is vulnerable to replay attacks, so applications should be cautious when
/// processing non-idempotent requests on such streams.
///
/// See [RFC 8470 Section 5.2](https://www.rfc-editor.org/rfc/rfc8470.html#section-5.2)
/// for guidance on handling 0-RTT data in HTTP/3.
pub trait Is0rtt {
    /// Check if this stream was opened during 0-RTT.
    ///
    /// Returns `true` if the stream was opened during the 0-RTT phase,
    /// `false` otherwise.
    fn is_0rtt(&self) -> bool;
}
