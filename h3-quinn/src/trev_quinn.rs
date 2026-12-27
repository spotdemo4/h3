//! QUIC Transport implementation with [trev-quinn](https://crates.io/crates/trev-quinn), a fork
//! of Quinn
//!
//! This has the same contents as the root of the crate, for the fork's types. Unlike upstream's
//! Quinn, it supports [`SendStream::reset_at`](h3::quic::SendStream::reset_at) if the peer does.

pub use ::trev_quinn as quinn;

// The same source as for upstream's Quinn, whose types are different ones
#[allow(clippy::duplicate_mod)]
#[path = "backend/mod.rs"]
mod backend;
pub use backend::*;

/// The error code if the stream was reset
fn reset_code(error: &quinn::ReadError) -> Option<VarInt> {
    match error {
        quinn::ReadError::Reset { error_code, .. } => Some(*error_code),
        _ => None,
    }
}

/// Resets the stream with `RESET_STREAM_AT`. Returns false if that is not supported.
fn reset_at(stream: &mut quinn::SendStream, error_code: VarInt, reliable_size: u64) -> bool {
    // The other errors mean that the stream has already ended or been reset. A plain reset would
    // then take back data that an earlier reset promised to deliver.
    stream.reset_at(error_code, reliable_size) != Err(quinn::ResetAtError::Unsupported)
}
