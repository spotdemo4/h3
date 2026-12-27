//! The [`backend`] for upstream's Quinn, and what is specific to it

pub use ::quinn;

#[path = "backend/mod.rs"]
mod backend;
pub use backend::*;

/// The error code if the stream was reset
fn reset_code(error: &quinn::ReadError) -> Option<VarInt> {
    match error {
        quinn::ReadError::Reset(code) => Some(*code),
        _ => None,
    }
}

/// Resets the stream with `RESET_STREAM_AT`. Returns false if that is not supported.
fn reset_at(_: &mut quinn::SendStream, _error_code: VarInt, _reliable_size: u64) -> bool {
    // https://github.com/quinn-rs/quinn/issues/2676
    false
}
